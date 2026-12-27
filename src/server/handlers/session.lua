-- Handshake, identification and authentication, plus GOODBYE.
local proto      = require("src.wire.protocol")
local Connection = require("src.server.connection")
local metrics    = require("src.metrics")
local scram_m    = require("src.security.scram")
local tls_m      = require("src.io.tls")
local rng        = require("src.core.rng")
local log        = require("src.log.logger").get("server")
local common     = require("src.server.handlers.common")

local fail            = common.fail
local decode          = common.decode
local decode_or_close = common.decode_or_close

local M = {}

function M.hello(server, conn, correl, payload)
    local h = decode_or_close(conn, proto.decode_hello, payload)
    if not h then return end
    if h.version ~= proto.PROTOCOL_VERSION then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL,
            string.format("expected v%d got v%d", proto.PROTOCOL_VERSION, h.version))
        return
    end
    conn:transition_to(Connection.STATE_GREETED)
    conn:send(proto.encode_welcome(correl, proto.PROTOCOL_VERSION))
end

function M.identify_client(server, conn, correl, payload)
    local i = decode(conn, correl, proto.decode_identify_client, payload)
    if not i then return end
    if #i.name > 128 or #i.version > 64 then
        return fail(conn, correl, proto.ERR_BAD_FRAME,
            "name (max 128) or version (max 64) too long")
    end
    conn.client_name    = i.name
    conn.client_version = i.version
    log:info("conn=%s identified client=%s/%s",
        conn.id_short, conn.client_name, conn.client_version)
    conn:send(proto.encode_identify_ack(correl,
        proto.SERVER_NAME, proto.SERVER_VERSION))
end

function M.auth(server, conn, correl, payload)
    local a = decode_or_close(conn, proto.decode_auth, payload)
    if not a then return end

    if not server.authenticator then
        log:warn("no authenticator configured, allowing")
        conn.username = a.username
        conn:transition_to(Connection.STATE_AUTHENTICATED)
        conn:send(proto.encode_auth_ok(correl))
        return
    end

    conn.auth_in_progress = true
    local called, ok, auth_err, principal =
        pcall(server.authenticator.verify, server.authenticator,
              a.username, a.password, conn.ip)
    conn.auth_in_progress = false
    if not called then
        log:error("conn=%s auth verify failed: %s", conn.id_short, tostring(ok))
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_INTERNAL, "auth error")
        return
    end
    if not ok then
        metrics.inc("moonmq_auth_failures_total", 1, { mechanism = "plain" })
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            auth_err or "auth failed")
        return
    end

    conn.username  = a.username
    conn.principal = principal
    metrics.inc("moonmq_auth_success_total", 1, { mechanism = "plain" })
    conn:transition_to(Connection.STATE_AUTHENTICATED)
    conn:send(proto.encode_auth_ok(correl))
end

local function auth_external(server, conn, correl, authzid)
    local function refuse(reason)
        if server.authenticator then server.authenticator:note_failure(conn.ip, authzid) end
        metrics.inc("moonmq_auth_failures_total", 1, { mechanism = "external" })
        log:warn("conn=%s EXTERNAL login refused: %s", conn.id_short, reason)
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED, reason)
    end

    if not server.authenticator then
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            "broker has no credentials configured; connect without AUTH")
        return
    end
    local banned, remaining = server.authenticator:is_banned(conn.ip)
    if banned then
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            string.format("ip banned for %d more seconds", remaining))
        return
    end
    if not server.tls or server.tls.verify == "none" then
        return refuse("EXTERNAL needs a TLS listener that verifies client certificates")
    end

    local names, nerr = tls_m.peer_identity(conn.sock)
    if not names then return refuse(nerr) end

    local principal, perr = server.authenticator:certificate_principal(names, authzid)
    if not principal then return refuse(perr) end

    server.authenticator:note_success(conn.ip, principal.username)
    conn.username  = principal.username
    conn.principal = principal
    metrics.inc("moonmq_auth_success_total", 1, { mechanism = "external" })
    log:info("conn=%s authenticated as %q by client certificate",
        conn.id_short, principal.username)
    conn:transition_to(Connection.STATE_AUTHENTICATED)
    conn:send(proto.encode_auth_ok(correl))
end

-- The channel bindings this connection can offer SCRAM, by type.
local function scram_bindings(server, conn)
    local tls_cfg = server.tls
    if not tls_cfg or tls_cfg.channel_binding == "disabled" then return nil end
    local bindings = {}
    if tls_cfg.endpoint_hash then
        bindings[scram_m.CBIND_TYPE] = tls_cfg.endpoint_hash
    end
    local exporter = tls_m.exporter_binding(conn.sock)
    if exporter then bindings[scram_m.CBIND_EXPORTER] = exporter end
    return bindings
end

function M.auth_scram(server, conn, correl, payload)
    local req = decode_or_close(conn, proto.decode_auth_scram, payload)
    if not req then return end

    if req.mechanism:upper() == scram_m.EXTERNAL then
        return auth_external(server, conn, correl, req.message)
    end

    if req.mechanism:upper() ~= scram_m.MECHANISM then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL,
            string.format("unsupported mechanism %q (this broker speaks %s)",
                req.mechanism, scram_m.MECHANISM))
        return
    end

    if not server.authenticator then
        log:warn("no authenticator configured, refusing SCRAM")
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            "broker has no credentials configured; connect without AUTH")
        return
    end

    local banned, remaining = server.authenticator:is_banned(conn.ip)
    if banned then
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            string.format("ip banned for %d more seconds", remaining))
        return
    end

    local first, ferr = scram_m.parse_client_first(req.message)
    if not first then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL, ferr)
        return
    end

    local tls_cfg = server.tls
    local bound, cberr = scram_m.negotiate_cbind(first,
        scram_bindings(server, conn),
        tls_cfg and tls_cfg.channel_binding or "disabled")
    if not bound then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL, cberr)
        return
    end

    local credential, principal = server.authenticator:scram_credential(first.username)
    local combined_nonce = first.nonce .. scram_m.nonce(rng.bytes)
    local server_first = scram_m.server_first(combined_nonce,
        credential.salt, credential.iterations)

    conn.scram = {
        username     = first.username,
        principal    = principal,
        generation   = server.authenticator.generation,
        credential   = credential,
        nonce        = combined_nonce,
        client_first = first.bare,
        gs2          = first.gs2,
        cbind        = bound,
        server_first = server_first,
    }

    conn:send(proto.encode_auth_challenge(correl, server_first))
end

function M.auth_scram_final(server, conn, correl, payload)
    local state = conn.scram
    if not state then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL,
            "AUTH_SCRAM_FINAL without a preceding AUTH_SCRAM")
        return
    end
    conn.scram = nil

    local req = decode_or_close(conn, proto.decode_auth_scram_final, payload)
    if not req then return end

    local final, ferr = scram_m.parse_client_final(req.message)
    if not final then
        conn:close(Connection.REASON_BAD_PROTOCOL, proto.ERR_BAD_PROTOCOL, ferr)
        return
    end

    local function reject(reason)
        server.authenticator:note_failure(conn.ip, state.username)
        metrics.inc("moonmq_auth_failures_total", 1, { mechanism = "scram" })
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED, reason)
    end

    -- The ban check at AUTH_SCRAM time is not enough: the IP may have been
    -- banned by other connections between the two round trips.
    local banned = server.authenticator:is_banned(conn.ip)
    if banned then
        metrics.inc("moonmq_auth_failures_total", 1, { mechanism = "scram" })
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            "too many failed attempts; try again later")
        return
    end

    if final.nonce ~= state.nonce then
        reject("scram nonce mismatch")
        return
    end
    if not scram_m.check_cbind(state.gs2, final.cbind, state.cbind) then
        reject("scram channel-binding mismatch")
        return
    end

    local auth_message = scram_m.auth_message(
        state.client_first, state.server_first, final.without_proof)

    if not scram_m.verify_proof(state.credential.stored_key, auth_message, final.proof)
       or not state.principal then
        reject("invalid credentials")
        return
    end
    if state.generation ~= server.authenticator.generation then
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            "users were reloaded during login, retry")
        return
    end

    server.authenticator:note_success(conn.ip, state.username)
    conn.username  = state.username
    conn.principal = state.principal
    metrics.inc("moonmq_auth_success_total", 1, { mechanism = "scram" })
    conn:transition_to(Connection.STATE_AUTHENTICATED)
    conn:send(proto.encode_auth_ok(correl,
        scram_m.server_final(state.credential.server_key, auth_message)))
end

function M.goodbye(_server, conn, _correl, _payload)
    conn:close(Connection.REASON_CLIENT_GOODBYE)
end

return M
