local socket = require("socket")
local proto = require("src.wire.protocol")
local uuid = require("src.core.uuid")
local msg_m = require("src.record.message")
local headers_m = require("src.record.headers")
local dlq_env = require("src.record.dlq_envelope")
local scram = require("src.security.scram")
local pbkdf2 = require("src.core.pbkdf2")
local rng = require("src.core.rng")
local tls_m = require("src.io.tls")
local Reactor = require("src.net.reactor")

local DEFAULT_TIMEOUT = 30
local MAX_FRAME       = 16 * 1024 * 1024

local MECHANISMS = {
    plain = "plain", external = "external",
    scram = "scram", ["scram-sha-256"] = "scram",
}

local CODEC_BY_NAME = {
    none   = msg_m.CODEC_NONE,
    gzip   = msg_m.CODEC_GZIP,
    snappy = msg_m.CODEC_SNAPPY,
}

local Client = {}
Client.__index = Client

local MAX_LEADER_REDIRECTS = 3

local function split_address(address)
    local host, port = tostring(address):match("^%[?([^%]]-)%]?:(%d+)$")
    if not host or host == "" then return nil end
    return host, tonumber(port)
end

-- A reactor client connects without blocking the loop. LuaSocket tries only the
-- first address of a name in non-blocking mode, so walk them here.
local function dial_on_reactor(reactor, host, port, deadline)
    local addresses, derr = socket.dns.getaddrinfo(host)
    if not addresses then return nil, derr end
    local err = "no addresses"
    for _, address in ipairs(addresses) do
        local sock = socket.tcp()
        sock:settimeout(0)
        local ok
        ok, err = sock:connect(address.addr, port)
        if not ok and Reactor.would_block(err) then
            if reactor:park(sock, err, "write", deadline) then
                -- Asking again reports how the attempt ended.
                ok, err = sock:connect(address.addr, port)
                ok = ok or err == "already connected"
            else
                err = "timeout"
            end
        end
        if ok then return sock end
        sock:close()
    end
    return nil, err
end

local function dial(opts, host, port)
    local timeout = opts.timeout or DEFAULT_TIMEOUT
    if opts.reactor then
        return dial_on_reactor(opts.reactor, host, port, socket.gettime() + timeout)
    end
    local sock, serr = socket.tcp()
    if not sock then return nil, serr end
    sock:settimeout(timeout)
    local ok, err = sock:connect(host, port)
    if not ok then
        sock:close()
        return nil, err
    end
    return sock
end

local function connect(opts, host, port)
    local cbind, cbind_type = nil, nil
    local sock, cerr = dial(opts, host, port)
    if not sock then
        return nil, string.format("connect %s:%d: %s", host, port, tostring(cerr))
    end

    if opts.tls then
        local cfg, terr = tls_m.client_config(opts.tls, "client tls")
        if not cfg then
            sock:close()
            return nil, terr or "tls: nothing configured"
        end
        local ok, aerr = tls_m.require_available("client tls")
        if not ok then
            sock:close()
            return nil, aerr
        end
        sock:settimeout(opts.timeout or DEFAULT_TIMEOUT)
        local secured, herr = tls_m.connect_handshake(
            sock, cfg, host, opts.timeout or DEFAULT_TIMEOUT)
        if not secured then
            return nil, string.format("tls %s:%d: %s", host, port, tostring(herr))
        end
        sock = secured
        if opts.channel_binding ~= false then
            -- tls-exporter binds to this session; tls-server-end-point only
            -- to the certificate. Brokers older than tls-exporter support
            -- refuse it, so opts.channel_binding = "tls-server-end-point"
            -- pins the older type.
            local exporter = opts.channel_binding ~= tls_m.CBIND_TYPE
                and tls_m.exporter_binding(sock)
            if exporter then
                cbind, cbind_type = exporter, tls_m.CBIND_EXPORTER
            else
                cbind = tls_m.peer_endpoint_hash(sock)
                cbind_type = cbind and tls_m.CBIND_TYPE or nil
            end
        end
    end

    local c = setmetatable({
        sock = sock,
        cbind = cbind,
        cbind_type = cbind_type,
        reactor = opts.reactor,
        timeout = opts.timeout or DEFAULT_TIMEOUT,
        min_iterations = opts.min_iterations,
        host = host,
        port = port,
        closed = false,
        push_handler = nil,
        pid = nil,
        compression = CODEC_BY_NAME[tostring(opts.compression or "none"):lower()]
                      or msg_m.CODEC_NONE,
        isolation = (tostring(opts.isolation or "read_uncommitted"):lower()
                     == "read_committed")
                    and proto.ISOLATION_READ_COMMITTED
                    or proto.ISOLATION_READ_UNCOMMITTED,
        next_seq = {},
        unacked = {},
        pushed = {},
        pushed_head = 1,
        group_id = nil,
        member_id = nil,
    }, Client)

    if not c.reactor then
        sock:settimeout(c.timeout)
    end

    local hcorrel = uuid.bytes()
    local ok, err = c:_write(proto.encode_hello(hcorrel))
    if not ok then c:close(); return nil, "send hello: " .. err end

    local op, _, payload, rerr = c:_read_until(hcorrel)
    if not op then c:close(); return nil, "read welcome: " .. rerr end
    if op == proto.OP_ERROR then
        local e = proto.decode_error(payload)
        c:close()
        return nil, "hello: " .. (e and e.message or "?")
    end
    if op ~= proto.OP_WELCOME then
        c:close()
        return nil, string.format("expected WELCOME, got 0x%02x", op)
    end

    if opts.client_name then
        local idc = uuid.bytes()
        c:_write(proto.encode_identify_client(idc,
            opts.client_name, opts.client_version or "0.0.0"))
        c:_read_until(idc)
    end

    local mechanism = MECHANISMS[tostring(opts.mechanism or "plain"):lower()]
    if mechanism == "external" then
        local aerr = c:_auth_external(opts.username)
        if aerr then c:close(); return nil, aerr end
    elseif opts.username then
        if mechanism == "scram" then
            local aerr = c:_auth_scram(opts.username, opts.password or "")
            if aerr then c:close(); return nil, aerr end
        else
            local acorrel = uuid.bytes()
            ok, err = c:_write(proto.encode_auth(acorrel,
                opts.username, opts.password or ""))
            if not ok then c:close(); return nil, "send auth: " .. err end

            op, _, payload, rerr = c:_read_until(acorrel)
            if not op then c:close(); return nil, "read auth_ok: " .. rerr end
            if op == proto.OP_ERROR then
                local e = proto.decode_error(payload)
                c:close()
                return nil, "auth: " .. (e and e.message or "?")
            end
            if op ~= proto.OP_AUTH_OK then
                c:close()
                return nil, string.format("expected AUTH_OK, got 0x%02x", op)
            end
        end
    end

    if opts.producer_name or opts.idempotent then
        local icorrel = uuid.bytes()
        ok, err = c:_write(proto.encode_init_producer_id(icorrel,
            opts.producer_name))
        if not ok then c:close(); return nil, "send init_producer_id: " .. err end

        op, _, payload, rerr = c:_read_until(icorrel)
        if not op then c:close(); return nil, "read producer_id: " .. rerr end
        if op == proto.OP_ERROR then
            local e = proto.decode_error(payload)
            c:close()
            return nil, "init_producer_id: " .. (e and e.message or "?")
        end
        if op ~= proto.OP_PRODUCER_ID then
            c:close()
            return nil, string.format("expected PRODUCER_ID, got 0x%02x", op)
        end
        local pinfo, perr = proto.decode_producer_id(payload)
        if not pinfo then
            c:close()
            return nil, "decode producer_id: " .. perr
        end
        c.pid   = pinfo.pid
        c.epoch = pinfo.epoch
        c.producer_name = opts.producer_name
    end

    return c
end

function Client.new(opts)
    opts = opts or {}
    -- Falling back to plain on a typo would put the password on the wire.
    if not MECHANISMS[tostring(opts.mechanism or "plain"):lower()] then
        return nil, string.format("unknown mechanism %q (plain, scram-sha-256 or external)",
            tostring(opts.mechanism))
    end
    local targets = {}
    if type(opts.hosts) == "table" and #opts.hosts > 0 then
        for _, address in ipairs(opts.hosts) do
            local host, port = split_address(address)
            if host then targets[#targets + 1] = { host = host, port = port } end
        end
        if #targets == 0 then return nil, "opts.hosts has no host:port entries" end
    else
        targets[1] = { host = opts.host or "127.0.0.1", port = opts.port or 9092 }
    end

    local last_err
    for _, target in ipairs(targets) do
        local host, port = target.host, target.port
        for _ = 0, MAX_LEADER_REDIRECTS do
            local c, err = connect(opts, host, port)
            if c then return c end
            last_err = err
            local next_host, next_port = split_address(
                type(err) == "string" and err:match("leader=(%S+)") or "")
            if not next_host or (next_host == host and next_port == port) then break end
            host, port = next_host, next_port
        end
    end
    return nil, last_err
end

-- The stream is unusable: the peer is gone, or our place in it is lost.
function Client:_fail()
    self.closed = true
    pcall(function() self.sock:close() end)
end

function Client:_write(data)
    if self.closed then return nil, "closed" end

    local ok, err
    if self.reactor then
        ok, err = self.reactor:send_all(self.sock, data, socket.gettime() + self.timeout)
    else
        ok, err = self.sock:send(data)
    end
    if not ok then
        -- Part of the frame may be out, so nothing can follow it.
        self:_fail()
        return nil, err or "send failed"
    end
    return true, nil
end

-- Reads exactly `n` bytes. What arrived before a timeout is kept for the next
-- call, so a timeout never loses the position in the stream.
function Client:_read_bytes(n, deadline)
    if self.closed then return nil, "closed" end
    if self.reactor then self.sock:settimeout(0) end

    local parts = self.rx_parts or {}
    local have  = self.rx_have or 0
    while have < n do
        local data, err, partial = self.sock:receive(n - have)
        data = data or partial
        if data and #data > 0 then
            parts[#parts + 1] = data
            have = have + #data
        end
        if have < n and err then
            self.rx_parts, self.rx_have = parts, have
            -- luasec reports a blocking read that timed out as wantread.
            if not Reactor.would_block(err) then
                self:_fail()
                return nil, err
            end
            if not self.reactor then return nil, "timeout" end
            if socket.gettime() >= deadline
                or not self.reactor:park(self.sock, err, "read", deadline) then
                return nil, "timeout"
            end
        end
    end
    self.rx_parts, self.rx_have = nil, nil
    return table.concat(parts), nil
end

function Client:_read_frame(deadline)
    deadline = deadline or (socket.gettime() + self.timeout)
    if not self.rx_frame_len then
        local len_bytes, err = self:_read_bytes(4, deadline)
        if not len_bytes then return nil, nil, nil, err end
        local frame_len = string.unpack(">I4", len_bytes)
        if frame_len > MAX_FRAME then
            self:_fail()
            return nil, nil, nil, "frame too large from server"
        end
        self.rx_frame_len = frame_len
    end
    local body, berr = self:_read_bytes(self.rx_frame_len, deadline)
    if not body then return nil, nil, nil, berr end
    self.rx_frame_len = nil

    local op, correl, payload, perr = proto.parse_frame(body)
    if not op then
        self:_fail()
        return nil, nil, nil, perr
    end
    if op == proto.OP_ERROR and correl == uuid.ZERO then
        -- An error that answers no request is the broker saying why it is
        -- about to hang up.
        self:_fail()
        local e = proto.decode_error(payload)
        return nil, nil, nil, "connection closed by broker: " .. (e and e.message or "?")
    end
    return op, correl, payload, nil
end

function Client:_read_until(target_correl)
    -- One deadline for the whole wait: heartbeats and pushed records keep the
    -- socket busy without bringing the reply any closer.
    local deadline = socket.gettime() + self.timeout
    while true do
        local op, c, payload, err = self:_read_frame(deadline)
        if not op then
            self.reply_lost = true
            return nil, nil, nil, err
        end

        if op == proto.OP_HEARTBEAT_REQ then
            self:_write(proto.encode_heartbeat_resp(c))
        elseif op == proto.OP_HEARTBEAT_RESP then
        elseif c == target_correl then
            return op, c, payload, nil
        elseif c == uuid.ZERO and op == proto.OP_RECORD then
            if self.push_handler then
                local rec = self:_decode_record(payload)
                if rec then self.push_handler(rec) end
            else
                -- The broker has already committed past this record: keep it
                -- for next_record, or nobody ever sees it.
                self.pushed_tail = (self.pushed_tail or 0) + 1
                self.pushed[self.pushed_tail] = payload
            end
        end
        if socket.gettime() > deadline then
            self.reply_lost = true
            return nil, nil, nil, "timeout"
        end
    end
end

function Client:_call(encode, expect_op, expect_name)
    local correl = uuid.bytes()
    local ok, err = self:_write(encode(correl))
    if not ok then return nil, err end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return nil, rerr end
    if op == proto.OP_ERROR then
        return nil, (proto.decode_error(payload) or { message = "?" }).message
    end
    if expect_op and op ~= expect_op then
        return nil, string.format("expected %s, got 0x%02x", expect_name, op)
    end
    return payload or "", op
end

-- SASL EXTERNAL: the broker takes the identity from this connection's TLS
-- client certificate. `username`, when given, picks which of the users
-- the certificate maps to.
function Client:_auth_external(username)
    local correl = uuid.bytes()
    local ok, err = self:_write(
        proto.encode_auth_scram(correl, scram.EXTERNAL, username or ""))
    if not ok then return "send external auth: " .. tostring(err) end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return "read auth_ok: " .. tostring(rerr) end
    if op == proto.OP_ERROR then
        local e = proto.decode_error(payload)
        return "external: " .. (e and e.message or "?")
    end
    if op ~= proto.OP_AUTH_OK then
        return string.format("expected AUTH_OK, got 0x%02x", op)
    end
    return nil
end

function Client:_auth_scram(username, password)
    local client_nonce = scram.nonce(rng.bytes)
    local client_first, client_first_bare, gs2 = scram.client_first(
        username, client_nonce, self.cbind and self.cbind_type or nil)

    local correl = uuid.bytes()
    local ok, err = self:_write(
        proto.encode_auth_scram(correl, scram.MECHANISM, client_first))
    if not ok then return "send scram client-first: " .. tostring(err) end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return "read scram challenge: " .. tostring(rerr) end
    if op == proto.OP_ERROR then
        local e = proto.decode_error(payload)
        return "scram: " .. (e and e.message or "?")
    end
    if op ~= proto.OP_AUTH_CHALLENGE then
        return string.format("expected AUTH_CHALLENGE, got 0x%02x", op)
    end

    local challenge, cerr = proto.decode_auth_challenge(payload)
    if not challenge then return "scram challenge: " .. tostring(cerr) end

    local server_first, serr = scram.parse_server_first(challenge.message, client_nonce,
        { min_iterations = self.min_iterations })
    if not server_first then return "scram: " .. serr end

    local salted = pbkdf2.pbkdf2_hmac_sha256(password, server_first.salt,
        server_first.iterations, 32)
    local client_final, expected_signature = scram.client_final(
        salted, client_first_bare, challenge.message, server_first.nonce,
        gs2 .. (self.cbind or ""))

    local fcorrel = uuid.bytes()
    ok, err = self:_write(proto.encode_auth_scram_final(fcorrel, client_final))
    if not ok then return "send scram client-final: " .. tostring(err) end

    op, _, payload, rerr = self:_read_until(fcorrel)
    if not op then return "read auth_ok: " .. tostring(rerr) end
    if op == proto.OP_ERROR then
        local e = proto.decode_error(payload)
        return "scram: " .. (e and e.message or "?")
    end
    if op ~= proto.OP_AUTH_OK then
        return string.format("expected AUTH_OK, got 0x%02x", op)
    end

    local final, ferr = proto.decode_auth_ok(payload)
    if not final then return "scram server-final: " .. tostring(ferr) end
    local verified, verr = scram.verify_server_final(final.message, expected_signature)
    if not verified then return "scram: " .. verr end

    return nil
end

function Client:_decode_record(payload)
    return proto.decode_record(payload)
end

-- An idempotent produce whose outcome is unknown still owns its sequence
-- number: the broker answers a second use of it with the first one's ack. Only
-- the same request may follow, or the new record would be silently dropped.
function Client:_claim_seq(topic, frame)
    local body = frame:sub(22)
    local unknown = self.unacked[topic]
    if unknown and unknown ~= body then
        return nil, "the outcome of the previous produce to this topic is unknown; "
            .. "retry it unchanged, or reconnect"
    end
    self.unacked[topic] = body
    return true
end

function Client:produce(topic, key, value, headers)
    assert(type(topic) == "string", "topic must be a string")
    assert(type(key) == "string", "key must be a string")
    local hlist, herr = headers_m.normalize(headers)
    if not hlist then return nil, herr end

    local correl = uuid.bytes()
    local frame
    local seq_used

    if self.pid then
        seq_used = self.next_seq[topic] or 0
        frame = proto.encode_produce_idempotent(
            correl, self.pid, seq_used, topic, key, value,
            self.epoch or 0, self.compression, hlist)
        local claimed, claim_err = self:_claim_seq(topic, frame)
        if not claimed then return nil, claim_err end
    else
        frame = proto.encode_produce(correl, topic, key, value, self.compression, hlist)
    end

    local ok, err = self:_write(frame)
    if not ok then return nil, err end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return nil, rerr end
    if seq_used ~= nil then self.unacked[topic] = nil end

    if op == proto.OP_ERROR then
        return nil, (proto.decode_error(payload) or { message = "?" }).message
    end
    if op ~= proto.OP_PRODUCE_ACK or #payload < 12 then
        return nil, string.format("expected PRODUCE_ACK, got 0x%02x", op)
    end
    local partition, offset = string.unpack(">I4I8", payload)
    if seq_used ~= nil then
        self.next_seq[topic] = seq_used + 1
    end
    return { partition = partition, offset = offset, seq = seq_used }
end

function Client:produce_batch(topic, records)
    assert(type(topic) == "string", "topic must be a string")
    assert(type(records) == "table" and #records > 0,
        "records must be a non-empty list")

    local normalized = {}
    for i = 1, #records do
        local r = records[i]
        if type(r) == "string" then
            normalized[i] = { key = "", value = r }
        else
            local hlist, herr = headers_m.normalize(r.headers)
            if not hlist then return nil, string.format("record %d: %s", i, herr) end
            normalized[i] = { key = r.key or "", value = r.value or "", headers = hlist }
        end
    end

    local base_seq
    local opts = { codec = self.compression }
    if self.pid then
        base_seq       = self.next_seq[topic] or 0
        opts.pid       = self.pid
        opts.base_seq  = base_seq
        opts.epoch     = self.epoch or 0
    end

    local correl = uuid.bytes()
    local frame = proto.encode_produce_batch(correl, topic, normalized, opts)
    if base_seq ~= nil then
        local claimed, claim_err = self:_claim_seq(topic, frame)
        if not claimed then return nil, claim_err end
    end
    local ok, err = self:_write(frame)
    if not ok then return nil, err end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return nil, rerr end
    if base_seq ~= nil then self.unacked[topic] = nil end
    if op == proto.OP_ERROR or not payload then
        return nil, (proto.decode_error(payload) or { message = "?" }).message
    end
    if op ~= proto.OP_PRODUCE_BATCH_ACK then
        return nil, string.format("expected PRODUCE_BATCH_ACK, got 0x%02x", op)
    end

    local res, derr = proto.decode_produce_batch_ack(payload)
    if not res then return nil, "decode produce_batch_ack: " .. tostring(derr) end

    if base_seq ~= nil then
        for i = 1, #res.acks do res.acks[i].seq = base_seq + i - 1 end
        self.next_seq[topic] = base_seq + #res.acks
    end

    if res.code ~= 0 then
        return res.acks, res.message ~= "" and res.message
            or string.format("produce_batch failed after %d record(s)", #res.acks)
    end
    return res.acks, nil
end

function Client:produce_at_seq(topic, key, value, seq, headers)
    assert(self.pid, "produce_at_seq requires an idempotent client")
    assert(type(seq) == "number" and seq >= 0, "seq must be a non-negative number")
    local hlist, herr = headers_m.normalize(headers)
    if not hlist then return nil, herr end

    local correl = uuid.bytes()
    local frame = proto.encode_produce_idempotent(
        correl, self.pid, seq, topic, key, value, self.epoch or 0, self.compression, hlist)
    local ok, err = self:_write(frame)
    if not ok then return nil, err end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return nil, rerr end
    if op == proto.OP_ERROR or not payload then
        return nil, (proto.decode_error(payload) or { message = "?" }).message
    end
    local partition, offset = string.unpack(">I4I8", payload)
    return { partition = partition, offset = offset, seq = seq }
end

function Client:fetch(topic, group, max_records, batched)
    max_records = max_records or 100
    if batched == nil then batched = true end

    local correl = uuid.bytes()
    local flags = proto.FETCH_FLAG_HEADERS | (batched and proto.FETCH_FLAG_BATCHED or 0)
    local data = proto.encode_fetch(correl, topic, group, max_records,
        self.isolation, flags)
    local ok, err = self:_write(data)
    if not ok then return nil, err end

    local records = {}
    while true do
        local op, _, payload, rerr = self:_read_until(correl)
        if not op then return nil, rerr end
        if op == proto.OP_ERROR then
            return nil, (proto.decode_error(payload) or { message = "?" }).message
        end
        if op == proto.OP_OK then return records end
        if op == proto.OP_RECORD_BATCH then
            local batch, derr = proto.decode_record_batch(payload, true)
            if not batch then return nil, "decode record_batch: " .. tostring(derr) end
            for i = 1, #batch do records[#records + 1] = batch[i] end
        elseif op == proto.OP_RECORD then
            local r, derr = self:_decode_record(payload)
            if not r then return nil, "decode record: " .. tostring(derr) end
            records[#records + 1] = r
        else
            return nil, string.format("unexpected op 0x%02x during fetch", op)
        end
    end
end

function Client:subscribe(topic, group)
    local correl = uuid.bytes()
    local ok, err = self:_write(
        proto.encode_subscribe(correl, topic, group, self.isolation))
    if not ok then return nil, err end

    local op, _, payload, rerr = self:_read_until(correl)
    if not op then return nil, rerr end
    if op == proto.OP_ERROR then
        return nil, (proto.decode_error(payload) or { message = "?" }).message
    end
    if op ~= proto.OP_OK then
        return nil, string.format("expected OK for subscribe, got 0x%02x", op)
    end
    return true
end

function Client:_next_pushed()
    local payload = self.pushed[self.pushed_head]
    if not payload then return nil end
    self.pushed[self.pushed_head] = nil
    self.pushed_head = self.pushed_head + 1
    return payload
end

function Client:next_record(timeout)
    local queued = self:_next_pushed()
    if queued then return self:_decode_record(queued) end

    local deadline = timeout and (socket.gettime() + timeout) or nil

    local original_timeout = self.timeout
    if not self.reactor then
        self.sock:settimeout(timeout and math.min(0.1, timeout) or 0.1)
    end

    local function restore()
        if not self.reactor and not self.closed then
            self.sock:settimeout(original_timeout)
        end
    end

    while true do
        if deadline and socket.gettime() > deadline then
            restore()
            return nil, "timeout"
        end

        local op, c, payload, err = self:_read_frame(deadline or math.huge)
        if not op then
            if err == "timeout" then
            else
                restore()
                return nil, err
            end
        elseif op == proto.OP_HEARTBEAT_REQ then
            self:_write(proto.encode_heartbeat_resp(c))
        elseif op == proto.OP_RECORD and c == uuid.ZERO then
            restore()
            return self:_decode_record(payload)
        end
    end
end

function Client:commit(topic, partition, offset)
    local payload, err = self:_call(function(correl)
        return proto.encode_commit(correl, topic, partition, offset)
    end)
    if not payload then return nil, err end
    return true
end

function Client:nack(topic, partition, offset, reason)
    assert(type(topic) == "string", "topic must be a string")
    local payload, err = self:_call(function(correl)
        return proto.encode_nack(correl, topic, partition, offset, reason)
    end, proto.OP_NACK_ACK, "NACK_ACK")
    if not payload then return nil, err end
    return proto.decode_nack_ack(payload)
end

Client.decode_dlq_value = dlq_env.decode

function Client:create_topic(name, num_partitions)
    local payload, err = self:_call(function(correl)
        return proto.encode_create_topic(correl, name, num_partitions)
    end)
    if not payload then return nil, err end
    return true
end

function Client:list_topics()
    local payload, err = self:_call(proto.encode_list_topics)
    if not payload then return nil, err end
    return proto.decode_topic_list(payload)
end

function Client:list_offsets(topic)
    assert(type(topic) == "string", "topic must be a string")

    local payload, err = self:_call(function(correl)
        return proto.encode_list_offsets(correl, topic)
    end, proto.OP_OFFSETS, "OFFSETS")
    if not payload then return nil, err end
    return proto.decode_offsets(payload)
end

function Client:offsets_for_times(topic, timestamp_ms)
    assert(type(topic) == "string", "topic must be a string")
    assert(math.type(timestamp_ms) == "integer" and timestamp_ms >= 0,
        "timestamp_ms must be a non-negative integer (milliseconds)")

    local payload, err = self:_call(function(correl)
        return proto.encode_list_offsets(correl, topic, timestamp_ms)
    end, proto.OP_OFFSETS, "OFFSETS")
    if not payload then return nil, err end

    local entries, derr = proto.decode_offsets(payload)
    if not entries then return nil, derr end
    if not entries.for_times then
        return nil, "broker does not support offset-for-timestamp"
    end
    return entries.for_times
end

function Client:delete_topic(name)
    assert(type(name) == "string", "name must be a string")

    local payload, err = self:_call(function(correl)
        return proto.encode_delete_topic(correl, name)
    end)
    if not payload then return nil, err end
    return true
end

function Client:describe_topic(name)
    assert(type(name) == "string", "name must be a string")

    local payload, err = self:_call(function(correl)
        return proto.encode_describe_topic(correl, name)
    end, proto.OP_TOPIC_DESCRIPTION, "TOPIC_DESCRIPTION")
    if not payload then return nil, err end
    return proto.decode_topic_description(payload)
end

function Client:alter_topic_config(name, config)
    assert(type(name) == "string", "name must be a string")
    assert(type(config) == "table", "config must be a table")

    local payload, err = self:_call(function(correl)
        return proto.encode_alter_topic_config(correl, name, config)
    end)
    if not payload then return nil, err end
    return true
end

function Client:create_partitions(name, total)
    assert(type(name) == "string", "name must be a string")
    assert(math.type(total) == "integer" and total >= 1,
        "total must be a positive integer")

    local payload, err = self:_call(function(correl)
        return proto.encode_create_partitions(correl, name, total)
    end)
    if not payload then return nil, err end
    return true
end

function Client:list_groups()
    local payload, err = self:_call(proto.encode_list_groups,
        proto.OP_GROUP_LIST, "GROUP_LIST")
    if not payload then return nil, err end
    return proto.decode_group_list(payload)
end

function Client:describe_group(group_id)
    assert(type(group_id) == "string", "group_id must be a string")

    local payload, err = self:_call(function(correl)
        return proto.encode_describe_group(correl, group_id)
    end, proto.OP_GROUP_DESCRIPTION, "GROUP_DESCRIPTION")
    if not payload then return nil, err end
    return proto.decode_group_description(payload)
end

function Client:delete_group(group_id)
    assert(type(group_id) == "string", "group_id must be a string")

    local payload, err = self:_call(function(correl)
        return proto.encode_delete_group(correl, group_id)
    end)
    if not payload then return nil, err end
    return true
end

function Client:join_group(group_id, topics, member_id)
    assert(type(group_id) == "string", "group_id must be a string")
    if type(topics) == "string" then topics = { topics } end
    assert(type(topics) == "table" and #topics > 0, "topics must be a non-empty list")

    local payload, err = self:_call(function(correl)
        return proto.encode_join_group(correl, group_id, member_id or "", topics)
    end, proto.OP_GROUP_ASSIGNMENT, "GROUP_ASSIGNMENT")
    if not payload then return nil, err end

    local res, derr = proto.decode_group_assignment(payload)
    if not res then return nil, "decode assignment: " .. tostring(derr) end
    self.group_id  = group_id
    self.member_id = res.member_id
    return res
end

function Client:group_heartbeat(group_id, member_id)
    group_id  = group_id  or self.group_id
    member_id = member_id or self.member_id
    assert(group_id and member_id, "not a member of any group (call join_group first)")

    local payload, err = self:_call(function(correl)
        return proto.encode_group_heartbeat(correl, group_id, member_id)
    end)
    if not payload then return nil, err end
    return true
end

function Client:leave_group(group_id, member_id)
    group_id  = group_id  or self.group_id
    member_id = member_id or self.member_id
    assert(group_id and member_id, "not a member of any group (call join_group first)")

    local payload, err = self:_call(function(correl)
        return proto.encode_leave_group(correl, group_id, member_id)
    end)
    if not payload then return nil, err end
    self.group_id  = nil
    self.member_id = nil
    return true
end


local function _txn_expect_ok(c, encode)
    local payload, err = c:_call(encode, proto.OP_OK, "OK")
    if not payload then return nil, err end
    return true
end

function Client:begin_transaction()
    assert(self.producer_name, "transactions require a producer_name client")
    return _txn_expect_ok(self, proto.encode_begin_txn)
end

function Client:commit_transaction()
    return _txn_expect_ok(self, function(correl)
        return proto.encode_end_txn(correl, true)
    end)
end

function Client:abort_transaction()
    return _txn_expect_ok(self, function(correl)
        return proto.encode_end_txn(correl, false)
    end)
end

function Client:send_offsets_to_transaction(group, offsets)
    assert(type(group) == "string", "group must be a string")
    assert(type(offsets) == "table", "offsets must be a list")
    return _txn_expect_ok(self, function(correl)
        return proto.encode_txn_offset_commit(correl, group, offsets)
    end)
end

function Client:close()
    if self.closed then return end
    -- A courtesy: one attempt, without waiting for a peer that is not reading.
    pcall(function()
        self.sock:settimeout(0)
        self.sock:send(proto.encode_goodbye(uuid.bytes()))
    end)
    self:_fail()
end


return Client
