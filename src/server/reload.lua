-- SIGHUP reloads: TLS certificates, and users/ACLs/quotas. Mixed into Server.
local Connection = require("src.server.connection")
local handlers   = require("src.server.handlers")
local metrics    = require("src.metrics")
local proto      = require("src.wire.protocol")
local tls_m      = require("src.io.tls")
local log        = require("src.log.logger").get("server")

local TLS_RELOAD_POLL_S = 1

local M = {}

function M:reload_tls()
    local reloaded, rotated, errors = tls_m.reload_all()
    for _, err in ipairs(errors) do
        log:error("TLS reload: %s", err)
    end
    if reloaded > 0 then metrics.inc("moonmq_tls_reloads_total", reloaded) end
    if #errors > 0 then
        metrics.inc("moonmq_tls_reload_failures_total", #errors)
    end
    log:info("TLS reload: %d listener(s) revalidated, %d certificate(s) changed, "
        .. "%d refused", reloaded, rotated, #errors)
    return reloaded, rotated, errors
end

function M:_refuse_auth_reload(reason)
    metrics.inc("moonmq_auth_reload_failures_total", 1)
    log:error("user reload refused, keeping the running users: %s", reason)
    return nil, reason
end

function M:reload_auth()
    if not self.auth_loader then
        return nil, "no config loader"
    end
    local store, quotas, err = self.auth_loader()
    if err then return self:_refuse_auth_reload(err) end

    if not self.authenticator then
        if store then
            return self:_refuse_auth_reload(
                "the broker started OPEN; enabling authentication needs a restart")
        end
        return true, 0, 0
    end
    if not store then
        return self:_refuse_auth_reload(
            "the new config has no users, which would make the broker OPEN; "
            .. "that needs a restart")
    end

    self.authenticator:replace_store(store)
    if self.quotas and quotas then
        self.quotas:replace_specs(quotas)
    elseif self.quotas then
        self.quotas:replace_specs(nil)
    else
        self.quotas = quotas
    end

    local updated, dropped, revoked = {}, {}, {}
    for _, conn in pairs(self.connections_by_id) do
        if conn.principal then
            local principal = self.authenticator:principal(conn.principal.username)
            if principal then
                conn.principal = principal
                local lost = handlers.revoked_read(conn)
                if lost then
                    revoked[#revoked + 1] = { conn = conn, what = lost }
                else
                    updated[#updated + 1] = conn
                end
            else
                dropped[#dropped + 1] = conn
            end
        end
    end
    for _, conn in ipairs(dropped) do
        log:info("conn=%s user %q was removed, closing", conn.id_short,
            conn.username or "?")
        conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_AUTH_FAILED,
            "user removed")
    end
    for _, r in ipairs(revoked) do
        log:info("conn=%s user %q lost read access to %s, closing", r.conn.id_short,
            r.conn.username or "?", r.what)
        r.conn:close(Connection.REASON_AUTH_FAILED, proto.ERR_NOT_AUTHORIZED,
            "read access revoked: " .. r.what)
        dropped[#dropped + 1] = r.conn
    end

    metrics.inc("moonmq_auth_reloads_total", 1)
    log:info("users reloaded: %d user(s): %s; %d connection(s) updated, %d closed",
        store:count(), store:describe(), #updated, #dropped)
    return true, #updated, #dropped
end

function M:_run_tls_reload_watch()
    while self.running do
        self.reactor:sleep(TLS_RELOAD_POLL_S)
        if self.tls_reload_requested then
            self.tls_reload_requested = false
            local ok, err = pcall(self.reload_tls, self)
            if not ok then log:error("TLS reload failed: %s", tostring(err)) end
        end
        if self.auth_reload_requested then
            self.auth_reload_requested = false
            local ok, err = pcall(self.reload_auth, self)
            if not ok then self:_refuse_auth_reload(tostring(err)) end
        end
    end
end

return M
