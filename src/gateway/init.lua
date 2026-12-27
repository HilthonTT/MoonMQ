-- HTTP gateway: bearer-token-guarded REST in front of a broker.
local Reactor = require("src.net.reactor")
local ct      = require("src.core.ct")
local Pool    = require("src.gateway.pool")
local http    = require("src.gateway.http")
local routes  = require("src.gateway.routes")
local log     = require("src.log.logger").get("gateway")

local Gateway = {}
Gateway.__index = Gateway

Gateway.DEFAULT_HOST = "127.0.0.1"
Gateway.DEFAULT_PORT = 8080
Gateway.DEFAULT_MAX_CONNECTIONS = 64

function Gateway.authorized(req, token)
    if type(token) ~= "string" or token == "" then return false end
    local header = req and req.headers and req.headers["authorization"]
    if type(header) ~= "string" then return false end
    local presented = header:match("^[Bb][Ee][Aa][Rr][Ee][Rr]%s+(.-)%s*$")
    if not presented or presented == "" then return false end
    return ct.equal(presented, token)
end

function Gateway.new(opts)
    if type(opts.token) ~= "string" or opts.token == "" then
        return nil, "no gateway token configured: set Gateway.Token or "
            .. "MOONMQ_GATEWAY_TOKEN; every request must carry "
            .. "'Authorization: Bearer <token>'"
    end
    local max_connections = opts.max_connections or Gateway.DEFAULT_MAX_CONNECTIONS
    if type(max_connections) ~= "number" or max_connections < 1 then
        return nil, "Gateway.MaxConnections must be a positive number"
    end
    return setmetatable({
        reactor = Reactor.new(),
        host    = opts.host or Gateway.DEFAULT_HOST,
        port    = opts.port or Gateway.DEFAULT_PORT,
        token   = opts.token,
        max_connections = math.floor(max_connections),
        connections = 0,
        pool_opts = opts.pool_opts,
    }, Gateway)
end

-- The one route that needs no token: a probe that needs a credential fails for
-- the wrong reasons, and this one says nothing about the broker.
local function is_liveness(req)
    return req.method == "GET" and req.path:match("^[^?]*") == "/healthz"
end

function Gateway:_dispatch(req)
    if is_liveness(req) then return routes.route(req, self.pool) end
    if not Gateway.authorized(req, self.token) then
        return http.error(401, "missing or invalid bearer token")
    end
    return routes.route(req, self.pool)
end

function Gateway:_handle(sock, peer)
    local unread = true
    local ok, status, ctype, body = xpcall(function()
        local req, rerr, rstatus = http.read_head(self.reactor, sock)
        -- The token is checked before the body is read, so a peer without it
        -- cannot make the gateway buffer one.
        if req and (is_liveness(req) or Gateway.authorized(req, self.token)) then
            req, rerr, rstatus = http.read_body(self.reactor, sock, req)
            unread = req == nil
        end
        if not req then
            if not rstatus then return nil end
            return http.error(rstatus, rerr)
        end
        return self:_dispatch(req)
    end, debug.traceback)
    if not ok then
        log:error("request from %s failed: %s", tostring(peer), tostring(status))
        status, ctype, body = http.error(500, "internal error")
    end

    pcall(function()
        if status and http.write_response(self.reactor, sock, status, ctype, body)
            and unread then
            http.linger(self.reactor, sock)
        end
    end)
    pcall(function() sock:close() end)
end

function Gateway:_accept(sock, peer)
    if self.connections >= self.max_connections then
        pcall(function() sock:close() end)
        return
    end
    self.connections = self.connections + 1
    local ok, err = pcall(self._handle, self, sock, peer)
    self.connections = self.connections - 1
    if not ok then
        pcall(function() sock:close() end)
        log:error("connection from %s failed: %s", tostring(peer), tostring(err))
    end
end

function Gateway:start()
    self.pool_opts.reactor = self.reactor
    self.pool = Pool.new(self.pool_opts)

    local _, lerr = self.reactor:listen(self.host, self.port,
        function(sock, peer, _ip) self:_accept(sock, peer) end)
    if lerr then return nil, lerr end

    io.stderr:write(string.format(
        "[gateway] listening on %s:%d → moonmq %s:%d (pool max=%d, max connections=%d)\n",
        self.host, self.port,
        self.pool_opts.host, self.pool_opts.port, self.pool_opts.max or 8,
        self.max_connections))

    self.reactor:run()
    return true
end

function Gateway.options_from_config(cfg, getenv, warn)
    getenv = getenv or os.getenv
    warn = warn or function(msg) io.stderr:write("[gateway] " .. msg .. "\n") end
    cfg = cfg or {}
    local gcfg = cfg.Gateway or {}
    local scfg = cfg.Server  or {}
    local acfg = cfg.Auth    or {}

    local token = getenv("MOONMQ_GATEWAY_TOKEN")
    if type(gcfg.Token) == "string" and gcfg.Token ~= "" then token = gcfg.Token end
    if token == "" then token = nil end

    local username = gcfg.MoonMQUsername
    if type(username) ~= "string" or username == "" then
        username = acfg.Username
        if username then
            warn(string.format("Gateway.MoonMQUsername is not set; logging in as "
                .. "Auth.Username %q, which is a SUPERUSER. Configure a "
                .. "least-privilege user for the gateway.", tostring(username)))
        end
    end

    return {
        host = gcfg.Host or Gateway.DEFAULT_HOST,
        port = gcfg.Port or Gateway.DEFAULT_PORT,
        token = token,
        max_connections = gcfg.MaxConnections or Gateway.DEFAULT_MAX_CONNECTIONS,
        pool_opts = {
            max            = gcfg.PoolMax or 8,
            host           = gcfg.MoonMQHost or "127.0.0.1",
            port           = gcfg.MoonMQPort or scfg.Port or 9092,
            username       = username,
            password       = gcfg.MoonMQPassword,
            client_name    = "moonmq-gateway",
            client_version = "0.1.0",
            timeout        = gcfg.MoonMQTimeout or 30,
        },
    }
end

Gateway.read_http_request = http.read_request
Gateway.route = routes.route

return Gateway
