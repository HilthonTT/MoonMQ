-- Exits 0 when the local broker answers GET /health on its metrics port.
-- Used by the container HEALTHCHECK; reads the same config as the broker.
local socket = require("socket")
local Config = require("src.config.loader")

local TIMEOUT_S = 2

local function fail(message)
    io.stderr:write("unhealthy: " .. tostring(message) .. "\n")
    os.exit(1)
end

local cfg, cerr = Config.load()
if not cfg then fail(cerr) end

local host = Config.get(cfg, "Server.MetricsHost", "127.0.0.1")
if host == "0.0.0.0" then host = "127.0.0.1" elseif host == "::" then host = "::1" end
local port = Config.get(cfg, "Server.MetricsPort", 9090)

local conn, err = socket.tcp()
if not conn then fail(err) end
conn:settimeout(TIMEOUT_S)

local ok
ok, err = conn:connect(host, port)
if not ok then fail(err) end

if type(Config.get(cfg, "Server.MetricsTls", nil)) == "table" then
    -- The probe asks its own host whether it is alive, not who it is.
    local wrapped, werr = require("ssl").wrap(conn,
        { mode = "client", protocol = "any", verify = "none" })
    if not wrapped then fail(werr) end
    conn = wrapped
    conn:settimeout(TIMEOUT_S)
    ok, err = conn:dohandshake()
    if not ok then fail(err) end
end

conn:send("GET /health HTTP/1.1\r\nHost: " .. host .. "\r\nConnection: close\r\n\r\n")
local status
status, err = conn:receive("*l")
conn:close()
if not status then fail(err) end
if not status:match("^HTTP/1%.%d 200 ") then fail(status) end
