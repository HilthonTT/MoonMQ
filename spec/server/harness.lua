-- Runs a real broker and its clients on one reactor, inside the test process.
local Server  = require("src.server.server")
local Client  = require("src.client")
local Reactor = require("src.net.reactor")
local proto   = require("src.wire.protocol")
local uuid    = require("src.core.uuid")

local M = {}

local next_port = 23100

function M.port()
    next_port = next_port + 1
    return next_port
end

function M.rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

function M.unframe(frame) return proto.parse_frame(frame:sub(5)) end

-- A stand-in connection that records what the handlers send.
function M.fake_conn(fields)
    local conn = {
        id = uuid.bytes(), id_short = "test", subscriptions = {}, seq_state = {},
        sent = {}, pending_bytes = 0,
        send = function(self, frame) self.sent[#self.sent + 1] = frame; return true end,
    }
    for k, v in pairs(fields or {}) do conn[k] = v end
    return conn
end

-- Calls a handler with an encoded frame and returns the op, payload and (for
-- an error) the decoded error of its last reply.
function M.call(handler, server, conn, frame)
    local _, _, payload = M.unframe(frame)
    handler(server, conn, uuid.bytes(), payload)
    local op, _, reply = M.unframe(conn.sent[#conn.sent])
    return op, reply, op == proto.OP_ERROR and proto.decode_error(reply) or nil
end

-- Starts a broker, runs `body(server, connect)` in a coroutine, stops, and
-- returns what start() returned. Errors in `body` are raised here.
function M.with_broker(opts, body)
    opts.host = "127.0.0.1"
    opts.port = opts.port or M.port()
    local server = assert(Server.new(opts))
    local failure, finished
    server.reactor:spawn(function()
        local ok, err = xpcall(body, debug.traceback, server, function(copts)
            local o = { host = "127.0.0.1", port = opts.port, reactor = server.reactor,
                        username = "u", password = "p", timeout = 5 }
            for k, v in pairs(copts or {}) do o[k] = v end
            return Client.new(o)
        end)
        finished = true
        if not ok then failure = err end
        server.reactor:stop()
    end)
    server.reactor:spawn(function() server.reactor:sleep(20); server.reactor:stop() end)
    local ok, err = server:start()
    if failure then error(failure, 0) end
    return ok, err, finished
end

-- Runs `body(reactor)` on a fresh reactor and stops it afterwards.
function M.with_reactor(body, limit)
    local r = Reactor.new()
    local failure, finished
    r:spawn(function()
        local ok, err = xpcall(body, debug.traceback, r)
        finished = true
        if not ok then failure = err end
        r:stop()
    end)
    r:spawn(function() r:sleep(limit or 10); r:stop() end)
    r:run()
    r:shutdown()
    if failure then error(failure, 0) end
    assert(finished, "the test body never finished")
end

return M
