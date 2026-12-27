local socket  = require("socket")
local signal  = require("posix.signal")
local proto   = require("src.wire.protocol")
local Server  = require("src.server.server")
local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_graceful_shutdown_test"

describe("graceful shutdown", function()
    before_each(function() harness.rmdir(DIR) end)
    after_each(function()
        harness.rmdir(DIR)
        signal.signal(signal.SIGTERM, signal.SIG_DFL)
        signal.signal(signal.SIGINT, signal.SIG_DFL)
    end)

    local function serve(body)
        local port = harness.port()
        local server = assert(Server.new({ data_dir = DIR, host = "127.0.0.1", port = port }))
        local failure
        server.reactor:spawn(function()
            local ok, err = xpcall(body, debug.traceback, server, port)
            if not ok then failure = err; server.reactor:stop() end
        end)
        server.reactor:spawn(function() server.reactor:sleep(15); server.reactor:stop() end)
        local ok = server:start()
        if failure then error(failure, 0) end
        return ok
    end

    local function read_error(raw)
        raw:settimeout(1)
        local head = raw:receive(4)
        if not head then return nil end
        local _, _, payload = proto.parse_frame(raw:receive((string.unpack(">I4", head))))
        return proto.decode_error(payload).message
    end

    it("tells every client on SIGTERM and closes the partitions", function()
        local raws, t0 = {}, nil
        assert.is_true(serve(function(server, port)
            assert(server.broker:create_topic("orders", 1))
            for i = 1, 20 do raws[i] = assert(socket.connect("127.0.0.1", port)) end
            server.reactor:sleep(0.2)
            assert.are.equal(20, server.connections)
            t0 = socket.gettime()
            signal.raise(signal.SIGTERM)
        end))
        assert.is_true(socket.gettime() - t0 < 1.5)
        for i = 1, 20 do
            assert.are.equal("server shutting down", read_error(raws[i]))
            raws[i]:close()
        end
        local marker = io.open(DIR .. "/orders/partition-1/.clean-shutdown")
        assert.is_truthy(marker, "no .clean-shutdown marker")
        marker:close()
    end)

    it("is not held up by a client that stops reading", function()
        local raw, t0
        serve(function(server, port)
            raw = assert(socket.connect("127.0.0.1", port))
            server.reactor:sleep(0.1)
            local _, conn = next(server.connections_by_id)
            for _ = 1, 12 do conn:send(("x"):rep(1024 * 1024)) end
            server.reactor:sleep(0.1)
            t0 = socket.gettime()
            signal.raise(signal.SIGTERM)
        end)
        assert.is_true(socket.gettime() - t0 < 3)
        raw:close()
    end)

    it("stops at once on a second signal", function()
        local raw, t0 -- raw is kept: a collected socket closes itself
        serve(function(server, port)
            raw = assert(socket.connect("127.0.0.1", port))
            server.reactor:sleep(0.1)
            local _, conn = next(server.connections_by_id)
            conn.close = function() server.reactor:sleep(10) end
            t0 = socket.gettime()
            signal.raise(signal.SIGTERM)
            server.reactor:sleep(0.4)
            assert.is_true(server.draining)
            signal.raise(signal.SIGTERM)
        end)
        local took = socket.gettime() - t0
        raw:close()
        assert.is_true(took < 1.2, "took " .. took)
    end)

    it("still treats SIGHUP as a reload", function()
        local reloaded = false
        serve(function(server)
            server.reload_auth = function() reloaded = true; return true end
            signal.raise(signal.SIGHUP)
            server.reactor:sleep(1.3)
            assert.is_nil(server.shutdown_signal)
            server:stop()
        end)
        assert.is_true(reloaded)
    end)
end)
