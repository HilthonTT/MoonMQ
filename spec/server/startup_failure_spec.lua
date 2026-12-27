local socket  = require("socket")
local Server  = require("src.server.server")
local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_startup_failure_test"

describe("startup with a listener port already taken", function()
    local taken, blocker

    before_each(function()
        harness.rmdir(DIR)
        taken = harness.port()
        blocker = assert(socket.bind("127.0.0.1", taken))
    end)
    after_each(function() blocker:close(); harness.rmdir(DIR) end)

    local cases = {
        client = function(o) o.port = taken end,
        metrics = function(o) o.metrics_port = taken end,
        cluster = function(o)
            o.cluster = { enabled = true, broker_id = "b1", port = taken, peers = {} }
        end,
        replication = function(o)
            o.replication = { enabled = true, role = "follower", replicate_port = taken }
        end,
    }
    for name, apply in pairs(cases) do
        it("fails cleanly for the " .. name .. " listener", function()
            local opts = { data_dir = DIR, host = "127.0.0.1", port = harness.port() }
            apply(opts)
            local server = assert(Server.new(opts))
            -- Only reached when start() ignores the failure and runs on.
            server.reactor:spawn(function() server.reactor:stop() end)
            local closed = false
            local close = server.broker.close
            server.broker.close = function(b) closed = true; return close(b) end

            local ok, err = server:start()
            assert.is_nil(ok)
            assert.is_truthy(err:find("address already in use", 1, true), err)
            assert.is_truthy(err:find(tostring(taken), 1, true), err)
            assert.is_truthy(err:find(name, 1, true), err)
            assert.is_true(closed)
            if opts.port ~= taken then
                assert(socket.bind("127.0.0.1", opts.port)):close()
            end
        end)
    end
end)
