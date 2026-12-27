local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_subscription_failure_test"

describe("a subscription the broker cannot continue", function()
    before_each(function() harness.rmdir(DIR) end)
    after_each(function() harness.rmdir(DIR) end)

    local function run(break_it)
        local rec, err, open
        harness.with_broker({ data_dir = DIR }, function(server, connect)
            local c = assert(connect())
            assert(c:create_topic("orders", 1))
            assert(c:subscribe("orders", "g"))
            local _, conn = next(server.connections_by_id)
            break_it(server, conn)
            local p = assert(connect())
            assert(p:produce("orders", "k", "v"))
            repeat rec, err = c:next_record(1.5) until not rec
            open = server.connections_by_id[conn.id] ~= nil
        end)
        return err, open
    end

    it("closes the connection with an error when a poll fails", function()
        local err, open = run(function(_, conn)
            conn.consumer.poll = function() return nil, "disk gone: /srv/data/x.log" end
        end)
        assert.is_truthy(err:find("subscription failed", 1, true), err)
        assert.is_nil(err:find("/srv", 1, true))
        assert.is_false(open)
    end)

    it("closes the connection when an offset commit fails", function()
        local err, open = run(function(_, conn)
            conn.consumer.commit_offset = function() return nil, "no space" end
        end)
        assert.is_truthy(err:find("subscription failed", 1, true), err)
        assert.is_false(open)
    end)

    it("closes the connection when the push loop raises", function()
        local err, open = run(function(_, conn)
            conn.consumer.poll = function() error("boom") end
        end)
        assert.is_truthy(err:find("subscription failed", 1, true), err)
        assert.is_false(open)
    end)
end)
