local brk_m      = require("src.broker")
local consumer_m = require("src.broker.consumer")
local txn_m      = require("src.broker.txn_coordinator")
local message    = require("src.record.message")

local BASE_DIR = "/tmp/moonmq_txn_atomicity_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local S = txn_m.STATES

describe("transaction atomicity", function()
    local broker, txns, pid, epoch

    before_each(function()
        rmdir(BASE_DIR)
        broker = assert(brk_m.Broker.new(BASE_DIR))
        txns = broker.transactions
        assert(broker:create_topic("out", 2))
        pid, epoch = assert(broker.producer_state:get_or_create_producer("tx"))
    end)
    after_each(function() broker:close(); rmdir(BASE_DIR) end)

    local function produce(partition, value, ep)
        assert(txns:add_partition("tx", pid, ep or epoch, "out", partition))
        return assert(broker.topic_manager.topics.out.partitions[partition]:write_message(
            message.Message.new("k", value, 1, message.ATTR_TXN, pid, ep or epoch)))
    end

    local function committed_values()
        local c = consumer_m.Consumer.new(broker, "reader" .. math.random(1 << 30),
            { isolation = "read_committed" })
        c.auto_commit = false
        assert(c:subscribe("out"))
        local seen = {}
        for _, r in ipairs(assert(c:poll({ max_per_partition = 100 }))) do
            seen[#seen + 1] = r.value
        end
        table.sort(seen)
        return seen
    end

    -- Runs fn with every write to __transaction_state failing.
    local function with_failing_state_log(fn)
        local parts = broker.topic_manager.topics[txn_m.STATE_TOPIC].partitions
        for _, p in ipairs(parts) do
            p.write_message = function() return -1, "no space left on device" end
        end
        local res = table.pack(fn())
        for _, p in ipairs(parts) do p.write_message = nil end
        return table.unpack(res, 1, res.n)
    end

    describe("when the transaction log refuses a write", function()
        it("a failed BEGIN can be retried", function()
            local ok = with_failing_state_log(function() return txns:begin("tx", pid, epoch) end)
            assert.is_nil(ok)
            assert(txns:begin("tx", pid, epoch))
        end)

        it("does not treat an unlogged participant as enrolled", function()
            assert(txns:begin("tx", pid, epoch))
            local function enrol() return txns:add_partition("tx", pid, epoch, "out", 1) end
            assert.is_nil((with_failing_state_log(enrol)))
            assert.is_nil((with_failing_state_log(enrol)))
            assert(enrol())
        end)

        it("drops offsets it reported as not added", function()
            assert(txns:begin("tx", pid, epoch))
            assert.is_nil((with_failing_state_log(function()
                return txns:add_offsets("tx", pid, epoch, "g",
                    { { topic = "out", partition = 1, offset = 77 } })
            end)))
            assert(txns:end_txn("tx", pid, epoch, true))
            assert.is_nil(broker:fetch_offset("g", "out", 1))
        end)

        it("writes no marker until the decision is durable, and lets it be retried", function()
            assert(txns:begin("tx", pid, epoch))
            produce(1, "v")
            local part = broker.topic_manager.topics.out.partitions[1]
            local leo = part.offset
            local function commit() return txns:end_txn("tx", pid, epoch, true) end
            assert.is_nil((with_failing_state_log(commit)))
            assert.is_nil((with_failing_state_log(commit)))
            assert.are.equal(leo, part.offset)

            assert(commit())
            assert.are.same({ "v" }, committed_values())
        end)

        it("keeps a transaction retryable when only the final record fails", function()
            assert(txns:begin("tx", pid, epoch))
            produce(1, "v")
            local real = txns._persist
            local calls = 0
            txns._persist = function(self, id)
                calls = calls + 1
                if calls == 2 then return nil, "no space left on device" end
                return real(self, id)
            end
            assert.is_nil((txns:end_txn("tx", pid, epoch, true)))
            txns._persist = nil
            assert(txns:end_txn("tx", pid, epoch, true))
            assert.are.equal(S.COMPLETE_COMMIT, txns:current("tx").state)
        end)
    end)

    it("two concurrent aborts never swallow the next transaction", function()
        assert(txns:begin("tx", pid, epoch))
        produce(1, "aborted")
        produce(2, "aborted")

        -- Group commit suspends the caller; do the same under test control.
        local parts = broker.topic_manager.topics.out.partitions
        for _, p in ipairs(parts) do
            p.request_sync = function(self) coroutine.yield(); return self:sync() end
        end
        local function abort() return txns:end_txn("tx", pid, epoch, false) end
        local first, second = coroutine.create(abort), coroutine.create(abort)
        local function step(co)
            if coroutine.status(co) ~= "dead" then assert(coroutine.resume(co)) end
        end
        step(first); step(second)
        while coroutine.status(first) ~= "dead" do step(first) end
        for _, p in ipairs(parts) do p.request_sync = nil end

        assert(txns:begin("tx", pid, epoch))
        produce(1, "kept-1")
        produce(2, "kept-2")
        assert(txns:end_txn("tx", pid, epoch, true))
        while coroutine.status(second) ~= "dead" do step(second) end

        assert.are.same({ "kept-1", "kept-2" }, committed_values())
    end)

    it("a new session aborts what its fenced predecessor left open", function()
        assert(txns:begin("tx", pid, epoch))
        produce(1, "orphan")
        local _, epoch2 = assert(broker.producer_state:get_or_create_producer("tx"))

        assert(txns:begin("tx", pid, epoch2))
        produce(1, "mine", epoch2)
        assert(txns:end_txn("tx", pid, epoch2, true))
        assert.are.same({ "mine" }, committed_values())
    end)

    describe("a topic deleted and recreated", function()
        local function recreate()
            assert(broker:delete_topic("out"))
            assert(broker:create_topic("out", 2))
        end

        it("does not inherit aborted ranges", function()
            assert(txns:begin("tx", pid, epoch))
            produce(1, "aborted")
            assert(txns:end_txn("tx", pid, epoch, false))
            recreate()

            assert(txns:begin("tx", pid, epoch))
            produce(1, "committed")
            assert(txns:end_txn("tx", pid, epoch, true))
            assert.are.same({ "committed" }, committed_values())
        end)

        it("does not expose or keep what an open transaction wrote", function()
            broker.topic_manager.topics.out.partitions[1]:write_message(
                message.Message.new("k", string.rep("x", 500), 1))
            assert(txns:begin("tx", pid, epoch))
            produce(1, "gone")
            assert(txns:add_offsets("tx", pid, epoch, "g",
                { { topic = "out", partition = 1, offset = 500 } }))
            recreate()

            produce(1, "uncommitted")
            assert.are.same({}, committed_values())
            assert(txns:end_txn("tx", pid, epoch, false))
            assert.are.same({}, committed_values())
        end)

        it("does not get an offset from a transaction opened before", function()
            assert(txns:begin("tx", pid, epoch))
            assert(txns:add_offsets("tx", pid, epoch, "g",
                { { topic = "out", partition = 1, offset = 500 } }))
            recreate()
            assert(txns:end_txn("tx", pid, epoch, true))
            assert.is_nil(broker:fetch_offset("g", "out", 1))
        end)
    end)

    it("forgets finished transactions of expired producers, across a restart", function()
        assert(txns:begin("tx", pid, epoch))
        assert(txns:end_txn("tx", pid, epoch, true))
        assert.are.equal(1, (broker:expire_idle_producers(1000, { now_ms = 2 ^ 52 // 1 })))
        assert.is_nil(txns:current("tx"))

        broker:close()
        broker = assert(brk_m.Broker.new(BASE_DIR))
        assert.is_nil(broker.transactions:current("tx"))
    end)
end)
