local proto    = require("src.wire.protocol")
local uuid     = require("src.core.uuid")
local handlers = require("src.server.handlers")
local brk_m    = require("src.broker")
local harness  = require("spec.server.harness")

local DIR = "/tmp/moonmq_fetch_limits_test"

describe("fetch and commit limits", function()
    before_each(function() harness.rmdir(DIR) end)
    after_each(function() harness.rmdir(DIR) end)

    for _, batched in ipairs({ true, false }) do
        it("delivers a backlog larger than the send buffer in pieces, batched="
            .. tostring(batched), function()
            harness.with_broker({ data_dir = DIR, max_pending_bytes = 300 * 1024 },
                function(_, connect)
                    local c = assert(connect())
                    assert(c:create_topic("orders", 1))
                    for i = 1, 10 do
                        assert(c:produce("orders", "k" .. i, ("x"):rep(60 * 1024)))
                    end
                    local seen = {}
                    for _ = 1, 10 do
                        local records = assert(c:fetch("orders", "g", 100, batched))
                        for _, r in ipairs(records) do seen[#seen + 1] = r.key end
                    end
                    assert.are.equal(10, #seen)
                    assert.are.equal("k1", seen[1])
                    assert.are.equal("k10", seen[10])
                end)
        end)
    end

    it("refuses an offset with the top bit set", function()
        local broker = assert(brk_m.Broker.new(DIR))
        assert(broker:create_topic("orders", 1))
        local server = { broker = broker, coordinator = { apply_assignment = function() end } }
        local conn, id = harness.fake_conn(), uuid.bytes()
        harness.call(handlers.fetch, server, conn, proto.encode_fetch(id, "orders", "g", 1))
        local _, _, err = harness.call(handlers.commit, server, conn,
            proto.encode_commit(id, "orders", 1, -5))
        assert.are.equal(proto.ERR_BAD_FRAME, err.code)
        _, _, err = harness.call(handlers.nack, server, conn,
            proto.encode_nack(id, "orders", 1, -5, "x"))
        assert.are.equal(proto.ERR_BAD_FRAME, err.code)
        assert.is_nil(broker:fetch_offset("g", "orders", 1))
    end)

    it("checks the positions of a transactional offset commit", function()
        local broker = assert(brk_m.Broker.new(DIR))
        assert(broker:create_topic("orders", 1))
        local server, conn, id = { broker = broker }, harness.fake_conn(), uuid.bytes()
        harness.call(handlers.init_producer_id, server, conn, proto.encode_init_producer_id(id, "p"))
        harness.call(handlers.begin_txn, server, conn, proto.encode_begin_txn(id))
        for _, o in ipairs({
            { topic = "orders", partition = 1, offset = -1 },
            { topic = "orders", partition = 9, offset = 0 },
            { topic = "ghost", partition = 1, offset = 0 },
        }) do
            local op = harness.call(handlers.txn_offset_commit, server, conn,
                proto.encode_txn_offset_commit(id, "g", { o }))
            assert.are.equal(proto.OP_ERROR, op)
        end
        assert.are.equal(proto.OP_OK, (harness.call(handlers.txn_offset_commit, server, conn,
            proto.encode_txn_offset_commit(id, "g",
                { { topic = "orders", partition = 1, offset = 0 } }))))
    end)
end)
