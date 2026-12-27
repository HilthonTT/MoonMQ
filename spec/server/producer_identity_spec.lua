local proto      = require("src.wire.protocol")
local uuid       = require("src.core.uuid")
local brk_m      = require("src.broker")
local producer_m = require("src.broker.producer")
local txn_m      = require("src.broker.txn_coordinator")
local handlers   = require("src.server.handlers")
local Server     = require("src.server.server")
local harness    = require("spec.server.harness")

local DIR = "/tmp/moonmq_producer_identity_test"

describe("switching producer identity on a connection", function()
    local broker, server, conn, id

    local function call(name, frame) return harness.call(handlers[name], server, conn, frame) end
    local function init(name)
        assert.are.equal(proto.OP_PRODUCER_ID,
            (call("init_producer_id", proto.encode_init_producer_id(id, name))))
    end
    local function produce(seq)
        return call("produce_idempotent", proto.encode_produce_idempotent(
            id, conn.pid, seq, "orders", "k", "v", conn.epoch))
    end

    before_each(function()
        harness.rmdir(DIR)
        broker = assert(brk_m.Broker.new(DIR))
        assert(broker:create_topic("orders", 1))
        id = uuid.bytes()
        conn = harness.fake_conn()
        server = setmetatable({
            broker = broker, producer = producer_m.Producer.new(broker, 0),
            transaction_timeout_s = 1, connections_by_id = { c = conn },
        }, Server)
    end)
    after_each(function() harness.rmdir(DIR) end)

    local function open_txn(name)
        init(name)
        assert.are.equal(proto.OP_OK, (call("begin_txn", proto.encode_begin_txn(id))))
        assert.are.equal(proto.OP_PRODUCE_ACK, (produce(0)))
        assert.is_number(broker.transactions:lso("orders", 1))
    end

    it("aborts the old identity's transaction instead of leaving it to the timeout", function()
        open_txn("a")
        init("b")
        assert.are.equal(txn_m.STATES.COMPLETE_ABORT, broker.transactions:current("a").state)
        assert.is_nil(broker.transactions:lso("orders", 1))
    end)

    it("does not treat the new identity's produces as transactional", function()
        open_txn("a")
        init("b")
        assert.are.equal(proto.OP_PRODUCE_ACK, (produce(0)))
        init("")
        assert.are.equal(proto.OP_PRODUCE_ACK, (produce(0)))
    end)

    it("aborts a transaction the same name left open in a previous session", function()
        open_txn("a")
        local old = conn
        conn = harness.fake_conn()
        server.connections_by_id.d = conn
        init("a")
        assert.are.equal(txn_m.STATES.COMPLETE_ABORT, broker.transactions:current("a").state)
        assert.are.equal(proto.OP_OK, (call("begin_txn", proto.encode_begin_txn(id))))
        assert.is_not.equal(old.epoch, conn.epoch)
    end)

    it("refuses transactional produces after the transaction timed out", function()
        open_txn("a")
        local t = broker.transactions:current("a")
        assert.are.same({ "a" }, server:expire_transactions(t.started_at + 5000))

        -- Accepting this would publish it outside the aborted transaction.
        local op, _, err = produce(1)
        assert.are.equal(proto.OP_ERROR, op)
        assert.are.equal(proto.ERR_TRANSACTION_TIMED_OUT, err.code)

        op, _, err = call("end_txn", proto.encode_end_txn(id, true))
        assert.are.equal(proto.OP_ERROR, op)
        assert.are.equal(proto.ERR_INVALID_TXN_STATE, err.code)
        assert.are.equal(proto.OP_OK, (call("begin_txn", proto.encode_begin_txn(id))))
        assert.are.equal(proto.OP_PRODUCE_ACK, (produce(1)))
    end)
end)
