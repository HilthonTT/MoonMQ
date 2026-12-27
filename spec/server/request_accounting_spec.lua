local proto      = require("src.wire.protocol")
local uuid       = require("src.core.uuid")
local brk_m      = require("src.broker")
local producer_m = require("src.broker.producer")
local handlers   = require("src.server.handlers")
local common     = require("src.server.handlers.common")
local acl_m      = require("src.security.acl")
local quota_m    = require("src.security.quota")
local GroupCoordinator = require("src.server.group_coordinator")
local harness    = require("spec.server.harness")

local DIR = "/tmp/moonmq_request_accounting_test"

describe("quota accounting", function()
    local broker, server, conn, id

    local function quotas(spec)
        server.quotas = quota_m.new({ default = assert(quota_m.spec(spec)),
            burst_seconds = 1, now_fn = function() return 1000 end })
    end
    local function tokens(dim)
        local b = server.quotas.buckets["user\0t\0" .. dim]
        return b and b.tokens
    end
    local function call(name, frame) return harness.call(handlers[name], server, conn, frame) end

    before_each(function()
        harness.rmdir(DIR)
        broker = assert(brk_m.Broker.new(DIR))
        assert(broker:create_topic("orders", 1))
        id = uuid.bytes()
        conn = harness.fake_conn({ username = "t",
            principal = { username = "t", acl = acl_m.ALLOW_ALL } })
        server = { broker = broker, producer = producer_m.Producer.new(broker, 0),
            max_topics = 100, max_list_topics = 100,
            coordinator = GroupCoordinator.new(broker, { max_groups = 10 }) }
    end)
    after_each(function() harness.rmdir(DIR) end)

    it("counts record headers as delivered bytes", function()
        quotas({ FetchBytesPerSec = 1000 })
        common.meter_delivery(server, conn, {
            { topic = "orders", key = "kk", value = "vvv",
              headers = { { name = "abcd", value = ("x"):rep(100) } } } }, 1)
        assert.are.equal(1000 - 109, tokens(quota_m.DIM_FETCH_BYTES))
    end)

    for name, frame in pairs({
        delete_topic       = function() return proto.encode_delete_topic(id, "nope") end,
        alter_topic_config = function()
            return proto.encode_alter_topic_config(id, "orders", { retention = 60 })
        end,
        list_topics        = function() return proto.encode_list_topics(id) end,
        list_groups        = function() return proto.encode_list_groups(id) end,
        delete_group       = function() return proto.encode_delete_group(id, "g") end,
        init_producer_id   = function() return proto.encode_init_producer_id(id, "") end,
        begin_txn          = function() return proto.encode_begin_txn(id) end,
        txn_offset_commit  = function()
            return proto.encode_txn_offset_commit(id, "g", {})
        end,
    }) do
        it("charges " .. name .. " to the request quota", function()
            quotas({ RequestsPerSec = 1 })
            conn.producer_name, conn.in_txn = "p", true
            conn.pid, conn.epoch = broker.producer_state:get_or_create_producer("p")
            assert(server.quotas:check("t", nil, quota_m.DIM_REQUESTS, 1))
            local op, _, err = call(name, frame())
            assert.are.equal(proto.OP_ERROR, op)
            assert.are.equal(proto.ERR_RATE_LIMITED, err.code)
        end)
    end

    it("does not spend the record budget on a produce refused for its bytes", function()
        quotas({ ProduceRecordsPerSec = 10, ProduceBytesPerSec = 50 })
        local frame = proto.encode_produce(id, "orders", "", ("x"):rep(40))
        assert.are.equal(proto.OP_PRODUCE_ACK, (call("produce", frame)))
        assert.are.equal(9, tokens(quota_m.DIM_PRODUCE_RECORDS))
        assert.are.equal(proto.OP_ERROR, (call("produce", frame)))
        assert.are.equal(9, tokens(quota_m.DIM_PRODUCE_RECORDS))
    end)

    it("bills an idempotent batch once however often it is retried", function()
        quotas({ ProduceRecordsPerSec = 10 })
        call("init_producer_id", proto.encode_init_producer_id(id, ""))
        local frame = proto.encode_produce_batch(id, "orders",
            { { key = "a", value = "1" }, { key = "b", value = "2" } },
            { pid = conn.pid, base_seq = 0, epoch = 0 })
        for _ = 1, 3 do
            assert.are.equal(proto.OP_PRODUCE_BATCH_ACK, (call("produce_batch", frame)))
        end
        assert.are.equal(8, tokens(quota_m.DIM_PRODUCE_RECORDS))
    end)
end)
