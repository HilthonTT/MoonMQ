local brk_m      = require("src.broker")
local consumer_m = require("src.broker.consumer")
local message    = require("src.record.message")
local metrics    = require("src.metrics")

local BASE_DIR = "/tmp/moonmq_consumer_poll_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local function append(broker, topic, partition, value)
    return assert(broker.topic_manager.topics[topic].partitions[partition]
        :write_message(message.Message.new("k", value, 1)))
end

local function corrupt(broker, topic, partition, offset)
    local seg = broker.topic_manager.topics[topic].partitions[partition].active_segment
    local f = assert(io.open(string.format("%s/%s/partition-%d/%020d.log",
        BASE_DIR, topic, partition, seg.base_offset), "r+b"))
    f:seek("set", offset - seg.base_offset + 30)
    f:write("\255\255\255")
    f:close()
end

local function values(records)
    local out = {}
    for i, r in ipairs(records) do out[i] = r.value end
    return out
end

describe("Consumer:poll", function()
    local broker
    before_each(function() rmdir(BASE_DIR); broker = assert(brk_m.Broker.new(BASE_DIR)) end)
    after_each(function()  broker:close(); rmdir(BASE_DIR) end)

    it("hands over what it read before hitting an unreadable record", function()
        assert(broker:create_topic("orders", 1))
        append(broker, "orders", 1, "a")
        append(broker, "orders", 1, "b")
        local bad = append(broker, "orders", 1, "corrupt me")
        corrupt(broker, "orders", 1, bad)

        local c = consumer_m.Consumer.new(broker, "g")
        assert(c:subscribe("orders"))

        local records, err = c:poll({ max_records = 10 })
        assert.is_nil(err)
        assert.are.same({ "a", "b" }, values(records))

        -- With nothing else to deliver the error surfaces.
        records, err = c:poll({ max_records = 10 })
        assert.is_nil(records)
        assert.is_string(err)
        assert.are.equal(bad, broker:fetch_offset("g", "orders", 1))
    end)

    describe("when a subscribed topic is deleted", function()
        local c
        before_each(function()
            assert(broker:create_topic("orders", 1))
            assert(broker:create_topic("events", 1))
            append(broker, "orders", 1, "old-1")
            append(broker, "orders", 1, "old-2")
            c = consumer_m.Consumer.new(broker, "g")
            assert(c:subscribe("orders"))
            assert(c:subscribe("events"))
            c.auto_commit = false
            assert.are.same({ "old-1" }, values(assert(c:poll())))
        end)

        it("keeps serving the other topics", function()
            assert(broker:delete_topic("orders"))
            append(broker, "events", 1, "e")
            assert.are.same({ "e" }, values(assert(c:poll())))
        end)

        it("reads a recreated topic from its start", function()
            assert(broker:delete_topic("orders"))
            assert(broker:create_topic("orders", 1))
            append(broker, "orders", 1, "new-1")
            assert.are.same({ "new-1" }, values(assert(c:poll())))
        end)

        it("does not resurrect a committed offset for the deleted topic", function()
            local pos = c.offsets.orders[1]
            assert(broker:delete_topic("orders"))
            c:commit_offset("orders", 1, pos)
            assert.is_nil(broker:fetch_offset("g", "orders", 1))
        end)
    end)
end)

describe("per-partition metrics", function()
    local broker
    before_each(function() rmdir(BASE_DIR); broker = assert(brk_m.Broker.new(BASE_DIR)) end)
    after_each(function()  broker:close(); rmdir(BASE_DIR) end)

    local SERIES = 'moonmq_partition_log_bytes{partition="1",topic="metered"}'

    it("disappear with their topic", function()
        assert(broker:create_topic("metered", 1))
        append(broker, "metered", 1, "a")
        broker.traffic:add_in("metered", 1, 10)
        assert.is_number(metrics.gauges[SERIES])

        assert(broker:delete_topic("metered"))
        assert.is_nil(metrics.gauges[SERIES])
        assert.is_nil(next(broker.traffic.map))
    end)

    it("report bytes held, not bytes ever written, once retention runs", function()
        assert(broker:create_topic("metered", 1, { max_segment_size = 1, retention = 1 }))
        for i = 1, 5 do append(broker, "metered", 1, "v" .. i) end
        local p = broker.topic_manager.topics.metered.partitions[1]
        for _, s in ipairs(p.segments) do s.start_time = 0 end
        p:clean_old_segments()

        local held = 0
        for _, s in ipairs(p.segments) do held = held + s.bytes_written end
        assert.are.equal(1, #p.segments)
        assert.are.equal(held, metrics.gauges[SERIES])
    end)
end)
