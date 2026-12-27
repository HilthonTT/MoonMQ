local brk_m  = require("src.broker")
local util_m = require("src.core.util")
local compression = require("src.record.compression")
local log    = require("src.log.logger").get("consumer")

local ConsumerRecord = {}
ConsumerRecord.__index = ConsumerRecord

function ConsumerRecord.new(topic, partition, offset, key, value, timestamp, headers)
    return setmetatable({
        topic     = topic,
        partition = partition,
        offset    = offset,
        key       = key,
        value     = value,
        timestamp = timestamp,
        headers   = headers or {},
    }, ConsumerRecord)
end

local Consumer = {}
Consumer.__index = Consumer

function Consumer.new(broker, group_id, opts)
    assert(getmetatable(broker) == brk_m.Broker, "broker must be a Broker instance")
    assert(type(group_id) == "string", "group_id must be a string")
    opts = opts or {}
    local isolation = opts.isolation or "read_uncommitted"
    assert(isolation == "read_uncommitted" or isolation == "read_committed",
        "isolation must be read_uncommitted or read_committed")

    return setmetatable({
        broker      = broker,
        group_id    = group_id,
        isolation   = isolation,
        assignment     = nil,
        assignment_src = nil,
        offsets     = {},
        topics      = {},
        auto_commit = true,
    }, Consumer)
end

function Consumer:subscribe(topic_name)
    assert(type(topic_name) == "string", "topic_name must be a string")

    local valid, vErr = util_m.validate_topic_name(topic_name)
    if not valid then return nil, vErr end

    local topic, err = self.broker:get_topic(topic_name)
    if not topic then return nil, err end

    self:_live_topic(topic_name)
    self:_track_partitions(topic_name, topic)

    return true, nil
end

-- The topic as it exists now, or nil. A topic can be deleted, and recreated
-- under the same name, while this consumer holds it: the old object's files are
-- closed and the positions kept for it mean nothing in the new log.
function Consumer:_live_topic(topic_name)
    local live = self.broker.topic_manager.topics[topic_name]
    if live ~= self.topics[topic_name] then
        self.topics[topic_name]  = live
        self.offsets[topic_name] = {}
    end
    return live
end

function Consumer:unsubscribe(topic_name)
    self.topics[topic_name]  = nil
    self.offsets[topic_name] = nil
end

-- Starts tracking any partition of the topic this consumer has no position
-- for yet: all of them on subscribe, and the new ones after the topic grows.
function Consumer:_track_partitions(topic_name, topic)
    local positions = self.offsets[topic_name]
    for _, partition in ipairs(topic.partitions) do
        if positions[partition.id] == nil then
            local stored_offset = self:load_offset(topic_name, partition.id)
            positions[partition.id] = stored_offset or 0
        end
    end
end

function Consumer:set_assignment(by_topic)
    if by_topic == self.assignment_src then return end
    self.assignment_src = by_topic
    if by_topic == nil then
        self.assignment = nil
        return
    end
    local set = {}
    for topic_name, ids in pairs(by_topic) do
        local owned = {}
        for _, id in ipairs(ids) do owned[id] = true end
        set[topic_name] = owned
    end
    self.assignment = set
end

function Consumer:owns(topic_name, partition_id)
    if self.assignment == nil then return true end
    local owned = self.assignment[topic_name]
    return owned ~= nil and owned[partition_id] == true
end

local function is_eof_error(read_err)
    return read_err ~= nil and read_err:find("EOF", 1, true) ~= nil
end

function Consumer:_pollable_partition_count()
    local n = 0
    for topic_name, partition_offsets in pairs(self.offsets) do
        for partition_id in pairs(partition_offsets) do
            if self:owns(topic_name, partition_id)
                and self.broker:serves_partition(topic_name, partition_id) then
                n = n + 1
            end
        end
    end
    return n
end

function Consumer:poll(opts)
    opts = opts or {}
    local records = {}

    local max_records       = opts.max_records
    local max_per_partition = opts.max_per_partition
    if not max_per_partition then
        if max_records then
            local n = self:_pollable_partition_count()
            max_per_partition = n > 0
                and math.max(1, math.ceil(max_records / n))
                or max_records
        else
            max_per_partition = 1
        end
    end

    for topic_name in pairs(self.offsets) do
        local topic = self:_live_topic(topic_name)
        -- A deleted topic has nothing to read; the others are still served.
        if not topic then goto next_topic end

        self:_track_partitions(topic_name, topic)
        local partition_offsets = self.offsets[topic_name]

        for partition_id, offset in pairs(partition_offsets) do
            local partition = topic.partitions[partition_id]
            local hi = partition and partition.offset or 0
            if self.isolation == "read_committed" and self.broker.transactions then
                local lso = self.broker.transactions:lso(topic_name, partition_id)
                if lso ~= nil and lso < hi then hi = lso end
            end
            if self.broker.high_watermark then
                local hwm = self.broker.high_watermark(topic_name, partition_id)
                if hwm ~= nil and hwm < hi then hi = hwm end
            end
            local taken = 0
            while taken < max_per_partition
                and self:owns(topic_name, partition_id)
                and self.broker:serves_partition(topic_name, partition_id)
                and partition and offset < hi do
                local msg, next_offset, read_err, at = partition:read_message(offset)
                if msg and at then
                    if at >= hi then break end
                    offset = at
                end
                local skip_aborted = msg ~= nil and not msg:is_control()
                    and self.isolation == "read_committed"
                    and msg:is_txn() and self.broker.transactions ~= nil
                    and self.broker.transactions:is_aborted(
                        topic_name, partition_id, msg.pid, msg.epoch, offset)
                if msg and (msg:is_control() or skip_aborted) then
                    if self.auto_commit then
                        local cok, cerr =
                            self:commit_offset(topic_name, partition_id, next_offset)
                        if not cok then
                            if #records > 0 then return records, nil end
                            return nil, cerr
                        end
                    end
                    self.offsets[topic_name][partition_id] = next_offset
                    offset = next_offset
                elseif msg then
                    local value = msg.value
                    local mcodec = msg:codec()
                    if mcodec ~= 0 then
                        local plain, derr = compression.decompress(mcodec, msg.value)
                        if not plain then
                            if #records > 0 then return records, nil end
                            return nil, string.format(
                                "decompress %s/partition-%d offset %d: %s",
                                topic_name, partition_id, offset, tostring(derr))
                        end
                        value = plain
                    end
                    if self.auto_commit then
                        local cok, cerr = self:commit_offset(topic_name, partition_id, next_offset)
                        if not cok then
                            if #records > 0 then
                                return records, nil
                            end
                            return nil, cerr
                        end
                    end

                    self.offsets[topic_name][partition_id] = next_offset
                    records[#records + 1] = ConsumerRecord.new(
                        topic_name,
                        partition_id,
                        offset,
                        msg.key,
                        value,
                        msg.timestamp,
                        msg.headers
                    )
                    taken  = taken + 1
                    offset = next_offset
                    if max_records and #records >= max_records then
                        return records, nil
                    end
                else
                    if is_eof_error(read_err) then
                        local oldest = partition.oldest_offset
                            and partition:oldest_offset() or 0
                        if offset < oldest then
                            self.offsets[topic_name][partition_id] = oldest
                        else
                            self.offsets[topic_name][partition_id] = partition.offset
                        end
                    else
                        -- Positions have moved past the records in hand, so
                        -- dropping them for the error would skip them for good.
                        -- Deliver them; the next poll hits this record again.
                        if #records > 0 then
                            log:warn("%s/partition-%d offset %d unreadable: %s",
                                topic_name, partition_id, offset, tostring(read_err))
                            return records, nil
                        end
                        return nil, string.format("failed to read message: %s", read_err or "unknown error")
                    end
                    break
                end
            end
        end
        ::next_topic::
    end

    return records, nil
end

function Consumer:commit_offset(topic_name, partition_id, offset)
    -- A push consumer commits after its sends drain, and the topic may be
    -- deleted meanwhile. Recording the offset then would make consumers of a
    -- recreated topic skip its first records.
    local held = self.topics[topic_name]
    if held and held ~= self.broker.topic_manager.topics[topic_name] then
        return true, nil
    end
    local ok, err = self.broker:commit_offset(
        self.group_id, topic_name, partition_id, offset)
    if not ok then
        return nil, err
    end
    log:debug("committed offset %d for group '%s' topic '%s' partition %d",
        offset, self.group_id, topic_name, partition_id)
    return true, nil
end

function Consumer:load_offset(topic_name, partition_id)
    local offset = self.broker:fetch_offset(self.group_id, topic_name, partition_id)
    if offset == nil then
        return nil, "no stored offset"
    end
    return offset, nil
end

return {
    Consumer       = Consumer,
    ConsumerRecord = ConsumerRecord,
}
