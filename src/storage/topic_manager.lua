local fs_m        = require("src.io.fs")
local io_sync     = require("src.io.io_sync")
local Topic     = require("src.storage.topic")
local SegmentedPartition = require("src.storage.segmentation").SegmentedPartition
local CommitLogPartition = require("src.storage.commitlog_partition")
local topic_config = require("src.storage.topic_config")
local utl_m      = require("src.core.util")

local BACKENDS = {
    segmented = function(topic, id, dir, opts)
        return SegmentedPartition.new(topic, id, dir, opts)
    end,
    commitlog = function(topic, id, dir, opts)
        return CommitLogPartition.new(topic, id, dir, opts)
    end,
}

local DEFAULT_BACKEND = "segmented"

local TopicManager = {}
TopicManager.__index = TopicManager

function TopicManager.new(baseDir, opts)
    assert(type(baseDir) == "string", "baseDir must be a string")
    if opts ~= nil then
        assert(type(opts) == "table", "opts must be a table or nil")
    end
    opts = opts or {}

    local default_backend = opts.default_backend or DEFAULT_BACKEND
    assert(BACKENDS[default_backend],
        string.format("unknown default_backend %q", tostring(default_backend)))

    return setmetatable({
        baseDir         = baseDir,
        topics          = {},
        default_backend = default_backend,
    }, TopicManager)
end

function TopicManager:case_conflict(name)
    local folded = name:lower()
    for existing in pairs(self.topics) do
        if existing ~= name and existing:lower() == folded then
            return existing
        end
    end
    return nil
end

function TopicManager:create_topic(name, numPartitions, opts, recovering)
    assert(type(name) == "string", "name must be a string")
    assert(type(numPartitions) == "number", "numPartitions must be a number")
    if opts ~= nil then
        assert(type(opts) == "table", "opts must be a table or nil")
    end

    local valid, vErr = utl_m.validate_topic_name(name)
    if not valid then return nil, vErr end

    if self.topics[name] then
        return nil, string.format("topic '%s' already exists", name)
    end

    local clash = not recovering and self:case_conflict(name)
    if clash then
        return nil, string.format(
            "topic '%s' conflicts with existing topic '%s' (names differ only in case)",
            name, clash)
    end

    local backend_name = (opts and opts.backend) or self.default_backend
    local factory = BACKENDS[backend_name]
    if not factory then
        return nil, string.format("unknown storage backend %q", tostring(backend_name))
    end

    local topicDir = fs_m.join_path(self.baseDir, name)
    local existed  = fs_m.exists(topicDir)
    local ok, err  = fs_m.mkdir(topicDir)
    if not ok then return nil, err end

    -- The next start loads whatever directories it finds, so a failed create
    -- must not leave a config or a few partitions behind to come back as a
    -- topic nobody was told exists. A directory that was already there is not
    -- ours to delete.
    local opened = {}
    local function abandon(msg)
        for _, p in ipairs(opened) do p:close() end
        if not existed then fs_m.remove_all(topicDir) end
        return nil, msg
    end

    local persist = {}
    if opts then
        for k, v in pairs(opts) do persist[k] = v end
    end
    if backend_name ~= DEFAULT_BACKEND then
        persist.backend = backend_name
    end
    if next(persist) ~= nil then
        local sok, serr = topic_config.save(topicDir, persist)
        if not sok then
            return abandon(string.format(
                "failed to persist topic config: %s", serr))
        end
    end

    local topic = Topic.new(name)

    for i = 1, numPartitions do
        local partition, pErr = factory(topic, i, topicDir, opts)
        if not partition then
            return abandon(string.format("failed to create partition %d: %s", i, pErr))
        end
        opened[#opened + 1] = partition
        topic.partitions[i] = partition
    end

    -- A partition fsyncs its own directory, but the names partition-N and
    -- <topic> live in the parents. Without these two a power cut can drop the
    -- whole partition along with records acked as durable.
    if not recovering then
        for _, dir in ipairs({ topicDir, self.baseDir }) do
            local dok, derr = io_sync.sync_dir(dir)
            if not dok then
                return abandon(string.format("failed to create partition: %s", derr))
            end
        end
    end

    self.topics[name] = topic
    return topic, nil
end

-- Grows an existing topic to `total` partitions. New partitions are appended
-- to topic.partitions in place, so every holder of the Topic sees them.
-- Partitions never shrink: keyed records already live where the old count
-- hashed them.
function TopicManager:add_partitions(name, total)
    assert(type(name) == "string", "name must be a string")
    assert(type(total) == "number", "total must be a number")

    local topic = self.topics[name]
    if not topic then
        return nil, string.format("topic '%s' does not exist", name)
    end

    local current = #topic.partitions
    if total <= current then
        return nil, string.format(
            "topic '%s' already has %d partition(s); the new count must be larger, got %d",
            name, current, total)
    end

    local topicDir = self:topic_dir(name)
    local opts, cerr = topic_config.load(topicDir)
    if not opts then return nil, cerr end

    -- The live partitions, not the config file, say which backend this topic
    -- runs: a segmented topic's config does not record its backend.
    local backend_name = getmetatable(topic.partitions[1]) == CommitLogPartition
        and "commitlog" or "segmented"
    local factory = BACKENDS[backend_name]

    local opened = {}
    local function abandon(msg)
        for _, p in ipairs(opened) do p:close() end
        for i = total, current + 1, -1 do
            fs_m.remove_all(fs_m.join_path(topicDir, string.format("partition-%d", i)))
        end
        return nil, msg
    end
    for i = current + 1, total do
        local partition, pErr = factory(topic, i, topicDir, opts)
        if not partition then
            return abandon(string.format("failed to create partition %d: %s", i, pErr))
        end
        opened[#opened + 1] = partition
    end
    -- Make the new directory names durable, as in create_topic.
    local dok, derr = io_sync.sync_dir(topicDir)
    if not dok then
        return abandon(string.format("failed to create partition: %s", derr))
    end

    for j, p in ipairs(opened) do
        topic.partitions[current + j] = p
    end
    return opened, nil
end

function TopicManager:topic_dir(name)
    return fs_m.join_path(self.baseDir, name)
end

function TopicManager:config(name)
    assert(type(name) == "string", "name must be a string")
    return topic_config.load(self:topic_dir(name))
end

function TopicManager:set_config(name, opts)
    assert(type(name) == "string", "name must be a string")
    assert(type(opts) == "table", "opts must be a table")
    return topic_config.save(self:topic_dir(name), opts)
end

function TopicManager:delete_topic(name)
    assert(type(name) == "string", "name must be a string")

    local topic = self.topics[name]
    if not topic then
        return nil, string.format("topic '%s' does not exist", name)
    end

    for _, p in ipairs(topic.partitions) do
        if p.detach_committer then p:detach_committer() end
    end
    for _, p in ipairs(topic.partitions) do
        p:close()
    end

    local ok, err = fs_m.remove_all(self:topic_dir(name))
    if not ok then
        return nil, string.format("failed to remove topic '%s': %s", name, tostring(err))
    end

    self.topics[name] = nil
    return true, nil
end

function TopicManager:close()
    if self.closed then return true, nil end
    self.closed = true
    local first_err
    for name, topic in pairs(self.topics) do
        for _, p in ipairs(topic.partitions) do
            local ok, err = pcall(p.close, p)
            if not ok and not first_err then
                first_err = string.format("closing %s/%s: %s",
                    name, tostring(p.id), tostring(err))
            end
        end
    end
    if first_err then return nil, first_err end
    return true, nil
end

return TopicManager
