local seg_m   = require("src.storage.segmentation")
local Topic   = require("src.storage.topic")
local message = require("src.record.message")
local fs_m    = require("src.io.fs")

local BASE_DIR = "/tmp/moonmq_timestamp_lookup_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local function open_partition(opts)
    return assert(seg_m.SegmentedPartition.new(Topic.new("t"), 1, BASE_DIR, opts))
end

local function append(p, ts) return assert(p:write_message(message.Message.new("k", "v", ts))) end

describe("offset_for_timestamp with several records in one millisecond", function()
    before_each(function() rmdir(BASE_DIR); fs_m.mkdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    it("returns the first of them, not the last indexed one", function()
        local p = open_partition({ index_interval_bytes = 1 })
        append(p, 10)
        local first = append(p, 20)
        append(p, 20)
        append(p, 20)
        append(p, 30)
        assert.are.equal(first, p:offset_for_timestamp(20))
        p:close()
    end)

    it("finds the first one across a segment roll", function()
        local p = open_partition({ max_segment_size = 1 })
        append(p, 10)
        local first = append(p, 20)
        append(p, 20)
        append(p, 30)
        assert.are.equal(first, p:offset_for_timestamp(20))
        p:close()
    end)
end)
