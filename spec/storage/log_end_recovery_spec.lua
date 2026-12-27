local commitlog = require("src.commitlog")
local seg_m     = require("src.storage.segmentation")
local Topic     = require("src.storage.topic")
local message   = require("src.record.message")
local fs_m      = require("src.io.fs")

local BASE_DIR = "/tmp/moonmq_log_end_recovery_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local function msg(k, v) return message.Message.new(k, v, 1) end

local function open_partition(opts)
    return assert(seg_m.SegmentedPartition.new(Topic.new("t"), 1, BASE_DIR, opts or {}))
end

-- What a kill -9 leaves: files closed by the kernel, no checkpoint, no marker.
local function crash(p)
    for _, s in ipairs(p.segments) do s:close() end
    p.segments, p.active_segment = {}, nil
end

local function flip_byte(path, at)
    local f = assert(io.open(path, "r+b"))
    f:seek("set", at)
    local b = f:read(1)
    f:seek("set", at)
    f:write(string.char(b:byte() ~ 0xFF))
    f:close()
end

-- Dies after `n` successful unlinks of log files, like a crash mid-truncation.
local function die_after_log_removals(n, fn)
    local real, done = os.remove, 0
    os.remove = function(path) -- luacheck: ignore 122
        if path:match("%.log$") then
            if done == n then error("simulated crash") end
            done = done + 1
        end
        return real(path)
    end
    local ok, err = pcall(fn)
    os.remove = real -- luacheck: ignore 122
    assert.is_false(ok)
    assert.is_truthy(tostring(err):find("simulated crash", 1, true))
end

describe("log end after recovery", function()
    before_each(function() rmdir(BASE_DIR); fs_m.mkdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    it("does not truncate acked records at a checkpoint left past the log end", function()
        local p = open_partition()
        local offsets = {}
        for i = 1, 10 do offsets[i] = assert(p:write_message(msg("k", "old" .. i))) end
        local path = p.active_segment:file_path(p.dir)
        p:close()                                   -- checkpoint = old log end

        flip_byte(path, offsets[4] + 30)
        p = open_partition()
        assert.are.equal(offsets[4], p.offset)      -- cut back to the bad record

        -- Different sizes, so the stale checkpoint lands inside a record.
        local acked = {}
        for i = 1, 20 do
            local v = "new" .. i .. string.rep("x", i)
            acked[assert(p:write_message(msg("k", v)))] = v
        end
        assert.is_true(p:sync())
        crash(p)

        p = open_partition()
        for off, v in pairs(acked) do
            local m, _, err = p:read_message(off)
            assert.is_nil(err)
            assert.are.equal(v, m.value)
        end
        p:close()
    end)

    it("leaves no hole when a segmented truncation dies half-way", function()
        local p = open_partition({ max_segment_size = 1 })
        local offsets = {}
        for i = 1, 6 do offsets[i] = assert(p:write_message(msg("k", "v" .. i))) end
        die_after_log_removals(1, function() p:truncate_to(offsets[3]) end)
        crash(p)

        p = open_partition({ max_segment_size = 1 })
        for i = 2, #p.segments do
            local prev = p.segments[i - 1]
            assert.are.equal(prev.base_offset + prev.bytes_written, p.segments[i].base_offset)
        end
        p:close()
    end)

    it("leaves no hole when a commitlog truncation dies half-way", function()
        local function open_log()
            return assert(commitlog.CommitLog.new(
                commitlog.Options.new(fs_m.join_path(BASE_DIR, "log"), 1)))
        end
        local l = open_log()
        for i = 0, 5 do assert.are.equal(i, l:append_message(msg("k", "v" .. i))) end
        die_after_log_removals(1, function() l:truncate_tail(2) end)

        l = open_log()
        for off = l:oldest_offset(), l:newest_offset() - 1 do
            local _, _, err, at = l:read_at(off)
            assert.is_nil(err)
            assert.are.equal(off, at)
        end
        l:close()
    end)
end)
