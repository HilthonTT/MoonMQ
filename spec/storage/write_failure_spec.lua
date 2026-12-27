-- A full disk, reproduced for real: RLIMIT_FSIZE makes the kernel refuse bytes
-- past a file size, so the stdio flush fails exactly the way ENOSPC does.
local resource  = require("posix.sys.resource")
local signal    = require("posix.signal")
local commitlog = require("src.commitlog")
local index_m   = require("src.commitlog.index")
local seg_m     = require("src.storage.segmentation")
local Topic     = require("src.storage.topic")
local message   = require("src.record.message")
local fs_m      = require("src.io.fs")

local BASE_DIR = "/tmp/moonmq_write_failure_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local SIGXFSZ = 25

local function with_file_size_limit(bytes, fn)
    local old = resource.getrlimit(resource.RLIMIT_FSIZE)
    local handler = signal.signal(SIGXFSZ, signal.SIG_IGN)
    resource.setrlimit(resource.RLIMIT_FSIZE,
        { rlim_cur = bytes, rlim_max = old.rlim_max })
    local res = table.pack(pcall(fn))
    resource.setrlimit(resource.RLIMIT_FSIZE, old)
    signal.signal(SIGXFSZ, handler or signal.SIG_DFL)
    assert(res[1], res[2])
    return table.unpack(res, 2, res.n)
end

local function msg(k, v) return message.Message.new(k, v, 1) end

describe("writes the disk refuses", function()
    before_each(function() rmdir(BASE_DIR); fs_m.mkdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    describe("commitlog", function()
        local function open_log()
            return assert(commitlog.CommitLog.new(
                commitlog.Options.new(fs_m.join_path(BASE_DIR, "log"))))
        end

        it("fails the append instead of losing later acked records on restart", function()
            local l = open_log()
            assert.are.equal(0, l:append_message(msg("a", "first")))
            assert.is_true(l:sync())

            local offset, err = with_file_size_limit(l.active_segment.position + 5, function()
                return l:append_message(msg("b", "refused"))
            end)
            assert.is_nil(offset)
            assert.is_string(err)

            assert.are.equal(1, l:append_message(msg("c", "after")))
            assert.is_true(l:sync())
            l:close()

            l = open_log()
            assert.are.equal(2, l:newest_offset())
            local m, _, rerr = l:read_at(1)
            assert.is_nil(rerr)
            assert.are.equal("after", m.value)
            l:close()
        end)

        it("does not count an index entry that never reached the file", function()
            local idx = assert(index_m.Index.new(fs_m.join_path(BASE_DIR, "x.index"), 0))
            local err = with_file_size_limit(4, function() return idx:write_entry(0, 0) end)
            assert.is_string(err)
            assert.are.equal(0, idx:count())
            assert.is_nil(idx:write_entry(0, 7))
            assert.are.equal(7, (idx:lookup(0)))
            idx:close()
        end)
    end)

    describe("segmented", function()
        local function open_partition()
            return assert(seg_m.SegmentedPartition.new(Topic.new("t"), 1, BASE_DIR, {
                retention = 1,
            }))
        end

        it("keeps one segment per base offset when the first write is torn", function()
            local p = open_partition()
            local _, err = with_file_size_limit(10, function()
                return p:write_message(msg("k", "refused"))
            end)
            assert.is_string(err)

            assert.are.equal(0, p:write_message(msg("k", "kept")))
            assert.are.equal(1, #p.segments)

            -- Retention must not unlink the live file through a stale twin.
            for _, s in ipairs(p.segments) do s.start_time = 0 end
            p:clean_old_segments()
            p:close()

            p = open_partition()
            local m, _, rerr = p:read_message(0)
            assert.is_nil(rerr)
            assert.are.equal("kept", m.value)
            p:close()
        end)

        it("reports a refused raw write and does not advance past it", function()
            local p = open_partition()
            local ok, err = with_file_size_limit(10, function()
                return p:write(assert(message.serialize_message(msg("k", "refused"))))
            end)
            assert.is_false(ok)
            assert.is_string(err)
            assert.are.equal(0, p.offset)
            p:close()
        end)
    end)
end)
