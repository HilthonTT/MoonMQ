local compression = require("src.record.compression")
local message     = require("src.record.message")
local commitlog   = require("src.commitlog")
local fs_m        = require("src.io.fs")

local has_zlib, zlib = pcall(require, "zlib")
local GZIP = message.CODEC_GZIP

local BASE_DIR = "/tmp/moonmq_decompression_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

describe("gzip decompression", function()
    if not has_zlib then
        pending("lua-zlib not installed")
        return
    end

    it("refuses a stream that inflates past the uncompressed limit", function()
        local deflate = zlib.deflate(zlib.BEST_COMPRESSION, 31)
        local mb, parts = string.rep("\0", 1024 * 1024), {}
        for i = 1, 257 do parts[i] = (deflate(mb)) end
        parts[#parts + 1] = (deflate("", "finish"))
        local bomb = table.concat(parts)
        assert.is_true(#bomb < 1024 * 1024)

        local out, err = compression.decompress(GZIP, bomb)
        -- Not assert.is_nil: a failure would print a quarter of a gigabyte.
        assert.is_true(out == nil, "the bomb was inflated")
        assert.is_truthy(err:find("exceeds", 1, true))
    end)

    it("reports a truncated stream instead of returning half the payload", function()
        local data = assert(compression.compress(GZIP, string.rep("payload ", 1000)))
        local out, err = compression.decompress(GZIP, data:sub(1, #data - 12))
        assert.is_nil(out)
        assert.is_string(err)
    end)

    it("still round-trips empty, small and multi-chunk payloads", function()
        local noise = {}
        for i = 1, 40000 do noise[i] = string.char(math.random(0, 255)) end
        for _, v in ipairs({ "", "x", table.concat(noise) }) do
            assert.are.equal(v, compression.decompress(GZIP, assert(compression.compress(GZIP, v))))
        end
    end)

    it("compaction honours a tombstone whose empty value was compressed", function()
        rmdir(BASE_DIR)
        local l = assert(commitlog.CommitLog.new(
            commitlog.Options.new(fs_m.join_path(BASE_DIR, "log"), 1, 0, "compact")))
        assert(l:append_message(message.Message.new("gone", "v", 1)))
        assert(l:append_message(message.Message.new("gone",
            assert(compression.compress(GZIP, "")), 2, GZIP)))
        assert(l:append_message(message.Message.new("kept", "v", 3)))
        assert(l:append_message(message.Message.new("tail", "v", 4)))

        local keys = {}
        l:each_message(function(_, m) keys[#keys + 1] = m.key end)
        l:close()
        rmdir(BASE_DIR)
        assert.are.same({ "kept", "tail" }, keys)
    end)
end)
