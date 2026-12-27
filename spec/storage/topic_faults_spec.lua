local brk_m      = require("src.broker")
local AbortIndex = require("src.broker.abort_index")
local message    = require("src.record.message")
local fs_m       = require("src.io.fs")

local BASE_DIR = "/tmp/moonmq_topic_faults_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

local function msg(v) return message.Message.new("k", v, 1) end

describe("unreadable sidecar files", function()
    before_each(function() rmdir(BASE_DIR); fs_m.mkdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    -- A directory opens but cannot be read, which works even when run as root.
    local function make_unreadable(path)
        os.remove(path)
        assert(fs_m.mkdir(path))
    end

    it("stop the broker instead of opening a commitlog topic as segmented", function()
        local broker = assert(brk_m.Broker.new(BASE_DIR))
        assert(broker:create_topic("events", 1, { backend = "commitlog" }))
        broker:close()
        make_unreadable(fs_m.join_path(BASE_DIR, "events", "topic.config"))

        local reopened, err = brk_m.Broker.new(BASE_DIR)
        assert.is_nil(reopened)
        assert.is_truthy(err:find("topic.config", 1, true))
    end)

    it("are not mistaken for an empty abort index", function()
        make_unreadable(fs_m.join_path(BASE_DIR, AbortIndex.FILE_NAME))
        local index, err = AbortIndex.new(BASE_DIR)
        assert.is_nil(index)
        assert.is_truthy(err:find(AbortIndex.FILE_NAME, 1, true))
    end)
end)

describe("a topic whose files could not be removed", function()
    before_each(function() rmdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    for _, backend in ipairs({ "segmented", "commitlog" }) do
        it("answers with errors and can be deleted again (" .. backend .. ")", function()
            local broker = assert(brk_m.Broker.new(BASE_DIR))
            assert(broker:create_topic("orders", 1, { backend = backend }))
            local part = broker.topic_manager.topics.orders.partitions[1]
            assert(part:write_message(msg("v")))

            local real = fs_m.remove_all
            fs_m.remove_all = function() return false, "device busy" end
            local ok = broker:delete_topic("orders")
            fs_m.remove_all = real
            assert.is_nil(ok)

            local _, werr = part:write_message(msg("late"))
            assert.is_string(werr)
            local m, _, rerr = part:read_message(0)
            assert.is_nil(m)
            assert.is_string(rerr)

            assert.is_true((broker:delete_topic("orders")))
            assert.are.same({}, broker:list_topics())
            broker:close()
        end)
    end
end)
