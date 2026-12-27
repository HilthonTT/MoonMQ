local TopicManager = require("src.storage.topic_manager")
local brk_m        = require("src.broker")
local io_sync      = require("src.io.io_sync")
local fs_m         = require("src.io.fs")

local BASE_DIR = "/tmp/moonmq_topic_creation_test"

local function rmdir(path) os.execute(string.format("rm -rf '%s'", path)) end

describe("topic creation on disk", function()
    before_each(function() rmdir(BASE_DIR); fs_m.mkdir(BASE_DIR) end)
    after_each(function()  rmdir(BASE_DIR) end)

    it("a failed create does not poison a later create of the same name", function()
        local tm = TopicManager.new(BASE_DIR)
        local topic, err = tm:create_topic("orders", 1, { max_segment_size = 2 ^ 33 // 1 })
        assert.is_nil(topic)
        assert.is_string(err)
        assert.is_false(fs_m.exists(tm:topic_dir("orders")))

        assert(tm:create_topic("orders", 1))
        tm:close()

        local broker = assert(brk_m.Broker.new(BASE_DIR))
        assert.are.same({ "orders" }, broker:list_topics())
        broker:close()
    end)

    it("removes the partitions opened before the one that failed", function()
        local tm = TopicManager.new(BASE_DIR)
        local real = fs_m.mkdir
        fs_m.mkdir = function(path)
            if path:match("partition%-3$") then return false, "no space left on device" end
            return real(path)
        end
        local topic = tm:create_topic("orders", 4)
        fs_m.mkdir = real
        assert.is_nil(topic)

        local broker = assert(brk_m.Broker.new(BASE_DIR))
        assert.are.same({}, broker:list_topics())
        broker:close()
    end)

    it("leaves a directory it did not create in place when creation fails", function()
        local tm = TopicManager.new(BASE_DIR)
        fs_m.mkdir(tm:topic_dir("orders"))
        assert(fs_m.atomic_write(fs_m.join_path(tm:topic_dir("orders"), "notes"), "mine"))
        assert.is_nil(tm:create_topic("orders", 1, { max_segment_size = 2 ^ 33 // 1 }))
        assert.is_true(fs_m.exists(fs_m.join_path(tm:topic_dir("orders"), "notes")))
    end)

    it("fsyncs the directories that hold the new partition entries", function()
        local tm = TopicManager.new(BASE_DIR)
        local topic_dir = tm:topic_dir("orders")
        local synced = {}
        local real = io_sync.sync_dir
        io_sync.sync_dir = function(path) synced[path] = true; return real(path) end
        local created = tm:create_topic("orders", 1)
        local base_after_create, topic_after_create = synced[BASE_DIR], synced[topic_dir]
        synced = {}
        local grown = tm:add_partitions("orders", 2)
        io_sync.sync_dir = real

        assert.is_truthy(created)
        assert.is_truthy(grown)
        assert.is_true(base_after_create)
        assert.is_true(topic_after_create)
        assert.is_true(synced[topic_dir])
        tm:close()
    end)
end)
