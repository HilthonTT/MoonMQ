local Reactor  = require("src.net.reactor")
local broker_m = require("src.broker")
local message  = require("src.record.message")
local os_utils = require("src.core.os")
local Node     = require("src.raft.node")
local Store    = require("src.raft.store")
local Group    = require("src.replication.group")
local Fetcher  = require("src.replication.fetcher")
local wire     = require("src.replication.wire")

local BASE = os_utils.IS_WINDOWS and "C:\\Temp\\moonmq_isr_test" or "/tmp/moonmq_isr_test"
local TOPIC = "orders"

local function rmdir(path)
    if os_utils.IS_WINDOWS then
        os.execute(string.format('rmdir /s /q "%s" 2>nul', path:gsub("/", "\\")))
    else
        os.execute(string.format("rm -rf '%s'", path))
    end
end

-- Replica 1 of three, elected and serving, on a clock the test moves by hand.
-- Raft commits on the spot unless group.service.commit is replaced.
local function leading_group(opts)
    local clock = { t = 1000 }
    local reactor = Reactor.new()
    local broker = assert(broker_m.Broker.new(BASE .. "/leader",
        { transactions = { defer_recovery = true } }))
    local group = assert(Group.new({
        id = "1", data_dir = BASE .. "/leader", broker = broker, reactor = reactor,
        members = { { id = "2", address = "x:2" }, { id = "3", address = "x:3" } },
        preferred = true, isr_lag_s = 10,
        max_fetch_bytes = opts and opts.max_fetch_bytes,
        now = function() return clock.t end,
        store = { state = Store.empty_state(), save = function() return true end },
    }))
    group.service.commit = function(_, kind, data)
        Group.reduce(group.state, { kind = kind, data = data })
        return 1
    end
    local term, generation = group.node:begin_election()
    assert(group.node:record_vote("2", term, generation))
    Group.reduce(group.state,
        { kind = Node.KIND_CONTROLLER, data = { leader = "1", term = term } })
    group:tick()
    assert(group:is_leader())
    assert(broker:create_topic(TOPIC, 1))

    local h = { group = group, broker = broker, clock = clock, reactor = reactor }
    function h.partition() return broker.topic_manager.topics[TOPIC].partitions[1] end
    function h.write(value)
        assert(h.partition():write_message(message.Message.new("k", value or "v", 1)))
        return h.partition().offset
    end
    function h.set_isr(ids) group.state.isr = ids end
    -- Runs what _propose_isr spawned.
    function h.settle()
        local ready = reactor.ready
        reactor.ready = {}
        for _, e in ipairs(ready) do assert(coroutine.resume(e.co)) end
        local sleeping = reactor.timer_waiters
        reactor.timer_waiters = {}
        for co in pairs(sleeping) do assert(coroutine.resume(co, "timeout")) end
    end
    -- One fetch by `member`, whose copy of the topic ends at `offset`.
    function h.fetch(member, offset, digest)
        local partitions = {}
        group:each_partition(function(name, id, p)
            partitions[#partitions + 1] =
                { t = name, p = id, o = name == TOPIC and offset or p.offset }
        end)
        local status, _, body = group:handle_fetch({
            replica_id = member, epoch = group.state.epoch, partitions = partitions,
            digest = digest,
        })
        assert(status == 200)
        h.settle()
        return assert(wire.decode_fetch(body)), body
    end
    function h.in_isr(member)
        for _, m in ipairs(group.state.isr) do
            if m == member then return true end
        end
        return false
    end
    -- True when acks=all for `leo` is satisfied without waiting.
    function h.acked(leo)
        local co = coroutine.create(function() return group:wait_for(TOPIC, 1, leo) end)
        local _, ok = coroutine.resume(co)
        return coroutine.status(co) == "dead" and ok == true
    end
    return h
end

describe("in-sync set under constant load", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("keeps a follower that is always one fetch behind", function()
        local h = leading_group()
        h.set_isr({ "1", "2" })
        local seen = h.partition().offset
        for _ = 1, 30 do
            h.clock.t = h.clock.t + 1
            local leo = h.write()
            h.fetch("2", seen)
            seen = leo
            h.group:tick()
            h.settle()
        end
        assert.is_true(h.in_isr("2"),
            "a follower copying everything within a second is not 10s behind")
    end)

    it("still drops a follower that never catches up", function()
        local h = leading_group()
        h.set_isr({ "1", "2" })
        for _ = 1, 12 do
            h.clock.t = h.clock.t + 1
            h.write()
            h.fetch("2", 0)
            h.group:tick()
            h.settle()
        end
        assert.is_false(h.in_isr("2"))
    end)

    it("readmits a follower while records keep arriving, without a gap in acks", function()
        local h = leading_group()
        h.set_isr({ "1" })
        local seen = 0
        for _ = 1, 5 do
            h.clock.t = h.clock.t + 0.1
            local leo = h.write()
            h.fetch("2", seen)
            seen = leo
            if h.in_isr("2") then
                assert.is_false(h.acked(leo), "acknowledged a record replica 2 may lack")
            end
        end
        assert.is_true(h.in_isr("2"))
    end)

    it("makes acks=all wait for a follower as soon as it is being readmitted", function()
        local h = leading_group()
        h.set_isr({ "1" })
        local first = h.write()
        assert.is_true(h.acked(first))
        h.fetch("2", 0)
        h.write()
        h.fetch("2", first)
        assert.is_false(h.in_isr("2"))
        assert.is_false(h.acked(h.write()))

        -- It goes silent before it got there: acks must not hang on it.
        h.clock.t = h.clock.t + 11
        h.group:tick()
        assert.is_true(h.acked(h.partition().offset))
    end)
end)

describe("acks=all bookkeeping", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("does not count offsets of a deleted topic for the one that replaced it", function()
        local h = leading_group()
        h.set_isr({ "1", "2" })
        for _ = 1, 20 do h.write() end
        h.fetch("2", h.partition().offset)

        assert(h.broker:delete_topic(TOPIC))
        assert(h.broker:create_topic(TOPIC, 1))
        local leo = h.write()
        assert.is_false(h.acked(leo), "acknowledged a record no follower has")
        assert.are.equal(0, h.group:high_watermark(TOPIC, 1))
    end)

    it("does not count a fetch from a follower that still has the deleted topic", function()
        local h = leading_group()
        h.set_isr({ "1", "2" })
        local old_end = h.write()
        local digest = h.group:digest()

        assert(h.broker:delete_topic(TOPIC))
        assert(h.broker:create_topic(TOPIC, 1))
        assert.are.equal(old_end, h.write())
        local resp = h.fetch("2", old_end, digest)
        assert.is_false(h.acked(old_end), "acknowledged a record no follower has")
        assert.are_not.equal(digest, resp.digest)

        h.fetch("2", old_end, resp.digest)
        assert.is_true(h.acked(old_end))
    end)

    it("does not count a follower whose log runs past the leader's", function()
        local h = leading_group()
        h.set_isr({ "1", "2" })
        local leo = h.write()
        h.fetch("2", leo + 1000)
        assert.is_false(h.acked(leo))
    end)

    it("keeps waiting for a joining replica while its isr change can still commit", function()
        local h = leading_group()
        h.set_isr({ "1" })
        h.group.service.commit = function() return nil, "not committed within 10s", 9 end
        h.group.node.last_applied = 5
        local leo = h.write()
        h.fetch("2", leo)
        assert.is_false(h.acked(h.write()))

        -- Index 9 is applied after all: from here the committed set decides.
        Group.reduce(h.group.state, { kind = Group.KIND_ISR,
            data = { epoch = h.group.state.epoch, isr = { "1", "2" } } })
        h.group.node.last_applied = 9
        h.group:tick()
        h.settle()
        assert.is_nil(h.group.isr_pending)
    end)
end)

describe("replica fetch", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("keeps a response of many tiny records within the byte limit", function()
        local limit = 16 * 1024
        local h = leading_group({ max_fetch_bytes = limit })
        for _ = 1, 1000 do h.write("") end
        local resp, body = h.fetch("2", 0)
        assert.is_true(#resp.records > 0)
        assert.is_true(#body < limit + 1024,
            string.format("%d bytes for a limit of %d", #body, limit))
    end)

    it("accepts a response as large as MaxFetchBytes allows", function()
        local reactor = Reactor.new()
        local httpk = require("src.net.http_kit")
        local payload = string.rep("x", 6 * 1024 * 1024)
        assert(reactor:listen("127.0.0.1", 19531, function(sock)
            httpk.read_headers(reactor, sock, os.time() + 5)
            httpk.respond(reactor, sock, 200, "application/octet-stream", payload, 5)
            sock:close()
        end))
        local fetcher = Fetcher.new({
            reactor = reactor, addresses = { ["1"] = "127.0.0.1:19531" },
            max_fetch_wait = 0.1, max_fetch_bytes = 8 * 1024 * 1024, rpc_timeout = 5,
        })
        fetcher.leader = "1"
        local body, err
        reactor:spawn(function()
            body, err = fetcher:_post("/replication/fetch", {}, true)
            reactor:stop()
        end)
        reactor:run()
        reactor:shutdown()
        assert.is_nil(err)
        assert.are.equal(#payload, #body)
    end)

    it("pauses when the leader cannot read what it asks for", function()
        local dir = BASE .. "/follower"
        local broker = assert(broker_m.Broker.new(dir,
            { transactions = { defer_recovery = true } }))
        local fetcher = Fetcher.new(assert(Group.new({
            id = "2", data_dir = dir, broker = broker, reactor = Reactor.new(),
            members = { { id = "1", address = "x:1" } },
        })))
        assert.is_false(fetcher:_apply_fetch({ resets = {}, records = {}, errors = {
            { topic = TOPIC, partition = 1, reason = "corrupt length prefix" } } }))
    end)

    it("does not report records it could not fsync", function()
        local h = leading_group()
        h.write("one")
        local resp = h.fetch("2", 0)

        local dir = BASE .. "/follower"
        local broker = assert(broker_m.Broker.new(dir,
            { transactions = { defer_recovery = true } }))
        local group = assert(Group.new({
            id = "2", data_dir = dir, broker = broker, reactor = Reactor.new(),
            members = { { id = "1", address = "x:1" } },
        }))
        local fetcher = Fetcher.new(group)
        assert(broker:create_topic(TOPIC, 1))
        local p = broker.topic_manager.topics[TOPIC].partitions[1]
        p.request_sync = function() return false, "fsync failed: EIO" end

        assert.is_false(fetcher:_apply_fetch(resp))
        assert.are.equal(0, p.offset, "the next fetch would acknowledge an unsynced record")

        p.request_sync = nil
        assert.is_true(fetcher:_apply_fetch(resp))
        assert.are.equal(h.partition().offset, p.offset)
    end)
end)
