local json          = require("dkjson")
local brk_m         = require("src.broker")
local prd_m         = require("src.broker.producer")
local msg_m         = require("src.record.message")
local os_utils      = require("src.core.os")
local Assignments   = require("src.cluster.assignments")
local ClusterServer = require("src.cluster.cluster_server")
local Peer          = require("src.cluster.peer")
local Reassigner    = require("src.cluster.reassigner")
local Router        = require("src.cluster.router")
local local_loads   = require("src.cluster.local_loads")
local Action        = require("src.autobalancer.common.action")

local BASE = os_utils.IS_WINDOWS and "C:\\Temp\\moonmq_handover_test"
    or "/tmp/moonmq_handover_test"

local function rmdir(path)
    if os_utils.IS_WINDOWS then
        os.execute(string.format('rmdir /s /q "%s" 2>nul', path:gsub("/", "\\")))
    else
        os.execute(string.format("rm -rf '%s'", path))
    end
end

-- The real Peer client with only its HTTP round trip replaced, so results and
-- error text have the shape the callers see in production.
local function peer_to(node)
    local cs = node.server
    local peer = Peer.new(node.id, "unused:1")
    peer._request = function(_, _, path, headers, body)
        local status, out
        if path == "/cluster/append" then
            status, out = cs:_append(headers["X-Topic"], tonumber(headers["X-Partition"]),
                body, headers["X-Forwarded-Produce"] ~= nil)
        elseif path == "/cluster/ensure" then status, out = cs:_ensure(body)
        elseif path == "/cluster/owner" then status, out = cs:_owner(body)
        elseif path == "/cluster/offsets" then status, out = cs:_offsets(body)
        else status, out = cs:_leo(path:match("^/cluster/leo%?(.*)$")) end
        if status == 200 then return json.decode(json.encode(out)) end
        return nil, string.format("peer %s HTTP %d: %s\n", node.id, status, tostring(out))
    end
    return peer
end

local function make_cluster(ids, opts)
    opts = opts or {}
    local nodes = {}
    for _, id in ipairs(ids) do
        local dir = BASE .. "/" .. id
        local node = { id = id, dir = dir, peers = {} }
        node.broker      = assert(brk_m.Broker.new(dir))
        node.assignments = assert(Assignments.new(dir, id))
        node.broker.cluster_assignments = node.assignments
        node.server = ClusterServer.new({
            reactor = {}, broker = node.broker, assignments = node.assignments,
            broker_id = id, port = 1,
        })
        nodes[id] = node
    end
    for _, node in pairs(nodes) do
        for _, other in pairs(nodes) do
            if other ~= node then node.peers[other.id] = peer_to(other) end
        end
        node.router = Router.new({
            assignments = node.assignments, peers = node.peers, self_id = node.id,
        })
        node.producer = prd_m.Producer.new(node.broker, prd_m.AckMode.AckLeader,
            { router = node.router })
        node.reassigner = Reassigner.new({
            broker = node.broker, assignments = node.assignments, peers = node.peers,
            self_id = node.id, reactor = opts.reactor, raft_commit = opts.raft_commit,
        })
    end
    return nodes
end

local function produce(node, value, topic)
    local _, _, err = node.producer:produce(topic or "orders", msg_m.Message.new("k", value, 1))
    return err
end

local function values(node, topic)
    local p = node.broker.topic_manager.topics[topic or "orders"].partitions[1]
    local out, off = {}, p:oldest_offset()
    while off < p.offset do
        local msg, next_offset = p:read_message(off)
        out[#out + 1] = assert(msg).value
        off = next_offset
    end
    return out
end

describe("forwarded produce to a broker that gave the partition away", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("is refused instead of being stored where nobody reads it", function()
        local n = make_cluster({ "A", "B", "C" })
        assert(n.B.broker:create_topic("orders", 1))
        assert(n.B.assignments:set_owner("orders", 1, "C"))

        local bytes = assert(msg_m.serialize_message(msg_m.Message.new("k", "lost", 1)))
        local status, err = n.B.server:_append("orders", 1, bytes, true)
        assert.are.equal(409, status)
        assert.matches("owner=C", err)
        assert.are.same({}, values(n.B))
    end)

    it("reaches the current owner through a broker with an outdated table", function()
        local n = make_cluster({ "A", "B", "C" })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        assert.is_true(n.A.reassigner:_move("orders", 1, "B"))
        assert.is_true(n.B.reassigner:_move("orders", 1, "C"))

        -- A still believes B is the owner.
        assert.is_nil(produce(n.A, "2"))
        assert.are.same({ "1", "2" }, values(n.C))
        assert.are.same({ "1" }, values(n.B))
    end)
end)

describe("partition handover", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("moves a partition through the real peer client", function()
        local n = make_cluster({ "A", "B" })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        local ok, err = n.A.reassigner:_move("orders", 1, "B")
        assert.is_nil(err)
        assert.is_true(ok)
        assert.are.same({ "1" }, values(n.B))
    end)

    -- raft_commit yields: the commit is applied by a reply handler and the
    -- proposer only notices on its next poll, with clients running in between.
    it("ships records written during a raft commit before any forwarded one", function()
        local n
        n = make_cluster({ "A", "B" }, { raft_commit = function(topic, partition, owner)
            assert.is_nil(produce(n.A, "2"))
            assert(n.A.assignments:set_owner(topic, partition, owner))
            assert.is_nil(produce(n.A, "3"))
            return 7
        end })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        assert(n.A.broker:commit_offset("g", "orders", 1, 5))

        assert.is_true(n.A.reassigner:_move("orders", 1, "B"))
        assert.are.same({ "1", "2", "3" }, values(n.B))
        assert.are.equal(5, n.B.broker:fetch_offset("g", "orders", 1))
    end)

    it("still ships the tail when the ownership change commits after the wait gave up", function()
        local n = make_cluster({ "A", "B" }, { raft_commit = function()
            return nil, "log index 7 was not committed within 10s", 7
        end })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        local ok, err = n.A.reassigner:_move("orders", 1, "B")
        assert.is_nil(ok)
        assert.matches("not committed", err)

        assert.is_nil(produce(n.A, "2"))
        assert(n.A.assignments:set_owner("orders", 1, "B"))
        assert.are.same({ "1", "2" }, values(n.B))
    end)

    it("does not append to a destination that changed since the copy", function()
        local n = make_cluster({ "A", "B" }, { raft_commit = function()
            return nil, "log index 7 was not committed within 10s", 7
        end })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        assert.is_nil((n.A.reassigner:_move("orders", 1, "B")))
        assert.is_nil(produce(n.A, "2"))
        assert.is_nil(produce(n.B, "someone else's"))

        assert(n.A.assignments:set_owner("orders", 1, "B"))
        assert.are.same({ "1", "someone else's" }, values(n.B))
    end)

    it("forgets the handover when the change never entered the raft log", function()
        local n = make_cluster({ "A", "B" }, { raft_commit = function()
            return nil, "not the raft controller"
        end })
        assert(n.A.broker:create_topic("orders", 1))
        assert.is_nil(produce(n.A, "1"))
        assert.is_nil((n.A.reassigner:_move("orders", 1, "B")))
        assert.is_nil(next(n.A.assignments.handovers))
    end)

    it("runs the rest of the plan when one partition is refused", function()
        local n = make_cluster({ "A", "B" })
        for _, name in ipairs({ "t1", "t2" }) do
            assert(n.A.broker:create_topic(name, 1))
            assert.is_nil(produce(n.A, "v", name))
        end
        assert(n.B.broker:create_topic("t1", 1))
        assert.is_nil(produce(n.B, "already here", "t1"))

        local plan = {}
        for i, name in ipairs({ "t1", "t2" }) do
            plan[i] = Action.new(Action.ActionType.MOVE,
                n.A.broker.topic_manager.topics[name], "A", "B", nil, 1)
        end
        local ok, err = n.A.reassigner:execute(plan)
        assert.is_nil(ok)
        assert.matches("refusing", err)
        assert.are.equal("A", n.A.assignments:owner("t1", 1))
        assert.are.equal("B", n.A.assignments:owner("t2", 1))
    end)

    it("does not keep calling a destination that is down", function()
        local n = make_cluster({ "A", "B" })
        local calls, plan = 0, {}
        n.A.peers.B.ensure_topic = function()
            calls = calls + 1
            return nil, "peer B unreachable: timeout"
        end
        for i = 1, 3 do
            assert(n.A.broker:create_topic("t" .. i, 1))
            plan[i] = Action.new(Action.ActionType.MOVE,
                n.A.broker.topic_manager.topics["t" .. i], "A", "B", nil, 1)
        end
        assert.is_nil((n.A.reassigner:execute(plan)))
        assert.are.equal(1, calls)
    end)
end)

describe("partition load report", function()
    before_each(function() rmdir(BASE) end)
    after_each(function() rmdir(BASE) end)

    it("counts the bytes on disk, not the log end offset", function()
        local broker = assert(brk_m.Broker.new(BASE))
        local assignments = assert(Assignments.new(BASE, "A"))
        local seg = assert(broker:create_topic("seg", 1)).partitions[1]
        local clog = assert(broker:create_topic("clog", 1, { backend = "commitlog" })).partitions[1]

        assert(seg:write_message(msg_m.Message.new("k", string.rep("x", 1000), 1)))
        local dropped = seg.offset
        assert(seg:reset_to(dropped)) -- what retention leaves behind
        assert(seg:write_message(msg_m.Message.new("k", "y", 1)))
        clog:write_message(msg_m.Message.new("k", string.rep("x", 1000), 1))

        local bytes = {}
        for _, l in ipairs(local_loads.collect(broker, assignments)) do
            bytes[l.topic] = l.disk_bytes
        end
        assert.are.equal(seg.offset - dropped, bytes.seg)
        assert.is_true(bytes.clog > 1000, "a commitlog offset counts records")
    end)
end)
