local Store   = require("src.raft.store")
local Node    = require("src.raft.node")
local Service = require("src.raft.service")

local json = require("dkjson")

-- A store that behaves like the file one: save() snapshots the state, so what
-- a restarted node sees is what was last written, not the live tables.
local function disk()
    local d = { body = nil, fail = false }
    function d.open()
        return {
            state = d.body and json.decode(d.body) or Store.empty_state(),
            save  = function(_, state)
                if d.fail then return nil, "disk full" end
                d.body = json.encode(state)
                return true
            end,
        }
    end
    return d
end

local function make_node(id, peers, opts)
    opts = opts or {}
    local owners = {}
    local node = Node.new({
        id     = id,
        peers  = peers,
        store  = opts.store or disk().open(),
        random = function() return 0 end,
        max_log_entries = opts.max_log_entries,
        apply = function(entry)
            if entry.kind == Node.KIND_OWNER then owners[entry.data.p] = entry.data.owner end
            return true
        end,
        snapshot = function()
            local copy = {}
            for k, v in pairs(owners) do copy[k] = v end
            return { owners = copy }
        end,
        restore = opts.restore or function(state)
            owners = {}
            for k, v in pairs(state.owners or {}) do owners[k] = v end
            return true
        end,
    })
    return node, function() return owners end
end

local function owner_entries(from, to, term, owner)
    local out = {}
    for i = from, to do
        out[#out + 1] = { term = term, index = i, kind = Node.KIND_OWNER,
                          data = { p = "p" .. i, owner = owner or "b1" } }
    end
    return out
end

local function append(node, prev, prev_term, entries, commit, term)
    return node:handle_append({
        term = term or 1, leader_id = "b1", prev_log_index = prev,
        prev_log_term = prev_term, leader_commit = commit, entries = entries,
    })
end

describe("raft follower durability", function()

    it("does not acknowledge a resent entry whose first write to disk failed", function()
        local d = disk()
        local follower = make_node("b2", { "b1", "b2", "b3" }, { store = d.open() })
        assert(append(follower, 0, 0, {}, 0))

        d.fail = true
        assert.is_nil((append(follower, 0, 0, owner_entries(1, 1, 1), 0)))

        -- The leader retries. The entry is already in memory, but still not on disk.
        assert.is_nil((append(follower, 0, 0, owner_entries(1, 1, 1), 0)))

        d.fail = false
        local reply = assert(append(follower, 0, 0, owner_entries(1, 1, 1), 0))
        assert.is_true(reply.success)
        assert.are.equal(1, #d.open().state.entries)
    end)

    it("re-applies entries committed after the last snapshot when it restarts", function()
        local d = disk()
        local peers = { "b1", "b2", "b3" }
        local follower = make_node("b2", peers, { store = d.open(), max_log_entries = 2 })
        assert(append(follower, 0, 0, owner_entries(1, 3, 1), 3))
        assert.are.equal(3, follower.state.base_index)
        assert(append(follower, 3, 1, owner_entries(4, 4, 1, "b3"), 4))

        local restarted, owners = make_node("b2", peers, { store = d.open(), max_log_entries = 2 })
        assert.are.equal("b1", owners().p3)
        assert.are.equal("b3", owners().p4,
            "a restart must not roll the applied table back to the snapshot")
        assert.are.equal(4, restarted.commit_index)
        assert.are.equal(4, restarted.last_applied)
    end)
end)

describe("raft log catch-up", function()

    it("accepts entries that overlap the prefix the follower already compacted", function()
        -- The follower stored, applied and compacted 1..3, but the reply was
        -- lost, so the leader resends from the start.
        local follower, owners = make_node("b2", { "b1", "b2", "b3" }, { max_log_entries = 2 })
        assert(append(follower, 0, 0, owner_entries(1, 3, 1), 3))
        assert.are.equal(3, follower.state.base_index)

        local reply = assert(append(follower, 0, 0, owner_entries(1, 5, 1), 5))
        assert.is_true(reply.success)
        assert.are.equal(5, reply.match_index)
        assert.are.equal("b1", owners().p5)
    end)

    it("lets the leader make progress when only the follower has compacted", function()
        local leader = make_node("b1", { "b1", "b2" }, { max_log_entries = 100 })
        local term, generation = leader:begin_election()
        assert.is_true(leader:record_vote("b2", term, generation))
        for i = 2, 6 do
            assert(leader:propose(Node.KIND_OWNER, { p = "p" .. i, owner = "b2" }))
        end
        local follower = make_node("b2", { "b1", "b2" }, { max_log_entries = 2 })
        assert(append(follower, 0, 0, leader:slice(1, 4), 4))
        assert.are.equal(4, follower.state.base_index)

        local pending = {}
        local service = Service.new({
            node = leader, addresses = { b2 = "x:1" },
            reactor = { spawn = function(_, fn) pending[#pending + 1] = fn end },
        })
        service._call = function(_, _, path, args)
            args = json.decode(json.encode(args))
            if path:match("append$") then return follower:handle_append(args) end
            return follower:handle_snapshot(args)
        end

        leader.next_index.b2 = 1
        for _ = 1, 5 do
            service:_replicate("b2")
            while #pending > 0 do table.remove(pending, 1)() end
        end
        assert.are.equal(6, leader.match_index.b2)
        assert.are.equal(6, leader.commit_index)
    end)

    it("commits no further than the entries the leader vouched for", function()
        local follower = make_node("b2", { "b1", "b2", "b3" })
        assert(append(follower, 0, 0, owner_entries(1, 5, 1, "old"), 0))

        -- Term 2's leader confirms index 2; 3..5 are leftovers of term 1.
        assert(append(follower, 2, 1, {}, 5, 2))
        assert.are.equal(2, follower.commit_index)
    end)
end)

describe("raft snapshot install", function()

    local function snapshot(last_index, last_term, owners)
        return { term = 1, leader_id = "b1", last_index = last_index,
                 last_term = last_term, state = { owners = owners } }
    end

    it("ignores a late snapshot that covers less than it already committed", function()
        local d = disk()
        local follower, owners = make_node("b2", { "b1", "b2", "b3" }, { store = d.open() })
        assert(append(follower, 0, 0, owner_entries(1, 5, 1), 5))

        local reply = assert(follower:handle_snapshot(snapshot(2, 1, { p1 = "b1", p2 = "b1" })))
        assert.is_true(reply.ok)
        assert.are.equal(5, follower:last_index(), "acknowledged entries were dropped")
        assert.are.equal(5, follower.last_applied)
        assert.are.equal("b1", owners().p5)
        assert.are.equal(5, #d.open().state.entries)
    end)

    it("keeps the entries that follow the snapshot when the log agrees with it", function()
        local follower, owners = make_node("b2", { "b1", "b2", "b3" })
        assert(append(follower, 0, 0, owner_entries(1, 5, 1), 1))

        assert(follower:handle_snapshot(snapshot(3, 1, { p1 = "b1", p2 = "b1", p3 = "b1" })))
        assert.are.equal(3, follower.state.base_index)
        assert.are.equal(5, follower:last_index(), "acknowledged entries were dropped")
        assert.are.equal(3, follower.last_applied)
        assert.are.equal("b1", owners().p3)
    end)

    it("discards the log when it disagrees with the snapshot", function()
        local follower = make_node("b2", { "b1", "b2", "b3" })
        assert(append(follower, 0, 0, owner_entries(1, 5, 1), 0))
        assert(follower:handle_snapshot({ term = 3, leader_id = "b1", last_index = 3,
            last_term = 2, state = { owners = {} } }))
        assert.are.equal(3, follower:last_index())
        assert.are.equal(2, follower:last_term())
    end)

    it("does not claim a snapshot whose state could not be restored", function()
        local follower = make_node("b2", { "b1", "b2", "b3" }, {
            restore = function() return nil, "persist assignments: disk full" end,
        })
        local reply, err = follower:handle_snapshot(snapshot(3, 1, { p1 = "b1" }))
        assert.is_nil(reply)
        assert.matches("disk full", err)
        assert.are.equal(0, follower.last_applied)
        assert.are.equal(0, follower.state.base_index)
    end)
end)

describe("raft proposals", function()

    it("does not report success when another leader's entry took the index", function()
        local node = make_node("b1", { "b1", "b2", "b3" })
        local term, generation = node:begin_election()
        assert.is_true(node:record_vote("b2", term, generation))

        local service
        service = Service.new({
            node = node, addresses = {},
            reactor = {
                spawn = function() end,
                -- While the proposer sleeps, a new leader overwrites and
                -- commits the same index.
                sleep = function()
                    assert(node:handle_append({
                        term = 2, leader_id = "b3", prev_log_index = 0, prev_log_term = 0,
                        leader_commit = 2, entries = owner_entries(1, 2, 2, "b3"),
                    }))
                end,
            },
        })
        local index, err = service:commit(Node.KIND_OWNER, { p = "p2", owner = "b2" })
        assert.is_nil(index)
        assert.matches("lost the controller role", err)
    end)
end)
