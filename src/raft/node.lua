local socket = require("socket")
local log    = require("src.log.logger").get("raft")

local Node = {}
Node.__index = Node

Node.FOLLOWER  = "follower"
Node.CANDIDATE = "candidate"
Node.LEADER    = "leader"

Node.KIND_CONTROLLER = "controller"
Node.KIND_OWNER      = "owner"

local DEFAULT_ELECTION_MIN    = 2.5
local DEFAULT_ELECTION_MAX    = 4.0
local DEFAULT_MAX_LOG_ENTRIES = 512
local MAX_INDEX               = (1 << 53) - 1

local function valid_index(v)
    return math.type(v) == "integer" and v >= 0 and v <= MAX_INDEX
end
Node.valid_index = valid_index

function Node.new(opts)
    assert(type(opts) == "table", "opts must be a table")
    local store = assert(opts.store, "store required")
    local state = assert(store.state, "store has no state")

    local peers = {}
    for _, id in ipairs(opts.peers or {}) do
        if id ~= opts.id then peers[#peers + 1] = id end
    end

    local self = setmetatable({
        id              = assert(opts.id, "id required"),
        peers           = peers,
        store           = store,
        state           = state,
        role            = Node.FOLLOWER,
        leader_id       = nil,
        commit_index    = state.base_index,
        last_applied    = state.base_index,
        next_index      = {},
        match_index     = {},
        votes           = {},
        generation      = 0,
        election_min    = opts.election_min or DEFAULT_ELECTION_MIN,
        election_max    = opts.election_max or DEFAULT_ELECTION_MAX,
        max_log_entries = opts.max_log_entries or DEFAULT_MAX_LOG_ENTRIES,
        apply_fn        = opts.apply,
        snapshot_fn     = opts.snapshot,
        restore_fn      = opts.restore,
        now             = opts.now or socket.gettime,
        random          = opts.random or math.random,
        election_deadline = 0,
        unsaved           = false,
    }, Node)

    if state.snapshot and self.restore_fn then
        self.restore_fn(state.snapshot)
    end
    -- The snapshot is older than what was applied before the restart. Replay
    -- up to the recorded commit index now: waiting for a leader to repeat it
    -- would leave the applied state rolled back, for as long as there is no
    -- quorum, on a broker that is already serving clients.
    self.commit_index = math.max(state.base_index,
        math.min(state.commit_index or 0, self:last_index()))
    self:apply_committed()
    self:reset_election_timer()
    return self
end

function Node:size()
    return #self.peers + 1
end

function Node:quorum()
    return math.floor(self:size() / 2) + 1
end

function Node:last_index()
    local entries = self.state.entries
    local n = #entries
    if n == 0 then return self.state.base_index end
    return entries[n].index
end

function Node:last_term()
    local entries = self.state.entries
    local n = #entries
    if n == 0 then return self.state.base_term end
    return entries[n].term
end

function Node:entry_at(index)
    local pos = index - self.state.base_index
    if pos < 1 then return nil end
    return self.state.entries[pos]
end

function Node:term_at(index)
    if index == self.state.base_index then return self.state.base_term end
    local entry = self:entry_at(index)
    return entry and entry.term or nil
end

function Node:slice(from, max)
    local out = {}
    local index = from
    while #out < max do
        local entry = self:entry_at(index)
        if not entry then break end
        out[#out + 1] = entry
        index = index + 1
    end
    return out
end

function Node:truncate_from(index)
    local pos = index - self.state.base_index
    if pos < 1 then pos = 1 end
    local entries = self.state.entries
    for i = #entries, pos, -1 do entries[i] = nil end
end

function Node:persist()
    local ok, err = self.store:save(self.state)
    -- After a failure memory and disk disagree. The next append must write
    -- again before it is acknowledged, even if it brings nothing new.
    self.unsaved = not ok
    if not ok then
        return nil, string.format("persist raft state: %s", tostring(err))
    end
    return true
end

function Node:reset_election_timer()
    local span = self.election_max - self.election_min
    self.election_deadline = self.now() + self.election_min + self.random() * span
end

function Node:is_leader()
    return self.role == Node.LEADER
end

function Node:term()
    return self.state.current_term
end

function Node:become_follower(term, leader_id)
    if term > self.state.current_term then
        self.state.current_term = term
        self.state.voted_for = nil
    end
    if self.role == Node.LEADER then
        log:info("stepping down to follower at term %d", self.state.current_term)
    end
    self.role = Node.FOLLOWER
    self.leader_id = leader_id
    self.generation = self.generation + 1
    self.next_index = {}
    self.match_index = {}
    self:reset_election_timer()
end

function Node:begin_election()
    local prev_term, prev_vote = self.state.current_term, self.state.voted_for
    self.state.current_term = self.state.current_term + 1
    self.state.voted_for = self.id

    local ok, err = self:persist()
    if not ok then
        self.state.current_term, self.state.voted_for = prev_term, prev_vote
        return nil, err
    end

    self.role = Node.CANDIDATE
    self.leader_id = nil
    self.votes = { [self.id] = true }
    self.generation = self.generation + 1
    self:reset_election_timer()
    log:info("starting an election for term %d", self.state.current_term)
    return self.state.current_term, self.generation
end

function Node:record_vote(voter, term, generation)
    if self.role ~= Node.CANDIDATE then return false end
    if generation ~= self.generation then return false end
    if term ~= self.state.current_term then return false end

    self.votes[voter] = true
    local count = 0
    for _ in pairs(self.votes) do count = count + 1 end
    if count < self:quorum() then return false end
    return self:become_leader()
end

function Node:become_leader()
    self.role = Node.LEADER
    self.leader_id = self.id
    self.generation = self.generation + 1
    self.next_index = {}
    self.match_index = {}
    local next_idx = self:last_index() + 1
    for _, id in ipairs(self.peers) do
        self.next_index[id] = next_idx
        self.match_index[id] = 0
    end
    log:info("elected controller for term %d", self.state.current_term)

    local _, err = self:propose(Node.KIND_CONTROLLER, {
        leader = self.id, term = self.state.current_term,
    })
    if err then
        log:error("could not record the controller claim: %s", tostring(err))
        self:become_follower(self.state.current_term)
        return false
    end
    return true
end

function Node:propose(kind, data)
    if self.role ~= Node.LEADER then return nil, "not the raft controller" end
    local entry = {
        term  = self.state.current_term,
        index = self:last_index() + 1,
        kind  = kind,
        data  = data or {},
    }
    self.state.entries[#self.state.entries + 1] = entry

    local ok, err = self:persist()
    if not ok then
        self.state.entries[#self.state.entries] = nil
        return nil, err
    end
    self:advance_commit()
    return entry.index
end

function Node:advance_commit()
    if self.role ~= Node.LEADER then return end
    local quorum = self:quorum()
    for index = self:last_index(), self.commit_index + 1, -1 do
        if self:term_at(index) == self.state.current_term then
            local count = 1
            for _, id in ipairs(self.peers) do
                if (self.match_index[id] or 0) >= index then count = count + 1 end
            end
            if count >= quorum then
                self.commit_index = index
                break
            end
        end
    end
    self:apply_committed()
end

function Node:apply_committed()
    if self.last_applied < self.commit_index
       and (self.state.commit_index or 0) < self.commit_index then
        -- Recorded before applying, so a restart replays at least this far.
        self.state.commit_index = self.commit_index
        local ok, err = self:persist()
        if not ok then log:warn("commit index not recorded: %s", tostring(err)) end
    end
    while self.last_applied < self.commit_index do
        local next_index = self.last_applied + 1
        local entry = self:entry_at(next_index)
        if not entry then break end
        if self.apply_fn then
            local ok, err = self.apply_fn(entry)
            if not ok then
                log:error("applying log index %d (%s) failed: %s; will retry",
                    entry.index, entry.kind, tostring(err))
                return
            end
        end
        self.last_applied = next_index
    end
    self:maybe_compact()
end

function Node:maybe_compact()
    if not self.snapshot_fn then return end
    if #self.state.entries <= self.max_log_entries then return end
    if self.last_applied <= self.state.base_index then return end

    local base_term = self:term_at(self.last_applied)
    if not base_term then return end

    local kept, index = {}, self.last_applied + 1
    while true do
        local entry = self:entry_at(index)
        if not entry then break end
        kept[#kept + 1] = entry
        index = index + 1
    end

    local prev = {
        entries    = self.state.entries,
        base_index = self.state.base_index,
        base_term  = self.state.base_term,
        snapshot   = self.state.snapshot,
    }
    self.state.entries    = kept
    self.state.base_index = self.last_applied
    self.state.base_term  = base_term
    self.state.snapshot   = self.snapshot_fn()

    local ok, err = self:persist()
    if not ok then
        self.state.entries    = prev.entries
        self.state.base_index = prev.base_index
        self.state.base_term  = prev.base_term
        self.state.snapshot   = prev.snapshot
        log:error("log compaction rolled back: %s", tostring(err))
        return
    end
    log:info("compacted the controller log up to index %d", self.state.base_index)
end

function Node:snapshot_args()
    local state = self.state.snapshot
    if not state and self.snapshot_fn then state = self.snapshot_fn() end
    return {
        term       = self.state.current_term,
        leader_id  = self.id,
        last_index = self.state.base_index,
        last_term  = self.state.base_term,
        state      = state or {},
    }
end

function Node:handle_vote(args)
    if type(args) ~= "table" or not valid_index(args.term)
       or type(args.candidate_id) ~= "string"
       or not valid_index(args.last_log_index)
       or not valid_index(args.last_log_term) then
        return nil, "vote: need {term, candidate_id, last_log_index, last_log_term}"
    end

    if args.term < self.state.current_term then
        return { term = self.state.current_term, granted = false }
    end
    if args.term > self.state.current_term then
        self:become_follower(args.term)
        local ok, err = self:persist()
        if not ok then return nil, err end
    end

    local voted_for = self.state.voted_for
    local last_term, last_index = self:last_term(), self:last_index()
    local up_to_date = args.last_log_term > last_term
        or (args.last_log_term == last_term and args.last_log_index >= last_index)

    if (voted_for == nil or voted_for == args.candidate_id) and up_to_date then
        self.state.voted_for = args.candidate_id
        local ok, err = self:persist()
        if not ok then
            self.state.voted_for = voted_for
            return nil, err
        end
        self:reset_election_timer()
        return { term = self.state.current_term, granted = true }
    end

    return { term = self.state.current_term, granted = false }
end

function Node:handle_append(args)
    if type(args) ~= "table" or not valid_index(args.term)
       or type(args.leader_id) ~= "string"
       or not valid_index(args.prev_log_index)
       or not valid_index(args.prev_log_term)
       or not valid_index(args.leader_commit)
       or type(args.entries) ~= "table" then
        return nil, "append: need {term, leader_id, prev_log_index, prev_log_term, "
            .. "leader_commit, entries}"
    end
    if #args.entries > MAX_INDEX - args.prev_log_index then
        return nil, "append: log index out of range"
    end
    for i, raw in ipairs(args.entries) do
        if type(raw) ~= "table" or not valid_index(raw.term)
           or raw.term > args.term
           or type(raw.kind) ~= "string"
           or (raw.index ~= nil and raw.index ~= args.prev_log_index + i) then
            return nil, "append: malformed log entry"
        end
    end

    if args.term < self.state.current_term then
        return { term = self.state.current_term, success = false }
    end

    local before_term = self.state.current_term
    self:become_follower(args.term, args.leader_id)
    if self.state.current_term ~= before_term then
        local ok, err = self:persist()
        if not ok then return nil, err end
    end

    local prev_index, prev_term = args.prev_log_index, args.prev_log_term
    local entries = args.entries
    local vouched = prev_index + #entries
    if prev_index < self.state.base_index then
        -- This node compacted further than the leader thinks it got (a lost
        -- reply is enough). Everything up to base_index is committed, so the
        -- leader holds the same entries: skip them. Asking for a snapshot
        -- instead loops forever when the leader's own snapshot is older.
        if vouched <= self.state.base_index then
            return { term = self.state.current_term, success = true, match_index = vouched }
        end
        local covered = self.state.base_index - prev_index
        prev_index, prev_term = self.state.base_index, entries[covered].term
        entries = table.move(entries, covered + 1, #entries, 1, {})
    end
    if prev_index > self:last_index() then
        return { term = self.state.current_term, success = false,
                 match_index = self:last_index() }
    end
    if self:term_at(prev_index) ~= prev_term then
        if prev_index <= self.commit_index then
            return nil, "append: conflicting term at or below the commit index"
        end
        self:truncate_from(prev_index)
        local ok, err = self:persist()
        if not ok then return nil, err end
        return { term = self.state.current_term, success = false,
                 match_index = math.max(self.state.base_index, prev_index - 1) }
    end

    local dirty = false
    for i, raw in ipairs(entries) do
        local index = prev_index + i
        local entry = {
            term  = raw.term,
            index = index,
            kind  = raw.kind,
            data  = type(raw.data) == "table" and raw.data or {},
        }
        local existing = self:term_at(index)
        if existing == nil then
            self.state.entries[index - self.state.base_index] = entry
            dirty = true
        elseif existing ~= entry.term then
            if index <= self.commit_index then
                return nil, "append: conflicting term at or below the commit index"
            end
            self:truncate_from(index)
            self.state.entries[index - self.state.base_index] = entry
            dirty = true
        end
    end

    if dirty or self.unsaved then
        local ok, err = self:persist()
        if not ok then return nil, err end
    end
    -- Entries past the ones this request vouched for may be leftovers of an
    -- earlier term that the leader is about to overwrite.
    self.commit_index = math.max(self.commit_index, math.min(args.leader_commit, vouched))
    self:apply_committed()

    return { term = self.state.current_term, success = true,
             match_index = self:last_index() }
end

function Node:handle_snapshot(args)
    if type(args) ~= "table" or not valid_index(args.term)
       or type(args.leader_id) ~= "string"
       or not valid_index(args.last_index)
       or not valid_index(args.last_term)
       or args.last_term > args.term
       or type(args.state) ~= "table" then
        return nil, "snapshot: need {term, leader_id, last_index, last_term, state}"
    end

    if args.term < self.state.current_term then
        return { term = self.state.current_term, ok = false }
    end
    local before_term = self.state.current_term
    self:become_follower(args.term, args.leader_id)

    -- A snapshot at or below the commit index brings nothing new. Installing it
    -- anyway (it may be a request that arrived late) would drop entries this
    -- node already acknowledged and roll the applied state back.
    if args.last_index <= self.commit_index then
        if self.state.current_term ~= before_term or self.unsaved then
            local ok, err = self:persist()
            if not ok then return nil, err end
        end
        return { term = self.state.current_term, ok = true }
    end

    -- Restore first: once base_index moves, nothing would ever replay these
    -- entries. A crash or a failed save in between leaves the applied state
    -- ahead of the log, which the leader's retry repairs.
    if self.restore_fn then
        local rok, rerr = self.restore_fn(args.state)
        if not rok then
            return nil, string.format("restore snapshot: %s", tostring(rerr))
        end
    end

    local prev = {
        entries    = self.state.entries,
        base_index = self.state.base_index,
        base_term  = self.state.base_term,
        snapshot   = self.state.snapshot,
    }
    local kept = {}
    if self:term_at(args.last_index) == args.last_term then
        kept = self:slice(args.last_index + 1, math.huge)
    end
    self.state.entries    = kept
    self.state.base_index = args.last_index
    self.state.base_term  = args.last_term
    self.state.snapshot   = args.state

    local ok, err = self:persist()
    if not ok then
        self.state.entries    = prev.entries
        self.state.base_index = prev.base_index
        self.state.base_term  = prev.base_term
        self.state.snapshot   = prev.snapshot
        return nil, err
    end

    self.commit_index = args.last_index
    self.last_applied = args.last_index
    log:info("installed a controller snapshot up to index %d", args.last_index)
    return { term = self.state.current_term, ok = true }
end

return Node
