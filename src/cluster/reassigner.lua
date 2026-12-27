local Action  = require("src.autobalancer.common.action")
local metrics = require("src.metrics")
local log     = require("src.log.logger").get("reassigner")

local ActionType = Action.ActionType

local DEFAULT_BATCH_BYTES = 256 * 1024

local Reassigner = {}
Reassigner.__index = Reassigner

function Reassigner.new(opts)
    return setmetatable({
        broker      = assert(opts.broker, "broker required"),
        assignments = assert(opts.assignments, "assignments required"),
        peers       = assert(opts.peers, "peers required"),
        self_id     = assert(opts.self_id, "self_id required"),
        reactor     = opts.reactor,
        raft_commit = opts.raft_commit,
        batch_bytes = opts.batch_bytes or DEFAULT_BATCH_BYTES,
        moving      = {},
    }, Reassigner)
end

function Reassigner:_set_owner(topic_name, partition_id, owner)
    if self.raft_commit then
        return self.raft_commit(topic_name, partition_id, owner)
    end
    return self.assignments:set_owner(topic_name, partition_id, owner)
end

local function start_offset(partition)
    local segs = partition.segments
    if type(segs) == "table" and segs[1] and type(segs[1].base_offset) == "number" then
        return segs[1].base_offset
    end
    return 0
end

-- Copies [from, log end) and returns where it stopped plus the log end of dest.
-- With no_yield the caller's coroutine never gives up control, so nothing can
-- be appended here (or forwarded to dest) while the tail is on its way.
function Reassigner:_copy_range(peer, topic_name, partition, from, dest_leo, no_yield)
    local msg_m = require("src.record.message")
    local off = from
    while off < partition.offset do
        local batch, batch_bytes = {}, 0
        while off < partition.offset and batch_bytes < self.batch_bytes do
            local msg, next_offset, rerr = partition:read_message(off)
            if not msg then
                return nil, string.format("read %s/partition-%d @%d: %s",
                    topic_name, partition.id, off, tostring(rerr))
            end
            local bytes, serr = msg_m.serialize_message(msg)
            if not bytes then
                return nil, string.format("serialize @%d: %s", off, tostring(serr))
            end
            batch[#batch + 1] = bytes
            batch_bytes = batch_bytes + #bytes
            off = next_offset
        end

        -- On success the second result is the first offset, not an error.
        local leo, aerr = peer:append(topic_name, partition.id, table.concat(batch))
        if not leo then return nil, aerr end
        dest_leo = leo

        if self.reactor and not no_yield then self.reactor:sleep(0) end
    end
    return off, dest_leo
end

function Reassigner:_push_offsets(peer, topic_name, partition_id, dest_id, from)
    if not (self.broker.offsets and peer.push_offsets) then return end
    local snapshot = self.broker.offsets:offsets_for_partition(
        topic_name, partition_id)
    if from > 0 then
        -- Source bytes [from, LEO) were copied to dest [0, LEO-from);
        -- committed offsets are byte positions and must shift with them.
        for group, offset in pairs(snapshot) do
            snapshot[group] = math.max(0, offset - from)
        end
    end
    if next(snapshot) == nil then return end
    local applied, oerr = peer:push_offsets(topic_name, partition_id, snapshot)
    if applied then
        log:info("migrated %d committed offset(s) for %s/partition-%d -> %s",
            applied, topic_name, partition_id, dest_id)
    else
        log:error("offset migration for %s/partition-%d -> %s failed: %s "
            .. "(groups resume from their configured start on dest)",
            topic_name, partition_id, dest_id, tostring(oerr))
    end
end

function Reassigner:_move(topic_name, partition_id, dest_id)
    -- The copy yields; a second move of the same partition would interleave
    -- its batches with ours on the destination.
    local key = topic_name .. "\0" .. tostring(partition_id)
    if self.moving[key] then
        return nil, string.format("%s/partition-%d is already being moved",
            topic_name, partition_id), "partition"
    end
    self.moving[key] = true
    local pok, ok, err, scope = pcall(self._move_exclusive, self,
        topic_name, partition_id, dest_id)
    self.moving[key] = nil
    if not pok then return nil, tostring(ok) end
    return ok, err, scope
end

-- Third result on failure: "partition" when only this partition is affected
-- and dest itself is fine.
function Reassigner:_move_exclusive(topic_name, partition_id, dest_id)
    local peer = self.peers[dest_id]
    if not peer then
        return nil, string.format("unknown dest broker %q", tostring(dest_id))
    end
    if not self.assignments:owned_by_self(topic_name, partition_id) then
        return nil, string.format("%s/partition-%d is not owned by this broker",
            topic_name, partition_id), "partition"
    end

    local topic, terr = self.broker:get_topic(topic_name)
    if not topic then return nil, terr, "partition" end
    local partition = topic.partitions[partition_id]
    if not partition then
        return nil, string.format("no local partition %s/partition-%d",
            topic_name, partition_id), "partition"
    end

    local ok, err = peer:ensure_topic(topic_name, #topic.partitions)
    if not ok then return nil, err end

    local dest_leo, derr = peer:leo(topic_name, partition_id)
    if not dest_leo then return nil, derr end
    if dest_leo ~= 0 then
        return nil, string.format(
            "dest %s already has %d bytes in %s/partition-%d; refusing to append a mix",
            dest_id, dest_leo, topic_name, partition_id), "partition"
    end

    local from = start_offset(partition)
    if from > 0 then
        log:warn("%s/partition-%d: head cleaned up to %d; dest offsets will start at 0",
            topic_name, partition_id, from)
    end

    local stop = metrics.timer("moonmq_reassign_duration_seconds",
        { topic = topic_name })
    local copied_to, copied_leo = self:_copy_range(peer, topic_name, partition, from, 0)
    if not copied_to then stop(); return nil, copied_leo end

    -- What this broker still owes dest at the instant ownership flips. Runs
    -- without yielding: the inter-broker calls block.
    local handed_over, handover_err
    local function hand_over()
        handed_over = false
        local leo, lerr = peer:leo(topic_name, partition_id)
        if leo ~= copied_leo then
            handover_err = lerr or string.format(
                "dest log ends at %d, expected %d", leo, copied_leo)
            return
        end
        local to, to_leo = self:_copy_range(peer, topic_name, partition,
            copied_to, copied_leo, true)
        if not to then handover_err = to_leo; return end
        copied_to, copied_leo = to, to_leo
        handed_over = true

        self:_push_offsets(peer, topic_name, partition_id, dest_id, from)

        -- Also with consensus on, where dest will learn it from the log: until
        -- then it would refuse the produces this broker forwards.
        local cok, coerr = peer:set_owner(topic_name, partition_id, dest_id)
        if not cok then
            log:warn("dest %s did not confirm ownership of %s/partition-%d: %s",
                dest_id, topic_name, partition_id, tostring(coerr))
        end
    end

    if self.raft_commit then
        self.assignments:on_handover(topic_name, partition_id, dest_id, function()
            hand_over()
            if not handed_over then
                log:error("handover of %s/partition-%d to %s: %s",
                    topic_name, partition_id, dest_id, tostring(handover_err))
            end
        end)
        local fok, ferr, index = self.raft_commit(topic_name, partition_id, dest_id)
        if not fok and handed_over == nil then
            -- With an index the entry is in the log and may still commit, so
            -- the handover stays armed.
            if not index then
                self.assignments:cancel_handover(topic_name, partition_id, dest_id)
            end
            stop()
            return nil, ferr
        end
    else
        local fok, ferr = self.assignments:set_owner(topic_name, partition_id, dest_id)
        if not fok then stop(); return nil, ferr end
        hand_over()
    end
    stop()

    if not handed_over then
        local rok, rerr = self:_set_owner(topic_name, partition_id, self.self_id)
        if not rok then
            log:error("%s/partition-%d: could not take ownership back from %s: %s",
                topic_name, partition_id, dest_id, tostring(rerr))
        end
        return nil, string.format("tail drain failed (%s): %s",
            rok and "ownership rolled back" or "ownership NOT rolled back",
            tostring(handover_err))
    end

    metrics.inc("moonmq_reassign_partitions_total", 1, { dest = dest_id })
    metrics.inc("moonmq_reassign_bytes_total", copied_to - from, { dest = dest_id })
    log:info("moved %s/partition-%d -> %s (%d bytes)",
        topic_name, partition_id, dest_id, copied_to - from)
    return true
end

-- Runs every local action it can and reports the first error. Stopping there
-- instead would let one refused partition, which every later plan proposes
-- again, block all balancing for good.
function Reassigner:execute(actions)
    local skipped, unusable, first_err = {}, {}, nil
    for _, action in ipairs(actions) do
        local dest = action.dest_broker_id
        if action.src_broker_id ~= self.self_id then
            skipped[#skipped + 1] = action
            log:warn("skipping non-local action: %s", action:pretty())
        elseif unusable[dest] then
            -- Each attempt blocks the reactor for the peer timeout.
            skipped[#skipped + 1] = action
            log:warn("skipping %s: an earlier move to %s failed", action:pretty(), dest)
        else
            local ok, err, scope = self:_move(
                action.src_topic.name, action.src_partition, dest)
            if not ok then
                log:error("%s failed: %s", action:pretty(), tostring(err))
                first_err = first_err or err
                if scope ~= "partition" then unusable[dest] = true end
            elseif action.action_type == ActionType.SWAP then
                log:warn("SWAP executed as one-way MOVE (counterpart is on %s): %s",
                    dest, action:pretty())
            end
        end
    end
    if first_err then return nil, first_err, skipped end
    return true, nil, skipped
end

return Reassigner
