-- FETCH, SUBSCRIBE, COMMIT and NACK, and the push delivery loop.
local proto      = require("src.wire.protocol")
local Connection = require("src.server.connection")
local uuid       = require("src.core.uuid")
local consumer_m = require("src.broker.consumer")
local metrics    = require("src.metrics")
local acl_m      = require("src.security.acl")
local quota_m    = require("src.security.quota")
local log        = require("src.log.logger").get("server")
local push_log   = require("src.log.logger").get("push")
local headers_m  = require("src.record.headers")
local common     = require("src.server.handlers.common")

local fail             = common.fail
local internal_error   = common.internal_error
local decode           = common.decode
local permitted        = common.permitted
local authorize        = common.authorize
local charge           = common.charge
local meter_delivery   = common.meter_delivery
local delivery_allowed = common.delivery_allowed
local bad_position     = common.bad_position

local M = {}

local function ensure_consumer(conn, broker, group_id, isolation)
    local iso = (isolation == proto.ISOLATION_READ_COMMITTED)
        and "read_committed" or "read_uncommitted"
    if conn.consumer then
        if conn.consumer.group_id ~= group_id then
            return nil, string.format("group_id mismatch (already in group %s)",
                conn.consumer.group_id)
        end
        if conn.consumer.isolation ~= iso then
            return nil, string.format("isolation mismatch (connection is %s)",
                conn.consumer.isolation)
        end
        return conn.consumer
    end
    conn.consumer = consumer_m.Consumer.new(broker, group_id, { isolation = iso })
    return conn.consumer
end

local function prune_revoked(conn)
    local consumer = conn.consumer
    if not consumer then return end
    local revoked
    for topic in pairs(consumer.offsets) do
        if not permitted(conn, acl_m.RES_TOPIC, topic, acl_m.OP_READ) then
            revoked = revoked or {}
            revoked[#revoked + 1] = topic
        end
    end
    if not revoked then return end
    for _, topic in ipairs(revoked) do
        consumer:unsubscribe(topic)
        conn.subscriptions[topic] = nil
        log:warn("conn=%s user=%s read on topic %q no longer permitted; unsubscribed",
            conn.id_short, conn.username or "?", topic)
    end
end
M.prune_revoked = prune_revoked

function M.revoked_read(conn)
    local topics = {}
    for topic in pairs(conn.subscriptions or {}) do topics[topic] = true end
    if conn.consumer then
        for topic in pairs(conn.consumer.offsets) do topics[topic] = true end
    end
    local sorted = {}
    for topic in pairs(topics) do sorted[#sorted + 1] = topic end
    table.sort(sorted)
    for _, topic in ipairs(sorted) do
        if not permitted(conn, acl_m.RES_TOPIC, topic, acl_m.OP_READ) then
            return string.format("topic %q", topic)
        end
    end
    local group = (conn.consumer and conn.consumer.group_id) or conn.group_id
    if group and not permitted(conn, acl_m.RES_GROUP, group, acl_m.OP_READ) then
        return string.format("group %q", group)
    end
    return nil
end

local DEFAULT_MAX_FETCH_RECORDS = 1000

-- The reference client refuses larger frames, and a batched reply is one frame.
local MAX_REPLY_BYTES = 16 * 1024 * 1024
local RECORD_OVERHEAD = 64

-- How many of `records` one reply may carry. Past max_pending_bytes the
-- connection is closed, and the same fetch would close the next one too, so
-- the group could never get past a run of large records. Always at least one.
local function reply_limit(server, conn, records, limit)
    local budget = math.min(server.max_pending_bytes or MAX_REPLY_BYTES, MAX_REPLY_BYTES)
        - (conn.pending_bytes or 0)
    local total = RECORD_OVERHEAD
    for i = 1, limit do
        local r = records[i]
        total = total + RECORD_OVERHEAD + #r.topic + #r.key + #r.value
            + headers_m.size(r.headers) + 6 * #(r.headers or {})
        if total > budget and i > 1 then return i - 1 end
    end
    return limit
end

local function subscriber_loop(server, conn)
    while conn.state ~= Connection.STATE_CLOSED do
        server.coordinator:apply_assignment(conn)
        prune_revoked(conn)
        local records, err = conn.consumer:poll({ max_records = server.push_batch })
        if err then
            return "poll: " .. tostring(err)
        end
        if records and #records > 0 then
            local consumer = conn.consumer
            local advanced, order = {}, {}
            for i = 1, #records do
                local r = records[i]
                local by_topic = advanced[r.topic]
                if not by_topic then
                    by_topic = {}
                    advanced[r.topic] = by_topic
                end
                if by_topic[r.partition] == nil then
                    local pos = consumer.offsets[r.topic]
                        and consumer.offsets[r.topic][r.partition]
                    if pos then
                        by_topic[r.partition] = pos
                        order[#order + 1] = { r.topic, r.partition, pos }
                    end
                end
            end

            local wait = meter_delivery(server, conn, records, #records)
            if wait > 0 then
                server.reactor:sleep(wait)
                if conn.state == Connection.STATE_CLOSED then return end
            end

            for i = 1, #records do
                if conn.state == Connection.STATE_CLOSED then return end
                local r = records[i]
                local frame = proto.encode_record(uuid.ZERO,
                    r.topic, r.partition, r.offset, r.timestamp, r.key, r.value, r.headers)
                if conn.pending_bytes > 0
                    and conn.pending_bytes + #frame > server.max_pending_bytes then
                    if not conn:wait_flushed() then return end
                end
                if not conn:send(frame) then return end
                metrics.inc("moonmq_fetch_records_total", 1, { topic = r.topic })
                server.broker.traffic:add_out(r.topic, r.partition, #r.key + #r.value)
            end

            if not conn:wait_flushed() then return end

            for _, entry in ipairs(order) do
                local cok, cerr = consumer:commit_offset(entry[1], entry[2], entry[3])
                if not cok then
                    return "commit: " .. tostring(cerr)
                end
            end
        else
            server.reactor:sleep(server.push_interval)
        end
    end
    return nil
end

-- A push loop that stops leaves nothing for the client to notice: no reply is
-- due, and heartbeats keep the connection alive. Close it so the client
-- reconnects and resumes from the last committed offset.
local function run_subscriber(server, conn)
    local ok, err = pcall(subscriber_loop, server, conn)
    conn.subscriber_co = nil
    if conn.state == Connection.STATE_CLOSED or (ok and err == nil) then return end
    push_log:error("conn=%s subscription stopped: %s", conn.id_short, tostring(err))
    conn:close(Connection.REASON_SUBSCRIPTION_FAILED, proto.ERR_INTERNAL,
        "subscription failed: internal broker error (details in the broker log)")
end

function M.subscribe(server, conn, correl, payload)
    local s = decode(conn, correl, proto.decode_subscribe, payload)
    if not s then return end
    if conn.mode == "pull" then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "connection already in pull mode (used FETCH)")
    end

    if not authorize(conn, correl, acl_m.RES_TOPIC, s.topic, acl_m.OP_READ) then return end
    if not authorize(conn, correl, acl_m.RES_GROUP, s.group_id, acl_m.OP_READ) then return end
    if not charge(server, conn, correl, s.topic, quota_m.DIM_REQUESTS, 1) then return end

    local consumer, cerr = ensure_consumer(conn, server.broker, s.group_id, s.isolation)
    if not consumer then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL, cerr)
    end
    local sok, serr = consumer:subscribe(s.topic)
    if not sok then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, serr or "subscribe failed")
    end
    conn.subscriptions[s.topic] = true
    conn.mode = "push"
    consumer.auto_commit = false
    conn:send(proto.encode_ok(correl))

    if not conn.subscriber_co then
        conn.subscriber_co = server.reactor:spawn(function()
            run_subscriber(server, conn)
        end)
    end
end

function M.fetch(server, conn, correl, payload)
    local f = decode(conn, correl, proto.decode_fetch, payload)
    if not f then return end
    if conn.mode == "push" then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "connection already in push mode (used SUBSCRIBE)")
    end

    if not authorize(conn, correl, acl_m.RES_TOPIC, f.topic, acl_m.OP_READ) then return end
    if not authorize(conn, correl, acl_m.RES_GROUP, f.group_id, acl_m.OP_READ) then return end
    if not charge(server, conn, correl, f.topic, quota_m.DIM_REQUESTS, 1) then return end
    if not delivery_allowed(server, conn, correl, f.topic) then return end

    local consumer, cerr = ensure_consumer(conn, server.broker, f.group_id, f.isolation)
    if not consumer then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL, cerr)
    end
    if not conn.subscriptions[f.topic] then
        local sok, sberr = consumer:subscribe(f.topic)
        if not sok then
            return fail(conn, correl, proto.ERR_TOPIC_MISSING, sberr or "subscribe failed")
        end
        conn.subscriptions[f.topic] = true
    end
    conn.mode = "pull"
    consumer.auto_commit = false

    server.coordinator:apply_assignment(conn)
    prune_revoked(conn)

    local max_records = math.min(f.max_records,
        server.max_fetch_records or DEFAULT_MAX_FETCH_RECORDS)
    local records, perr = consumer:poll({ max_records = max_records })
    if perr then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "fetch", perr))
    end
    if records then
        local limit = reply_limit(server, conn, records,
            math.min(#records, max_records))

        for i = #records, limit + 1, -1 do
            local r = records[i]
            consumer.offsets[r.topic][r.partition] = r.offset
        end

        local delivered = limit
        if f.batched then
            local batch = {}
            for i = 1, limit do batch[i] = records[i] end
            if limit > 0
                and not conn:send(proto.encode_record_batch(correl, batch, f.headers)) then
                for i = limit, 1, -1 do
                    local r = records[i]
                    consumer.offsets[r.topic][r.partition] = r.offset
                end
                return
            end
            for i = 1, limit do
                local r = records[i]
                server.broker.traffic:add_out(r.topic, r.partition, #r.key + #r.value)
            end
        else
            for i = 1, limit do
                local r = records[i]
                local frame = proto.encode_record(correl,
                    r.topic, r.partition, r.offset, r.timestamp, r.key, r.value, r.headers)
                if not conn:send(frame) then
                    for j = limit, i, -1 do
                        local rr = records[j]
                        consumer.offsets[rr.topic][rr.partition] = rr.offset
                    end
                    delivered = i - 1
                    break
                end
                server.broker.traffic:add_out(r.topic, r.partition, #r.key + #r.value)
            end
        end

        local advanced, order = {}, {}
        for i = 1, delivered do
            local r = records[i]
            local by_topic = advanced[r.topic]
            if not by_topic then
                by_topic = {}
                advanced[r.topic] = by_topic
            end
            if by_topic[r.partition] == nil then
                order[#order + 1] = { topic = r.topic, partition = r.partition }
            end
            by_topic[r.partition] = consumer.offsets[r.topic][r.partition]
        end
        for _, k in ipairs(order) do
            local cok, commit_err = consumer:commit_offset(
                k.topic, k.partition, advanced[k.topic][k.partition])
            if not cok then
                log:error("conn=%s fetch commit %s/partition-%d: %s",
                    conn.id_short, k.topic, k.partition, commit_err)
            end
        end

        if delivered > 0 then
            metrics.inc("moonmq_fetch_records_total", delivered, { topic = f.topic })
            meter_delivery(server, conn, records, delivered)
        end
    end
    conn:send(proto.encode_ok(correl))
end

function M.commit(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_commit, payload)
    if not c then return end
    if not conn.consumer then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "commit requires prior subscribe/fetch")
    end
    if not authorize(conn, correl, acl_m.RES_TOPIC, c.topic, acl_m.OP_READ) then return end
    if not authorize(conn, correl, acl_m.RES_GROUP, conn.consumer.group_id,
                     acl_m.OP_READ) then return end
    if not charge(server, conn, correl, c.topic, quota_m.DIM_REQUESTS, 1) then return end
    local bad, perr = bad_position(server, c.topic, c.partition, c.offset)
    if bad then return fail(conn, correl, bad, "%s", perr) end
    if not server.broker:serves_partition(c.topic, c.partition) then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "%s/partition-%d has moved to another broker; commit there", c.topic, c.partition)
    end
    if conn.group_id then
        if not server.coordinator:member_alive(conn.group_id, conn.member_id) then
            return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN,
                "group membership lapsed; rejoin before committing")
        end
    end
    local ok, cerr = conn.consumer:commit_offset(c.topic, c.partition, c.offset)
    if not ok then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "commit", cerr))
    end
    conn:send(proto.encode_ok(correl))
end

function M.nack(server, conn, correl, payload)
    local n = decode(conn, correl, proto.decode_nack, payload)
    if not n then return end
    if not conn.consumer then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL, "nack requires prior subscribe/fetch")
    end
    if not authorize(conn, correl, acl_m.RES_TOPIC, n.topic, acl_m.OP_READ) then return end
    if not authorize(conn, correl, acl_m.RES_GROUP, conn.consumer.group_id,
                     acl_m.OP_READ) then return end
    if not charge(server, conn, correl, n.topic, quota_m.DIM_REQUESTS, 1) then return end
    local bad, perr = bad_position(server, n.topic, n.partition, n.offset)
    if bad then return fail(conn, correl, bad, "%s", perr) end
    if not server.broker:serves_partition(n.topic, n.partition) then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "%s/partition-%d has moved to another broker; nack there", n.topic, n.partition)
    end
    if conn.group_id then
        if not server.coordinator:member_alive(conn.group_id, conn.member_id) then
            return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN,
                "group membership lapsed; rejoin before nacking")
        end
    end

    local group = conn.consumer.group_id
    local res, nerr, ncode = server.broker.dlq:record_failure(
        group, n.topic, n.partition, n.offset, n.reason, {
            max_topics = server.max_topics,
            may_create = function(dlq_name)
                return permitted(conn, acl_m.RES_TOPIC, dlq_name, acl_m.OP_CREATE)
                    or permitted(conn, acl_m.RES_CLUSTER, nil, acl_m.OP_CREATE)
            end,
        })
    if not res then
        if ncode == "auth" then
            metrics.inc("moonmq_authz_denied_total", 1,
                { resource = acl_m.RES_TOPIC, operation = acl_m.OP_CREATE })
            log:warn("conn=%s user=%s DENIED %s", conn.id_short,
                conn.username or "?", tostring(nerr))
            return fail(conn, correl, proto.ERR_NOT_AUTHORIZED, "%s", nerr)
        elseif ncode == "limit" then
            return fail(conn, correl, proto.ERR_RATE_LIMITED, "%s", nerr)
        elseif ncode == "forbidden" then
            return fail(conn, correl, proto.ERR_TOPIC_FORBIDDEN, "%s", nerr)
        end
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "nack", nerr))
    end
    metrics.inc("moonmq_nack_total", 1, { topic = n.topic })

    local offsets = conn.consumer.offsets[n.topic]
    local cur = offsets and offsets[n.partition]

    if res.dead_lettered then
        if offsets and (cur == nil or cur < res.next_offset) then
            offsets[n.partition] = res.next_offset
        end
        local cok, cerr = conn.consumer:commit_offset(
            n.topic, n.partition, res.next_offset)
        if not cok then
            log:error("conn=%s nack advance %s/partition-%d: %s",
                conn.id_short, n.topic, n.partition, cerr)
        end
        if res.dropped then
            metrics.inc("moonmq_dlq_dropped_total", 1, { topic = n.topic })
        else
            metrics.inc("moonmq_dlq_records_total", 1, { topic = n.topic })
        end
        conn:send(proto.encode_nack_ack(correl, true, res.attempts, res.dlq_topic))
        return
    end

    if offsets and (cur == nil or cur > n.offset) then
        offsets[n.partition] = n.offset
    end
    local cok, cerr = conn.consumer:commit_offset(n.topic, n.partition, n.offset)
    if not cok then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "nack rewind", cerr))
    end
    conn:send(proto.encode_nack_ack(correl, false, res.attempts, nil))
end

return M
