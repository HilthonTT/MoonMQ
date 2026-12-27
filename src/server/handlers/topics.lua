-- Topic administration and offset listing.
local proto   = require("src.wire.protocol")
local metrics = require("src.metrics")
local acl_m   = require("src.security.acl")
local quota_m = require("src.security.quota")
local util_m  = require("src.core.util")
local log     = require("src.log.logger").get("server")
local common  = require("src.server.handlers.common")

local fail           = common.fail
local internal_error = common.internal_error
local decode         = common.decode
local permitted      = common.permitted
local authorize      = common.authorize
local charge         = common.charge

local M = {}

function M.create_topic(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_create_topic, payload)
    if not c then return end
    if c.num_partitions < 1 or c.num_partitions > 1024 then
        return fail(conn, correl, proto.ERR_BAD_FRAME, "num_partitions out of range (1..1024)")
    end
    if c.name:sub(1, 2) == "__" then
        return fail(conn, correl, proto.ERR_BAD_FRAME,
            "topic names starting with '__' are reserved for internal use")
    end
    if not (permitted(conn, acl_m.RES_TOPIC, c.name, acl_m.OP_CREATE)
            or permitted(conn, acl_m.RES_CLUSTER, nil, acl_m.OP_CREATE)) then
        metrics.inc("moonmq_authz_denied_total", 1,
            { resource = acl_m.RES_TOPIC, operation = acl_m.OP_CREATE })
        log:warn("conn=%s user=%s DENIED create on topic %q",
            conn.id_short, conn.username or "?", c.name)
        return fail(conn, correl, proto.ERR_NOT_AUTHORIZED,
            "not authorized: create on topic %q", c.name)
    end
    if not charge(server, conn, correl, c.name, quota_m.DIM_REQUESTS, 1) then return end
    local valid, verr = util_m.validate_topic_name(c.name)
    if not valid then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s", verr)
    end
    local current = #server.broker:list_topics()
    if current >= server.max_topics then
        return fail(conn, correl, proto.ERR_RATE_LIMITED,
            "topic limit reached (%d)", server.max_topics)
    end
    local tm = server.broker.topic_manager
    if tm then
        if tm.topics[c.name] then
            return fail(conn, correl, proto.ERR_INTERNAL, "topic '%s' already exists", c.name)
        end
        local clash = tm:case_conflict(c.name)
        if clash then
            return fail(conn, correl, proto.ERR_INTERNAL,
                "topic '%s' conflicts with existing topic '%s' (names differ only in case)",
                c.name, clash)
        end
    end
    local _, terr = server.broker:create_topic(c.name, c.num_partitions)
    if terr then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "create topic", terr))
    end
    metrics.set("moonmq_topic_count", current + 1)
    conn:send(proto.encode_ok(correl))
end

function M.list_topics(server, conn, correl, _payload)
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end
    local all = server.broker:list_topics()

    if conn.principal then
        local visible = {}
        for _, name in ipairs(all) do
            if permitted(conn, acl_m.RES_TOPIC, name, acl_m.OP_DESCRIBE) then
                visible[#visible + 1] = name
            end
        end
        all = visible
    end

    table.sort(all)
    if #all > server.max_list_topics then
        local truncated = {}
        for i = 1, server.max_list_topics do truncated[i] = all[i] end
        all = truncated
    end
    conn:send(proto.encode_topic_list(correl, all))
end

function M.list_offsets(server, conn, correl, payload)
    local q = decode(conn, correl, proto.decode_list_offsets, payload)
    if not q then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, q.topic,
                     acl_m.OP_DESCRIBE) then return end
    if not charge(server, conn, correl, q.topic, quota_m.DIM_REQUESTS, 1) then return end

    local topic, terr = server.broker:get_topic(q.topic)
    if not topic then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, terr or "topic missing")
    end

    local replicator = server.replicator
    local txns       = server.broker.transactions

    local entries = {}
    for id, partition in ipairs(topic.partitions) do
        local latest = partition.offset

        local hwm = latest
        if replicator and replicator:enabled() then
            hwm = replicator:high_watermark(q.topic, id)
        end

        local lso
        if txns then lso = txns:lso(q.topic, id) or latest end

        entries[#entries + 1] = {
            partition      = id,
            earliest       = partition:oldest_offset(),
            latest         = latest,
            high_watermark = hwm,
            lso            = lso,
            local_leader   = server.broker:serves_partition(q.topic, id),
        }
    end

    local for_times
    if q.mode == proto.LIST_OFFSETS_MODE_TIMESTAMP then
        for_times = {}
        for i = 1, #entries do
            local e = entries[i]
            local off = topic.partitions[e.partition]:offset_for_timestamp(q.timestamp)
            for_times[i] = {
                partition = e.partition,
                offset    = off or e.latest,
                found     = off ~= nil,
            }
        end
    end

    conn:send(proto.encode_offsets(correl, entries, for_times))
end

function M.delete_topic(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_delete_topic, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, c.name,
                     acl_m.OP_DELETE) then return end
    if not charge(server, conn, correl, c.name, quota_m.DIM_REQUESTS, 1) then return end

    if server.broker.is_internal(c.name) then
        return fail(conn, correl, proto.ERR_TOPIC_FORBIDDEN,
            "cannot delete internal topic '%s'", c.name)
    end
    if not server.broker.topic_manager.topics[c.name] then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, "topic %s does not exist", c.name)
    end

    local ok, derr = server.broker:delete_topic(c.name)
    if not ok then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "delete topic", derr))
    end
    if derr then
        log:warn("delete_topic %s: %s", c.name, derr)
    end

    metrics.set("moonmq_topic_count", #server.broker:list_topics())
    log:info("topic '%s' deleted", c.name)
    conn:send(proto.encode_ok(correl))
end

function M.describe_topic(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_describe_topic, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, c.name,
                     acl_m.OP_DESCRIBE) then return end
    if not charge(server, conn, correl, c.name, quota_m.DIM_REQUESTS, 1) then return end

    local desc, derr = server.broker:describe_topic(c.name)
    if not desc then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, derr or "topic missing")
    end

    conn:send(proto.encode_topic_description(
        correl, desc.name, desc.num_partitions, desc.config))
end

function M.alter_topic_config(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_alter_topic_config, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, c.name,
                     acl_m.OP_ALTER) then return end
    if not charge(server, conn, correl, c.name, quota_m.DIM_REQUESTS, 1) then return end

    if server.broker.is_internal(c.name) then
        return fail(conn, correl, proto.ERR_TOPIC_FORBIDDEN,
            "cannot reconfigure internal topic '%s'", c.name)
    end
    if not server.broker.topic_manager.topics[c.name] then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, "topic %s does not exist", c.name)
    end

    local applied, aerr = server.broker:alter_topic_config(c.name, c.config)
    if not applied then
        return fail(conn, correl, proto.ERR_INVALID_CONFIG, aerr)
    end

    local keys = {}
    for k in pairs(applied) do keys[#keys + 1] = k end
    table.sort(keys)
    if #keys > 0 then
        log:info("topic '%s' config altered: %s", c.name, table.concat(keys, ","))
    end
    conn:send(proto.encode_ok(correl))
end

function M.create_partitions(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_create_partitions, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, c.name,
                     acl_m.OP_ALTER) then return end
    if not charge(server, conn, correl, c.name, quota_m.DIM_REQUESTS, 1) then return end

    if server.broker.is_internal(c.name) then
        return fail(conn, correl, proto.ERR_TOPIC_FORBIDDEN,
            "cannot add partitions to internal topic '%s'", c.name)
    end
    local topic = server.broker.topic_manager.topics[c.name]
    if not topic then
        return fail(conn, correl, proto.ERR_TOPIC_MISSING, "topic %s does not exist", c.name)
    end
    local current = #topic.partitions
    if c.total <= current or c.total > 1024 then
        return fail(conn, correl, proto.ERR_INVALID_PARTITIONS,
            "topic '%s' has %d partition(s); the new count must be in %d..1024, got %d",
            c.name, current, current + 1, c.total)
    end

    local _, aerr = server.broker:add_partitions(c.name, c.total)
    if aerr then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "create partitions", aerr))
    end
    log:info("topic '%s' grown from %d to %d partitions", c.name, current, c.total)
    conn:send(proto.encode_ok(correl))
end

return M
