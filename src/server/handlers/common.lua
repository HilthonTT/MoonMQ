-- Shared by every opcode handler: error replies, payload decoding, the ACL and
-- quota gates, and the message builder.
local proto       = require("src.wire.protocol")
local Connection  = require("src.server.connection")
local broker_m    = require("src.broker")
local msg_m       = require("src.record.message")
local compression = require("src.record.compression")
local headers_m   = require("src.record.headers")
local metrics     = require("src.metrics")
local acl_m       = require("src.security.acl")
local quota_m     = require("src.security.quota")
local log         = require("src.log.logger").get("server")

local M = {}

local function fail(conn, correl, code, fmt, ...)
    local message = select("#", ...) > 0 and string.format(fmt, ...) or fmt
    conn:send(proto.encode_error(correl, code, message))
    return false
end

local function write_err_code(err)
    return err:find("does not exist", 1, true)
        and proto.ERR_TOPIC_MISSING or proto.ERR_INTERNAL
end

local STORAGE_ERROR_MARKERS = {
    "failed to write message",
    "failed to sync partition",
    "failed to persist",
    "failed to create partition",
    "failed to remove",
    "failed to append",
}

local function internal_error(conn, what, err)
    log:error("conn=%s %s: %s", conn.id_short, what, tostring(err))
    return what .. " failed: internal broker error (details in the broker log)"
end

local function client_write_error(conn, what, err)
    err = tostring(err)
    for _, marker in ipairs(STORAGE_ERROR_MARKERS) do
        if err:find(marker, 1, true) then
            return internal_error(conn, what, err)
        end
    end
    return err
end

local function fail_write(conn, correl, what, err)
    return fail(conn, correl, write_err_code(err), "%s",
        client_write_error(conn, what, err))
end

local function decode(conn, correl, decoder, payload)
    local value, err = decoder(payload)
    if value then return value end
    fail(conn, correl, proto.ERR_BAD_FRAME, err)
    return nil
end

local function decode_or_close(conn, decoder, payload)
    local value, err = decoder(payload)
    if value then return value end
    conn:close(Connection.REASON_BAD_FRAME, proto.ERR_BAD_FRAME, err)
    return nil
end

local function internal_topic(resource, name)
    return resource == acl_m.RES_TOPIC and type(name) == "string"
        and broker_m.Broker.is_internal(name)
end

local function permitted(conn, resource, name, operation)
    if internal_topic(resource, name) then return false end
    local principal = conn.principal
    if not principal then return true end
    return principal.acl:authorized(resource, name, operation)
end

local function authorize(conn, correl, resource, name, operation)
    if internal_topic(resource, name) then
        metrics.inc("moonmq_authz_denied_total", 1,
            { resource = resource, operation = operation })
        log:warn("conn=%s user=%s DENIED %s on internal topic %q", conn.id_short,
            conn.username or "?", operation, name)
        fail(conn, correl, proto.ERR_TOPIC_FORBIDDEN,
            "topic %q is internal and not accessible to clients", name)
        return false
    end
    if permitted(conn, resource, name, operation) then return true end

    metrics.inc("moonmq_authz_denied_total", 1,
        { resource = resource, operation = operation })
    log:warn("conn=%s user=%s DENIED %s on %s %q", conn.id_short,
        conn.username or "?", operation, resource, name or "*")
    fail(conn, correl, proto.ERR_NOT_AUTHORIZED,
        "not authorized: %s on %s %q", operation, resource, name or "*")
    return false
end

local function charge(server, conn, correl, topic, dim, amount)
    local quotas = server.quotas
    if not quotas then return true end

    local principal = conn.principal and conn.principal.username or nil
    local ok, retry, scope = quotas:check(principal, topic, dim, amount)
    if ok then return true end

    fail(conn, correl, proto.ERR_RATE_LIMITED,
        "%s quota exceeded on %s; retry in %.2fs", scope, dim, retry or 0)
    return false
end

-- Records and bytes are one charge: a produce refused for its bytes must not
-- have spent the record budget its retry needs.
local function charge_append(server, conn, correl, topic, records, bytes)
    local quotas = server.quotas
    if not quotas then return true end

    local principal = conn.principal and conn.principal.username or nil
    local ok, retry, scope, dim = quotas:check_all(principal, topic, {
        { quota_m.DIM_PRODUCE_RECORDS, records },
        { quota_m.DIM_PRODUCE_BYTES, bytes },
    })
    if ok then return true end

    fail(conn, correl, proto.ERR_RATE_LIMITED,
        "%s quota exceeded on %s; retry in %.2fs", scope, dim, retry or 0)
    return false
end

local function charge_produce(server, conn, correl, topic, records, bytes)
    return charge(server, conn, correl, topic, quota_m.DIM_REQUESTS, 1)
       and charge_append(server, conn, correl, topic, records, bytes)
end

local function record_bytes(records)
    local total = 0
    for i = 1, #records do
        local r = records[i]
        total = total + #r.key + #r.value + headers_m.size(r.headers)
    end
    return total
end

local function meter_delivery(server, conn, records, count)
    if not server.quotas or count <= 0 then return 0 end

    local user = conn.principal and conn.principal.username or nil
    local counts, bytes, order = {}, {}, {}
    for i = 1, count do
        local r = records[i]
        if counts[r.topic] == nil then
            counts[r.topic], bytes[r.topic] = 0, 0
            order[#order + 1] = r.topic
        end
        counts[r.topic] = counts[r.topic] + 1
        bytes[r.topic]  = bytes[r.topic] + #r.key + #r.value + headers_m.size(r.headers)
    end

    local wait = 0
    for _, topic in ipairs(order) do
        wait = math.max(wait, server.quotas:delay(user, topic,
            quota_m.DIM_FETCH_RECORDS, counts[topic]))
        wait = math.max(wait, server.quotas:delay(user, topic,
            quota_m.DIM_FETCH_BYTES, bytes[topic]))
    end
    return wait
end

local function delivery_allowed(server, conn, correl, topic)
    if not server.quotas then return true end

    local user = conn.principal and conn.principal.username or nil
    for _, dim in ipairs({ quota_m.DIM_FETCH_RECORDS, quota_m.DIM_FETCH_BYTES }) do
        local ok, retry, scope = server.quotas:available(user, topic, dim)
        if not ok then
            fail(conn, correl, proto.ERR_RATE_LIMITED,
                "%s quota exceeded on %s; retry in %.2fs", scope, dim, retry or 0)
            return false
        end
    end
    return true
end

local function build_stored_message(codec, key, value, txn, headers)
    codec = codec or msg_m.CODEC_NONE
    local attrs = codec & msg_m.ATTR_CODEC_MASK
    local pid, epoch
    if txn then
        attrs = attrs | msg_m.ATTR_TXN
        pid, epoch = txn.pid, txn.epoch
    end
    if codec == msg_m.CODEC_NONE then
        return msg_m.Message.new(key, value, 0, attrs, pid, epoch, headers)
    end
    if not compression.available(codec) then
        return nil, string.format("compression codec %s unavailable on this broker",
            compression.codec_name(codec))
    end
    local stored, cerr = compression.compress(codec, value)
    if not stored then
        return nil, string.format("compress (%s) failed: %s",
            compression.codec_name(codec), cerr)
    end
    return msg_m.Message.new(key, stored, 0, attrs, pid, epoch, headers)
end

-- Checks a client-supplied position before it is stored. Offsets are u64 on the
-- wire, so one with the top bit set arrives here as a negative integer.
-- Returns nil when it is usable, or an error code and message.
local function bad_position(server, topic_name, partition, offset)
    local topic, terr = server.broker:get_topic(topic_name)
    if not topic then
        return proto.ERR_TOPIC_MISSING, terr or "topic missing"
    end
    if partition < 1 or partition > #topic.partitions then
        return proto.ERR_BAD_FRAME, string.format(
            "partition %d out of range (1..%d)", partition, #topic.partitions)
    end
    if offset < 0 then
        return proto.ERR_BAD_FRAME, "offset out of range"
    end
    return nil
end

local function txn_err_code(code)
    if code == "fenced" then return proto.ERR_PRODUCER_FENCED end
    if code == "state"  then return proto.ERR_INVALID_TXN_STATE end
    return proto.ERR_INTERNAL
end

M.fail                 = fail
M.internal_error       = internal_error
M.client_write_error   = client_write_error
M.fail_write           = fail_write
M.decode               = decode
M.decode_or_close      = decode_or_close
M.permitted            = permitted
M.authorize            = authorize
M.charge               = charge
M.charge_append        = charge_append
M.charge_produce       = charge_produce
M.record_bytes         = record_bytes
M.meter_delivery       = meter_delivery
M.delivery_allowed     = delivery_allowed
M.build_stored_message = build_stored_message
M.txn_err_code         = txn_err_code
M.bad_position         = bad_position

return M
