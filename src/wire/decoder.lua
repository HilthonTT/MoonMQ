local headers_m = require("src.record.headers")
local C         = require("src.wire.constants")

local M = {}

local CORREL_ID_LEN = C.CORREL_ID_LEN

local function parse_frame(body)
    if type(body) ~= "string" or #body < 1 + CORREL_ID_LEN then
        return nil, nil, nil, "frame shorter than header"
    end
    local op = string.unpack(">B", body, 1)
    local correl = body:sub(2, 1 + CORREL_ID_LEN)
    local payload = body:sub(2 + CORREL_ID_LEN)
    return op, correl, payload, nil
end
M.parse_frame = parse_frame

local function decode_trailing_headers(payload, pos)
    if not pos or pos > #payload then return nil, nil end
    local list, err = headers_m.decode(payload, pos)
    if not list then return nil, err end
    return list, nil
end

local MAX_STRING_LEN = 64 * 1024

local function decode_string(buf, pos, max_len)
    if #buf - pos + 1 < 4 then
        return nil, nil, "truncated string length"
    end
    local len, next_pos = string.unpack(">I4", buf, pos)

    local cap = max_len or MAX_STRING_LEN
    if len > cap then
        return nil, nil, string.format(
            "string field too long (%d > %d)", len, cap)
    end
    if len > #buf - next_pos + 1 then
        return nil, nil, "truncated string body"
    end
    return buf:sub(next_pos, next_pos + len - 1), next_pos + len, nil
end
M.decode_string = decode_string
M.MAX_STRING_LEN = MAX_STRING_LEN

local MAX_TOPIC_NAME    = 249
local MAX_GROUP_ID      = 256
local MAX_MEMBER_ID     = 256
local MAX_CLIENT_NAME   = 128
local MAX_CLIENT_VERSION = 64
local MAX_USERNAME      = 256
local MAX_PASSWORD      = 1024
local MAX_PARTITIONS = 1024
M.MAX_PARTITIONS = MAX_PARTITIONS
local MAX_GROUP_TOPICS  = 256
local MAX_PRODUCER_NAME = 256
local MAX_NACK_REASON   = 1024
M.MAX_TOPIC_NAME = MAX_TOPIC_NAME
M.MAX_GROUP_ID   = MAX_GROUP_ID
M.MAX_MEMBER_ID  = MAX_MEMBER_ID
M.MAX_GROUP_TOPICS = MAX_GROUP_TOPICS
M.MAX_PRODUCER_NAME = MAX_PRODUCER_NAME
M.MAX_NACK_REASON   = MAX_NACK_REASON

function M.decode_hello(payload)
    if #payload < 4 then return nil, "short hello" end
    return { version = string.unpack(">I4", payload, 1) }, nil
end

function M.decode_auth(payload)
    local user, p, err = decode_string(payload, 1, MAX_USERNAME)
    if not user then return nil, err end
    local pass, _, perr = decode_string(payload, p, MAX_PASSWORD)
    if not pass then return nil, perr end
    return { username = user, password = pass }, nil
end

local MAX_SASL_MESSAGE = 4096
local MAX_MECHANISM    = 64
M.MAX_SASL_MESSAGE = MAX_SASL_MESSAGE

function M.decode_auth_scram(payload)
    local mechanism, p, err = decode_string(payload, 1, MAX_MECHANISM)
    if not mechanism then return nil, err end
    local message, _, merr = decode_string(payload, p, MAX_SASL_MESSAGE)
    if not message then return nil, merr end
    return { mechanism = mechanism, message = message }, nil
end

function M.decode_auth_challenge(payload)
    local message, _, err = decode_string(payload, 1, MAX_SASL_MESSAGE)
    if not message then return nil, err end
    return { message = message }, nil
end

function M.decode_auth_scram_final(payload)
    local message, _, err = decode_string(payload, 1, MAX_SASL_MESSAGE)
    if not message then return nil, err end
    return { message = message }, nil
end

function M.decode_auth_ok(payload)
    if not payload or #payload == 0 then return { message = "" }, nil end
    local message, _, err = decode_string(payload, 1, MAX_SASL_MESSAGE)
    if not message then return nil, err end
    return { message = message }, nil
end

function M.decode_produce(payload)
    if #payload < 1 then return nil, "short produce header" end
    local codec = string.unpack(">B", payload, 1)
    local topic, p, err = decode_string(payload, 2, MAX_TOPIC_NAME)
    if not topic then return nil, err end
    local key, p2, kerr = decode_string(payload, p)
    if not key then return nil, kerr end
    local value, p3, verr = decode_string(payload, p2)
    if not value then return nil, verr end
    local headers, herr = decode_trailing_headers(payload, p3)
    if herr then return nil, herr end
    return { codec = codec, topic = topic, key = key, value = value, headers = headers }, nil
end

function M.decode_record(payload)
    local topic, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, err end
    if #payload - p + 1 < 20 then return nil, "short record" end
    local partition, offset, timestamp, p2 = string.unpack(">I4I8I8", payload, p)
    local key, p3, kerr = decode_string(payload, p2)
    if not key then return nil, kerr end
    local value, p4, verr = decode_string(payload, p3)
    if not value then return nil, verr end
    local headers, herr = decode_trailing_headers(payload, p4)
    if herr then return nil, herr end
    return {
        topic     = topic,
        partition = partition,
        offset    = offset,
        timestamp = timestamp,
        key       = key,
        value     = value,
        headers   = headers or {},
    }, nil
end

function M.decode_subscribe(payload)
    local topic, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, err end
    local group, p2, gerr = decode_string(payload, p, MAX_GROUP_ID)
    if not group then return nil, gerr end
    local isolation = C.ISOLATION_READ_UNCOMMITTED
    if p2 and #payload - p2 + 1 >= 1 then
        isolation = string.unpack(">B", payload, p2)
    end
    return { topic = topic, group_id = group, isolation = isolation }, nil
end

function M.decode_fetch(payload)
    local topic, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, err end
    local group, p2, gerr = decode_string(payload, p, MAX_GROUP_ID)
    if not group then return nil, gerr end
    if #payload - p2 + 1 < 4 then return nil, "short fetch" end
    local max_records, p3 = string.unpack(">I4", payload, p2)
    local isolation = C.ISOLATION_READ_UNCOMMITTED
    local flags     = 0
    if #payload - p3 + 1 >= 1 then
        local iso, p4 = string.unpack(">B", payload, p3)
        isolation = iso
        if #payload - p4 + 1 >= 1 then
            flags = string.unpack(">B", payload, p4)
        end
    end
    return {
        topic       = topic,
        group_id    = group,
        max_records = max_records,
        isolation   = isolation,
        flags       = flags,
        batched     = (flags & C.FETCH_FLAG_BATCHED) ~= 0,
        headers     = (flags & C.FETCH_FLAG_HEADERS) ~= 0,
    }, nil
end

function M.decode_join_group(payload)
    local group, p, gerr = decode_string(payload, 1, MAX_GROUP_ID)
    if not group then return nil, gerr end
    local member, p2, merr = decode_string(payload, p, MAX_MEMBER_ID)
    if not member then return nil, merr end
    if #payload - p2 + 1 < 4 then return nil, "short join_group topic count" end

    local count, pos = string.unpack(">I4", payload, p2)
    if count > MAX_GROUP_TOPICS then
        return nil, string.format("too many topics (%d > %d)", count, MAX_GROUP_TOPICS)
    end

    local topics = {}
    for i = 1, count do
        local t, np, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
        if not t then return nil, terr end
        topics[i] = t
        pos = np
    end
    return { group_id = group, member_id = member, topics = topics }, nil
end

function M.decode_group_assignment(payload)
    local member, p, merr = decode_string(payload, 1, MAX_MEMBER_ID)
    if not member then return nil, merr end
    if #payload - p + 1 < 4 then return nil, "short assignment topic count" end

    local tcount, pos = string.unpack(">I4", payload, p)
    local assignment = {}
    for _ = 1, tcount do
        local topic, np, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
        if not topic then return nil, terr end
        pos = np

        if #payload - pos + 1 < 4 then return nil, "short assignment partition count" end
        local pcount, pp = string.unpack(">I4", payload, pos)
        pos = pp

        local ids = {}
        for i = 1, pcount do
            if #payload - pos + 1 < 4 then return nil, "short assignment partition id" end
            local id, npp = string.unpack(">I4", payload, pos)
            ids[i] = id
            pos = npp
        end
        assignment[topic] = ids
    end
    return { member_id = member, assignment = assignment }, nil
end

local function decode_group_member_ref(payload)
    local group, p, gerr = decode_string(payload, 1, MAX_GROUP_ID)
    if not group then return nil, gerr end
    local member, _, merr = decode_string(payload, p, MAX_MEMBER_ID)
    if not member then return nil, merr end
    return { group_id = group, member_id = member }, nil
end
M.decode_leave_group     = decode_group_member_ref
M.decode_group_heartbeat = decode_group_member_ref

function M.decode_identify_client(payload)
    local name, p, err = decode_string(payload, 1, MAX_CLIENT_NAME)
    if not name then return nil, err end
    local version, _, verr = decode_string(payload, p, MAX_CLIENT_VERSION)
    if not version then return nil, verr end
    return { name = name, version = version }, nil
end

function M.decode_create_topic(payload)
    local name, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not name then return nil, err end
    if #payload - p + 1 < 4 then return nil, "short create_topic" end
    return { name = name, num_partitions = string.unpack(">I4", payload, p) }, nil
end

function M.decode_create_partitions(payload)
    local name, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not name then return nil, err end
    if #payload - p + 1 < 4 then return nil, "short create_partitions" end
    return { name = name, total = string.unpack(">I4", payload, p) }, nil
end

local function single_name_decoder(field, max_len)
    return function(payload)
        local name, _, err = decode_string(payload, 1, max_len)
        if not name then return nil, err end
        return { [field] = name }, nil
    end
end

M.decode_delete_topic   = single_name_decoder("name", MAX_TOPIC_NAME)
M.decode_describe_topic = single_name_decoder("name", MAX_TOPIC_NAME)
M.decode_describe_group = single_name_decoder("group_id", MAX_GROUP_ID)
M.decode_delete_group   = single_name_decoder("group_id", MAX_GROUP_ID)

local MAX_CONFIG_ENTRIES = 64
M.MAX_CONFIG_ENTRIES = MAX_CONFIG_ENTRIES
local MAX_CONFIG_KEY   = 64
local MAX_CONFIG_VALUE = 256

function M.decode_alter_topic_config(payload)
    local name, p, nerr = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not name then return nil, nerr end
    if #payload - p + 1 < 4 then return nil, "short alter_topic_config count" end

    local count, pos = string.unpack(">I4", payload, p)
    if count > MAX_CONFIG_ENTRIES then
        return nil, string.format(
            "too many config entries (%d > %d)", count, MAX_CONFIG_ENTRIES)
    end

    local config = {}
    for _ = 1, count do
        local key, np, kerr = decode_string(payload, pos, MAX_CONFIG_KEY)
        if not key then return nil, kerr end
        local val, np2, verr = decode_string(payload, np, MAX_CONFIG_VALUE)
        if not val then return nil, verr end
        config[key] = val
        pos = np2
    end

    return { name = name, config = config }, nil
end

function M.decode_topic_description(payload)
    local name, p, nerr = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not name then return nil, nerr end
    if #payload - p + 1 < 8 then return nil, "short topic description" end

    local num_partitions, p2 = string.unpack(">I4", payload, p)
    local count, pos = string.unpack(">I4", payload, p2)
    if count > MAX_CONFIG_ENTRIES then
        return nil, string.format(
            "too many config entries (%d > %d)", count, MAX_CONFIG_ENTRIES)
    end

    local config = {}
    for _ = 1, count do
        local key, np, kerr = decode_string(payload, pos, MAX_CONFIG_KEY)
        if not key then return nil, kerr end
        local val, np2, verr = decode_string(payload, np, MAX_CONFIG_VALUE)
        if not val then return nil, verr end
        config[key] = val
        pos = np2
    end

    return { name = name, num_partitions = num_partitions, config = config }, nil
end

-- The broker does not cap how many groups, members or offsets it reports, so
-- these counts are bounded by what the frame can actually hold.
local function count_fits(count, min_size, payload, pos)
    return count * min_size <= #payload - pos + 1
end

function M.decode_group_list(payload)
    if #payload < 4 then return nil, "short group list" end
    local count, pos = string.unpack(">I4", payload, 1)
    if not count_fits(count, 12, payload, pos) then
        return nil, string.format("group count %d exceeds payload", count)
    end

    local groups = {}
    for i = 1, count do
        local gid, np, gerr = decode_string(payload, pos, MAX_GROUP_ID)
        if not gid then return nil, gerr end
        local state, np2, serr = decode_string(payload, np, MAX_GROUP_ID)
        if not state then return nil, serr end
        if #payload - np2 + 1 < 4 then return nil, "short group list entry" end
        local members, np3 = string.unpack(">I4", payload, np2)
        groups[i] = { group_id = gid, state = state, member_count = members }
        pos = np3
    end
    return groups, nil
end

function M.decode_group_description(payload)
    local gid, p, gerr = decode_string(payload, 1, MAX_GROUP_ID)
    if not gid then return nil, gerr end
    local state, pos, serr = decode_string(payload, p, MAX_GROUP_ID)
    if not state then return nil, serr end

    if #payload - pos + 1 < 4 then return nil, "short group description" end
    local mcount, mp = string.unpack(">I4", payload, pos)
    if not count_fits(mcount, 8, payload, mp) then
        return nil, string.format("member count %d exceeds payload", mcount)
    end
    pos = mp

    local members = {}
    for i = 1, mcount do
        local mid, np, merr = decode_string(payload, pos, MAX_MEMBER_ID)
        if not mid then return nil, merr end
        pos = np

        if #payload - pos + 1 < 4 then return nil, "short member topic count" end
        local tcount, tp = string.unpack(">I4", payload, pos)
        if tcount > MAX_GROUP_TOPICS then
            return nil, string.format("too many topics (%d)", tcount)
        end
        pos = tp

        local assignment = {}
        for _ = 1, tcount do
            local topic, tnp, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
            if not topic then return nil, terr end
            pos = tnp

            if #payload - pos + 1 < 4 then return nil, "short assignment count" end
            local pcount, pp = string.unpack(">I4", payload, pos)
            if pcount > MAX_PARTITIONS then
                return nil, string.format("too many partitions (%d)", pcount)
            end
            pos = pp

            local ids = {}
            for j = 1, pcount do
                if #payload - pos + 1 < 4 then return nil, "short partition id" end
                local id, npp = string.unpack(">I4", payload, pos)
                ids[j] = id
                pos = npp
            end
            assignment[topic] = ids
        end
        members[i] = { member_id = mid, assignment = assignment }
    end

    if #payload - pos + 1 < 4 then return nil, "short offset count" end
    local ocount, op = string.unpack(">I4", payload, pos)
    if not count_fits(ocount, 16, payload, op) then
        return nil, string.format("offset count %d exceeds payload", ocount)
    end
    pos = op

    local offsets = {}
    for i = 1, ocount do
        local topic, np, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
        if not topic then return nil, terr end
        if #payload - np + 1 < 12 then return nil, "short offset entry" end
        local partition, offset, npp = string.unpack(">I4I8", payload, np)
        offsets[i] = { topic = topic, partition = partition, offset = offset }
        pos = npp
    end

    return {
        group_id = gid,
        state    = state,
        members  = members,
        offsets  = offsets,
    }, nil
end

function M.decode_commit(payload)
    local topic, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, err or "truncated commit topic" end

    if #payload - p + 1 < 12 then
        return nil, "short commit"
    end

    local partition, offset = string.unpack(">I4I8", payload, p)
    return { topic = topic, partition = partition, offset = offset }, nil
end

function M.decode_nack(payload)
    local topic, p, err = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, err or "truncated nack topic" end
    if #payload - p + 1 < 12 then
        return nil, "short nack"
    end
    local partition, offset, p2 = string.unpack(">I4I8", payload, p)
    local reason, _, rerr = decode_string(payload, p2, MAX_NACK_REASON)
    if not reason then return nil, rerr end
    return { topic = topic, partition = partition, offset = offset,
             reason = reason }, nil
end

function M.decode_nack_ack(payload)
    if #payload < 3 then return nil, "short nack_ack" end
    local dead, attempts, p = string.unpack(">BI2", payload, 1)
    local dlq_topic, _, err = decode_string(payload, p, MAX_TOPIC_NAME)
    if not dlq_topic then return nil, err end
    return {
        dead_lettered = dead ~= 0,
        attempts      = attempts,
        dlq_topic     = dlq_topic ~= "" and dlq_topic or nil,
    }, nil
end

local MAX_BATCH_RECORDS     = 10000
local MAX_IDEMPOTENT_BATCH  = 1024
M.MAX_BATCH_RECORDS    = MAX_BATCH_RECORDS
M.MAX_IDEMPOTENT_BATCH = MAX_IDEMPOTENT_BATCH

function M.decode_produce_batch(payload)
    if #payload < 2 then return nil, "short produce_batch header" end
    local flags, codec, p = string.unpack(">BB", payload, 1)
    local topic, p2, terr = decode_string(payload, p, MAX_TOPIC_NAME)
    if not topic then return nil, terr end

    local idempotent = (flags & C.BATCH_FLAG_IDEMPOTENT) ~= 0
    local with_headers = (flags & C.BATCH_FLAG_HEADERS) ~= 0
    local pid, base_seq, epoch
    if idempotent then
        if #payload - p2 + 1 < 14 then return nil, "short produce_batch producer header" end
        pid, base_seq, epoch, p2 = string.unpack(">I8I4I2", payload, p2)
    end

    if #payload - p2 + 1 < 4 then return nil, "short produce_batch count" end
    local count, pos = string.unpack(">I4", payload, p2)
    if count == 0 then return nil, "produce_batch with no records" end
    if count > MAX_BATCH_RECORDS then
        return nil, string.format("too many records (%d > %d)", count, MAX_BATCH_RECORDS)
    end
    if count * 8 > #payload - pos + 1 then
        return nil, string.format("produce_batch count %d exceeds payload", count)
    end

    local records = {}
    for i = 1, count do
        local key, np, kerr = decode_string(payload, pos)
        if not key then return nil, kerr end
        local value, np2, verr = decode_string(payload, np)
        if not value then return nil, verr end
        local headers
        if with_headers then
            local hp
            headers, hp = headers_m.decode(payload, np2)
            if not headers then return nil, hp end
            np2 = hp
        end
        records[i] = { key = key, value = value, headers = headers }
        pos = np2
    end

    return {
        flags      = flags,
        idempotent = idempotent,
        codec      = codec,
        topic      = topic,
        pid        = pid,
        base_seq   = base_seq,
        epoch      = epoch,
        records    = records,
    }, nil
end

function M.decode_produce_batch_ack(payload)
    if #payload < 4 then return nil, "short produce_batch_ack" end
    local count, pos = string.unpack(">I4", payload, 1)
    if count > MAX_BATCH_RECORDS then
        return nil, string.format("too many acks (%d > %d)", count, MAX_BATCH_RECORDS)
    end
    if count * 12 > #payload - pos + 1 then
        return nil, "produce_batch_ack count exceeds payload"
    end
    local acks = {}
    for i = 1, count do
        local partition, offset, np = string.unpack(">I4I8", payload, pos)
        acks[i] = { partition = partition, offset = offset }
        pos = np
    end
    if #payload - pos + 1 < 2 then return nil, "short produce_batch_ack status" end
    local code, cp = string.unpack(">I2", payload, pos)
    local message, _, merr = decode_string(payload, cp)
    if not message then return nil, merr end
    return { acks = acks, code = code, message = message }, nil
end

function M.decode_record_batch(payload, with_headers)
    if #payload < 4 then return nil, "short record_batch" end
    local count, pos = string.unpack(">I4", payload, 1)
    if count > MAX_BATCH_RECORDS then
        return nil, string.format("too many records (%d > %d)", count, MAX_BATCH_RECORDS)
    end
    local records = {}
    for i = 1, count do
        local topic, p, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
        if not topic then return nil, terr end
        if #payload - p + 1 < 20 then return nil, "short record_batch entry" end
        local partition, offset, timestamp, p2 = string.unpack(">I4I8I8", payload, p)
        local key, p3, kerr = decode_string(payload, p2)
        if not key then return nil, kerr end
        local value, p4, verr = decode_string(payload, p3)
        if not value then return nil, verr end
        local headers
        if with_headers then
            local hp
            headers, hp = headers_m.decode(payload, p4)
            if not headers then return nil, hp end
            p4 = hp
        end
        records[i] = {
            topic     = topic,
            partition = partition,
            offset    = offset,
            timestamp = timestamp,
            key       = key,
            value     = value,
            headers   = headers,
        }
        pos = p4
    end
    return records, nil
end

local MAX_TXN_OFFSETS = 1024

function M.decode_txn_offset_commit(payload)
    local group, p, gerr = decode_string(payload, 1, MAX_GROUP_ID)
    if not group then return nil, gerr end
    if #payload - p + 1 < 4 then return nil, "short txn_offset_commit count" end
    local count, pos = string.unpack(">I4", payload, p)
    if count > MAX_TXN_OFFSETS then
        return nil, string.format("too many offsets (%d > %d)", count, MAX_TXN_OFFSETS)
    end
    local offsets = {}
    for _ = 1, count do
        local topic, np, terr = decode_string(payload, pos, MAX_TOPIC_NAME)
        if not topic then return nil, terr end
        if #payload - np + 1 < 12 then return nil, "short txn_offset entry" end
        local partition, offset = string.unpack(">I4I8", payload, np)
        offsets[#offsets + 1] =
            { topic = topic, partition = partition, offset = offset }
        pos = np + 12
    end
    return { group = group, offsets = offsets }, nil
end

function M.decode_list_offsets(payload)
    local topic, p, terr = decode_string(payload, 1, MAX_TOPIC_NAME)
    if not topic then return nil, terr end

    local mode = C.LIST_OFFSETS_MODE_BOUNDS
    local timestamp
    if #payload - p + 1 >= 1 then
        local m, p2 = string.unpack(">B", payload, p)
        mode = m
        if mode == C.LIST_OFFSETS_MODE_TIMESTAMP then
            if #payload - p2 + 1 < 8 then
                return nil, "list_offsets: timestamp mode without a timestamp"
            end
            timestamp = string.unpack(">I8", payload, p2)
        elseif mode ~= C.LIST_OFFSETS_MODE_BOUNDS then
            return nil, string.format("list_offsets: unknown mode %d", mode)
        end
    end

    return { topic = topic, mode = mode, timestamp = timestamp }, nil
end

function M.decode_offsets(payload)
    if #payload < 4 then return nil, "short offsets" end
    local count, pos = string.unpack(">I4", payload, 1)
    if count > MAX_PARTITIONS then
        return nil, string.format(
            "too many partitions (%d > %d)", count, MAX_PARTITIONS)
    end

    local ENTRY_SIZE = 37
    local entries = {}
    for i = 1, count do
        if #payload - pos + 1 < ENTRY_SIZE then return nil, "short offsets entry" end
        local partition, earliest, latest, hwm, lso, flags, np =
            string.unpack(">I4I8I8I8I8B", payload, pos)
        entries[i] = {
            partition      = partition,
            earliest       = earliest,
            latest         = latest,
            high_watermark = hwm,
            lso            = lso,
            hwm_exact      = (flags & C.OFFSETS_FLAG_HWM_EXACT) ~= 0,
            lso_known      = (flags & C.OFFSETS_FLAG_LSO_KNOWN) ~= 0,
            leader         = (flags & C.OFFSETS_FLAG_LOCAL) ~= 0,
        }
        pos = np
    end

    if #payload - pos + 1 >= 4 then
        local tcount, tpos = string.unpack(">I4", payload, pos)
        if tcount > MAX_PARTITIONS then
            return nil, string.format(
                "too many for_times entries (%d > %d)", tcount, MAX_PARTITIONS)
        end
        local TIME_ENTRY_SIZE = 13
        local times = {}
        for i = 1, tcount do
            if #payload - tpos + 1 < TIME_ENTRY_SIZE then
                return nil, "short for_times entry"
            end
            local partition, offset, flags, np = string.unpack(">I4I8B", payload, tpos)
            times[i] = {
                partition = partition,
                offset    = offset,
                found     = (flags & C.FOR_TIMES_FLAG_FOUND) ~= 0,
            }
            tpos = np
        end
        entries.for_times = times
    end

    return entries, nil
end

function M.decode_topic_list(payload)
    if #payload < 4 then return nil, "short topic list" end
    local count = string.unpack(">I4", payload, 1)
    local pos = 5
    local names = {}
    for i = 1, count do
        local n, np, derr = decode_string(payload, pos)
        if not n then return nil, derr end
        names[i] = n
        pos = np or pos
    end
    return names, nil
end

function M.decode_error(payload)
    if #payload < 2 then return nil, "short error" end
    local code = string.unpack(">I2", payload, 1)
    local msg, _, merr = decode_string(payload, 3)
    if not msg then return nil, merr end
    return { code = code, message = msg }, nil
end

function M.decode_produce_idempotent(payload)
    if #payload < 15 then return nil, "short produce_idempotent header" end
    local pid, seq, epoch, codec, p = string.unpack(">I8I4I2B", payload, 1)
    local topic, p2, terr = decode_string(payload, p, MAX_TOPIC_NAME)
    if not topic then return nil, terr end
    local key, p3, kerr = decode_string(payload, p2)
    if not key then return nil, kerr end
    local value, p4, verr = decode_string(payload, p3)
    if not value then return nil, verr end
    local headers, herr = decode_trailing_headers(payload, p4)
    if herr then return nil, herr end
    return {
        pid       = pid,
        seq       = seq,
        epoch     = epoch,
        codec     = codec,
        topic     = topic,
        key       = key,
        value     = value,
        headers   = headers,
    }, nil
end

function M.decode_init_producer_id(payload)
    if #payload == 0 then return { producer_name = "" }, nil end
    local name, _, err = M.decode_string(payload, 1, M.MAX_PRODUCER_NAME)
    if not name then return nil, err end
    return { producer_name = name }, nil
end

function M.decode_producer_id(payload)
    if #payload < 10 then return nil, "short producer_id" end
    local pid, epoch = string.unpack(">I8I2", payload, 1)
    return { pid = pid, epoch = epoch }, nil
end

function M.decode_end_txn(payload)
    if #payload < 1 then return nil, "short end_txn" end
    return { commit = string.unpack(">B", payload, 1) ~= 0 }, nil
end

return M
