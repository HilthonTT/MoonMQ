local headers_m = require("src.record.headers")
local C         = require("src.wire.constants")

local M = {}

local CORREL_ID_LEN = C.CORREL_ID_LEN

local function encode_string(s)
    assert(type(s) == "string", "s must be a string")
    return string.pack(">I4", #s) .. s
end
M.encode_string = encode_string

local function encode_frame(op, correl_id, payload)
    assert(type(correl_id) == "string" and #correl_id == CORREL_ID_LEN,
        "correl_id must be a 16-byte string")
    local body = string.pack(">B", op) .. correl_id .. payload
    return string.pack(">I4", #body) .. body
end
M.encode_frame = encode_frame

local function trailing_headers(headers)
    if headers and #headers > 0 then return headers_m.encode(headers) end
    return ""
end

function M.encode_hello(correl_id)
    local payload = string.pack(">I4", C.PROTOCOL_VERSION)
    return encode_frame(C.OP_HELLO, correl_id, payload)
end

function M.encode_welcome(correl_id, proto_version)
    local payload = string.pack(">I4", proto_version)
    return encode_frame(C.OP_WELCOME, correl_id, payload)
end

function M.encode_identify_client(correl_id, name, version)
    local payload = encode_string(name) .. encode_string(version)
    return encode_frame(C.OP_IDENTIFY_CLIENT, correl_id, payload)
end

function M.encode_identify_ack(correl_id, server_name, server_version)
    local payload = encode_string(server_name) .. encode_string(server_version)
    return encode_frame(C.OP_IDENTIFY_ACK, correl_id, payload)
end

function M.encode_heartbeat_req(correl_id)
    return encode_frame(C.OP_HEARTBEAT_REQ, correl_id, "")
end

function M.encode_heartbeat_resp(correl_id)
    return encode_frame(C.OP_HEARTBEAT_RESP, correl_id, "")
end

function M.encode_auth(correl_id, username, password)
    local payload = encode_string(username) .. encode_string(password)
    return encode_frame(C.OP_AUTH, correl_id, payload)
end

function M.encode_auth_ok(correl_id, extra)
    return encode_frame(C.OP_AUTH_OK, correl_id,
        extra and extra ~= "" and encode_string(extra) or "")
end

function M.encode_auth_scram(correl_id, mechanism, client_first)
    local payload = encode_string(mechanism) .. encode_string(client_first)
    return encode_frame(C.OP_AUTH_SCRAM, correl_id, payload)
end

function M.encode_auth_challenge(correl_id, server_first)
    return encode_frame(C.OP_AUTH_CHALLENGE, correl_id, encode_string(server_first))
end

function M.encode_auth_scram_final(correl_id, client_final)
    return encode_frame(C.OP_AUTH_SCRAM_FINAL, correl_id, encode_string(client_final))
end

function M.encode_produce(correl_id, topic, key, value, codec, headers)
    local payload = string.pack(">B", codec or 0)
        .. encode_string(topic) .. encode_string(key) .. encode_string(value)
        .. trailing_headers(headers)
    return encode_frame(C.OP_PRODUCE, correl_id, payload)
end

function M.encode_produce_ack(correl_id, partition, offset)
    local payload = string.pack(">I4I8", partition, offset)
    return encode_frame(C.OP_PRODUCE_ACK, correl_id, payload)
end

function M.encode_produce_batch(correl_id, topic, records, opts)
    assert(type(records) == "table", "records must be a list")
    opts = opts or {}
    local idempotent = opts.pid ~= nil
    local with_headers = false
    for i = 1, #records do
        if records[i].headers and #records[i].headers > 0 then
            with_headers = true
            break
        end
    end

    local flags = (idempotent and C.BATCH_FLAG_IDEMPOTENT or 0)
        | (with_headers and C.BATCH_FLAG_HEADERS or 0)
    local parts = {
        string.pack(">BB", flags, opts.codec or 0),
        encode_string(topic),
    }
    if idempotent then
        parts[#parts + 1] = string.pack(">I8I4I2",
            opts.pid, opts.base_seq or 0, opts.epoch or 0)
    end
    parts[#parts + 1] = string.pack(">I4", #records)
    for i = 1, #records do
        local r = records[i]
        parts[#parts + 1] = encode_string(r.key or "")
        parts[#parts + 1] = encode_string(r.value or "")
        if with_headers then
            parts[#parts + 1] = headers_m.encode(r.headers or headers_m.EMPTY)
        end
    end
    return encode_frame(C.OP_PRODUCE_BATCH, correl_id, table.concat(parts))
end

function M.encode_produce_batch_ack(correl_id, acks, err_code, err_message)
    local parts = { string.pack(">I4", #acks) }
    for i = 1, #acks do
        parts[#parts + 1] = string.pack(">I4I8", acks[i].partition, acks[i].offset)
    end
    parts[#parts + 1] = string.pack(">I2", err_code or 0)
    parts[#parts + 1] = encode_string(err_message or "")
    return encode_frame(C.OP_PRODUCE_BATCH_ACK, correl_id, table.concat(parts))
end

function M.encode_record_batch(correl_id, records, with_headers)
    local parts = { string.pack(">I4", #records) }
    for i = 1, #records do
        local r = records[i]
        parts[#parts + 1] = encode_string(r.topic)
        parts[#parts + 1] = string.pack(">I4I8I8",
            r.partition, r.offset, r.timestamp or 0)
        parts[#parts + 1] = encode_string(r.key or "")
        parts[#parts + 1] = encode_string(r.value or "")
        if with_headers then
            parts[#parts + 1] = headers_m.encode(r.headers or headers_m.EMPTY)
        end
    end
    return encode_frame(C.OP_RECORD_BATCH, correl_id, table.concat(parts))
end

function M.encode_init_producer_id(correl_id, producer_name)
    return encode_frame(C.OP_INIT_PRODUCER_ID, correl_id,
        encode_string(producer_name or ""))
end

function M.encode_producer_id(correl_id, pid, epoch)
    local payload = string.pack(">I8I2", pid, epoch or 0)
    return encode_frame(C.OP_PRODUCER_ID, correl_id, payload)
end

function M.encode_produce_idempotent(correl_id, pid, seq, topic, key, value, epoch, codec,
                                     headers)
    local payload = string.pack(">I8I4I2B", pid, seq, epoch or 0, codec or 0)
        .. encode_string(topic)
        .. encode_string(key)
        .. encode_string(value)
        .. trailing_headers(headers)
    return encode_frame(C.OP_PRODUCE_IDEMPOTENT, correl_id, payload)
end


function M.encode_fetch(correl_id, topic, group_id, max_records, isolation, flags)
    local payload = encode_string(topic) .. encode_string(group_id)
        .. string.pack(">I4", max_records)
        .. string.pack(">B", isolation or C.ISOLATION_READ_UNCOMMITTED)
        .. string.pack(">B", flags or 0)
    return encode_frame(C.OP_FETCH, correl_id, payload)
end

function M.encode_record(correl_id, topic, partition, offset, timestamp, key, value, headers)
    local payload = encode_string(topic)
        .. string.pack(">I4I8I8", partition, offset, timestamp)
        .. encode_string(key)
        .. encode_string(value)
        .. trailing_headers(headers)

    return encode_frame(C.OP_RECORD, correl_id, payload)
end

function M.encode_subscribe(correl_id, topic, group_id, isolation)
    local payload = encode_string(topic) .. encode_string(group_id)
        .. string.pack(">B", isolation or C.ISOLATION_READ_UNCOMMITTED)
    return encode_frame(C.OP_SUBSCRIBE, correl_id, payload)
end

function M.encode_topic_list(correl_id, names)
    local parts = { string.pack(">I4", #names) }
    for i = 1, #names do
        parts[#parts + 1] = encode_string(names[i])
    end
    return encode_frame(C.OP_TOPIC_LIST, correl_id, table.concat(parts))
end

function M.encode_error(correl_id, code, message)
    local payload = string.pack(">I2", code) .. encode_string(message)
    return encode_frame(C.OP_ERROR, correl_id, payload)
end

function M.encode_commit(correl_id, topic, partition, offset)
    local payload = encode_string(topic) .. string.pack(">I4I8", partition, offset)
    return encode_frame(C.OP_COMMIT, correl_id, payload)
end

function M.encode_nack(correl_id, topic, partition, offset, reason)
    local payload = encode_string(topic)
        .. string.pack(">I4I8", partition, offset)
        .. encode_string(reason or "")
    return encode_frame(C.OP_NACK, correl_id, payload)
end

function M.encode_nack_ack(correl_id, dead_lettered, attempts, dlq_topic)
    local payload = string.pack(">BI2", dead_lettered and 1 or 0, attempts)
        .. encode_string(dlq_topic or "")
    return encode_frame(C.OP_NACK_ACK, correl_id, payload)
end

function M.encode_begin_txn(correl_id)
    return encode_frame(C.OP_BEGIN_TXN, correl_id, "")
end

function M.encode_end_txn(correl_id, commit)
    return encode_frame(C.OP_END_TXN, correl_id,
        string.pack(">B", commit and 1 or 0))
end

function M.encode_txn_offset_commit(correl_id, group, offsets)
    local parts = { encode_string(group), string.pack(">I4", #offsets) }
    for i = 1, #offsets do
        local o = offsets[i]
        parts[#parts + 1] = encode_string(o.topic)
        parts[#parts + 1] = string.pack(">I4I8", o.partition, o.offset)
    end
    return encode_frame(C.OP_TXN_OFFSET_COMMIT, correl_id, table.concat(parts))
end

function M.encode_create_topic(correl_id, name, num_partitions)
    local payload = encode_string(name) .. string.pack(">I4", num_partitions)
    return encode_frame(C.OP_CREATE_TOPIC, correl_id, payload)
end

function M.encode_list_topics(correl_id)
    return encode_frame(C.OP_LIST_TOPICS, correl_id, "")
end

function M.encode_list_offsets(correl_id, topic, timestamp_ms)
    local payload = encode_string(topic)
    if timestamp_ms ~= nil then
        assert(math.type(timestamp_ms) == "integer" and timestamp_ms >= 0,
            "timestamp_ms must be a non-negative integer")
        payload = payload ..
            string.pack(">BI8", C.LIST_OFFSETS_MODE_TIMESTAMP, timestamp_ms)
    end
    return encode_frame(C.OP_LIST_OFFSETS, correl_id, payload)
end

function M.encode_offsets(correl_id, entries, for_times)
    assert(type(entries) == "table", "entries must be a list")

    local parts = { string.pack(">I4", #entries) }
    for i = 1, #entries do
        local e = entries[i]
        local flags = 0
        local hwm, lso = e.high_watermark, e.lso
        if hwm then flags = flags | C.OFFSETS_FLAG_HWM_EXACT else hwm = e.latest end
        if lso then flags = flags | C.OFFSETS_FLAG_LSO_KNOWN else lso = e.latest end
        if e.local_leader then flags = flags | C.OFFSETS_FLAG_LOCAL end
        parts[#parts + 1] = string.pack(">I4I8I8I8I8B",
            e.partition, e.earliest, e.latest, hwm, lso, flags)
    end

    if for_times then
        parts[#parts + 1] = string.pack(">I4", #for_times)
        for i = 1, #for_times do
            local t = for_times[i]
            parts[#parts + 1] = string.pack(">I4I8B", t.partition, t.offset,
                t.found and C.FOR_TIMES_FLAG_FOUND or 0)
        end
    end

    return encode_frame(C.OP_OFFSETS, correl_id, table.concat(parts))
end

function M.encode_delete_topic(correl_id, name)
    return encode_frame(C.OP_DELETE_TOPIC, correl_id, encode_string(name))
end

function M.encode_describe_topic(correl_id, name)
    return encode_frame(C.OP_DESCRIBE_TOPIC, correl_id, encode_string(name))
end

function M.encode_topic_description(correl_id, name, num_partitions, config)
    local keys = {}
    for k in pairs(config) do keys[#keys + 1] = k end
    table.sort(keys)

    local parts = {
        encode_string(name),
        string.pack(">I4", num_partitions),
        string.pack(">I4", #keys),
    }
    for _, k in ipairs(keys) do
        parts[#parts + 1] = encode_string(k)
        parts[#parts + 1] = encode_string(tostring(config[k]))
    end
    return encode_frame(C.OP_TOPIC_DESCRIPTION, correl_id, table.concat(parts))
end

function M.encode_alter_topic_config(correl_id, name, config)
    local keys = {}
    for k in pairs(config) do keys[#keys + 1] = k end
    table.sort(keys)

    local parts = { encode_string(name), string.pack(">I4", #keys) }
    for _, k in ipairs(keys) do
        parts[#parts + 1] = encode_string(k)
        parts[#parts + 1] = encode_string(tostring(config[k]))
    end
    return encode_frame(C.OP_ALTER_TOPIC_CONFIG, correl_id, table.concat(parts))
end

function M.encode_create_partitions(correl_id, name, total)
    local payload = encode_string(name) .. string.pack(">I4", total)
    return encode_frame(C.OP_CREATE_PARTITIONS, correl_id, payload)
end

function M.encode_list_groups(correl_id)
    return encode_frame(C.OP_LIST_GROUPS, correl_id, "")
end

function M.encode_group_list(correl_id, groups)
    local parts = { string.pack(">I4", #groups) }
    for i = 1, #groups do
        local g = groups[i]
        parts[#parts + 1] = encode_string(g.group_id)
        parts[#parts + 1] = encode_string(g.state)
        parts[#parts + 1] = string.pack(">I4", g.member_count)
    end
    return encode_frame(C.OP_GROUP_LIST, correl_id, table.concat(parts))
end

function M.encode_describe_group(correl_id, group_id)
    return encode_frame(C.OP_DESCRIBE_GROUP, correl_id, encode_string(group_id))
end

function M.encode_group_description(correl_id, desc)
    local parts = { encode_string(desc.group_id), encode_string(desc.state) }

    local members = desc.members or {}
    parts[#parts + 1] = string.pack(">I4", #members)
    for i = 1, #members do
        local m = members[i]
        parts[#parts + 1] = encode_string(m.member_id)

        local topics = {}
        for t in pairs(m.assignment or {}) do topics[#topics + 1] = t end
        table.sort(topics)

        parts[#parts + 1] = string.pack(">I4", #topics)
        for _, topic in ipairs(topics) do
            local ids = m.assignment[topic]
            parts[#parts + 1] = encode_string(topic)
            parts[#parts + 1] = string.pack(">I4", #ids)
            for j = 1, #ids do
                parts[#parts + 1] = string.pack(">I4", ids[j])
            end
        end
    end

    local offsets = desc.offsets or {}
    parts[#parts + 1] = string.pack(">I4", #offsets)
    for i = 1, #offsets do
        local o = offsets[i]
        parts[#parts + 1] = encode_string(o.topic)
        parts[#parts + 1] = string.pack(">I4I8", o.partition, o.offset)
    end

    return encode_frame(C.OP_GROUP_DESCRIPTION, correl_id, table.concat(parts))
end

function M.encode_delete_group(correl_id, group_id)
    return encode_frame(C.OP_DELETE_GROUP, correl_id, encode_string(group_id))
end

function M.encode_join_group(correl_id, group_id, member_id, topics)
    local parts = {
        encode_string(group_id),
        encode_string(member_id),
        string.pack(">I4", #topics),
    }
    for i = 1, #topics do
        parts[#parts + 1] = encode_string(topics[i])
    end
    return encode_frame(C.OP_JOIN_GROUP, correl_id, table.concat(parts))
end

function M.encode_group_assignment(correl_id, member_id, assignment)
    local topics = {}
    for topic in pairs(assignment) do topics[#topics + 1] = topic end
    table.sort(topics)

    local parts = { encode_string(member_id), string.pack(">I4", #topics) }
    for _, topic in ipairs(topics) do
        local ids = assignment[topic]
        parts[#parts + 1] = encode_string(topic)
        parts[#parts + 1] = string.pack(">I4", #ids)
        for i = 1, #ids do
            parts[#parts + 1] = string.pack(">I4", ids[i])
        end
    end
    return encode_frame(C.OP_GROUP_ASSIGNMENT, correl_id, table.concat(parts))
end

function M.encode_leave_group(correl_id, group_id, member_id)
    return encode_frame(C.OP_LEAVE_GROUP, correl_id,
        encode_string(group_id) .. encode_string(member_id))
end

function M.encode_group_heartbeat(correl_id, group_id, member_id)
    return encode_frame(C.OP_GROUP_HEARTBEAT, correl_id,
        encode_string(group_id) .. encode_string(member_id))
end

function M.encode_goodbye(correl_id)
    return encode_frame(C.OP_GOODBYE, correl_id, "")
end

function M.encode_ok(correl_id) return encode_frame(C.OP_OK, correl_id, "") end

return M
