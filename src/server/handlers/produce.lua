-- PRODUCE, PRODUCE_BATCH and the idempotent producer.
local proto     = require("src.wire.protocol")
local headers_m = require("src.record.headers")
local metrics   = require("src.metrics")
local acl_m     = require("src.security.acl")
local quota_m   = require("src.security.quota")
local log       = require("src.log.logger").get("server")
local txn_m     = require("src.broker.txn_coordinator")
local common    = require("src.server.handlers.common")

local fail                 = common.fail
local internal_error       = common.internal_error
local client_write_error   = common.client_write_error
local fail_write           = common.fail_write
local decode               = common.decode
local authorize            = common.authorize
local charge               = common.charge
local charge_append        = common.charge_append
local charge_produce       = common.charge_produce
local record_bytes         = common.record_bytes
local build_stored_message = common.build_stored_message
local txn_err_code         = common.txn_err_code

local M = {}

-- The broker aborted this session's transaction for running too long. Until
-- the client ends or restarts it, what it sends still belongs to that
-- transaction, so storing it as a plain record would publish aborted work.
local function refuse_timed_out_txn(conn, correl)
    if not conn.txn_timed_out then return false end
    fail(conn, correl, proto.ERR_TRANSACTION_TIMED_OUT,
        "the transaction timed out and was aborted; end it before producing again")
    return true
end

function M.produce(server, conn, correl, payload)
    if conn.rate_limiter and not conn.rate_limiter:take(1) then
        return fail(conn, correl, proto.ERR_RATE_LIMITED, "produce rate exceeded")
    end

    local p = decode(conn, correl, proto.decode_produce, payload)
    if not p then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, p.topic, acl_m.OP_WRITE) then return end
    if not charge_produce(server, conn, correl, p.topic, 1,
                          #p.key + #p.value + headers_m.size(p.headers)) then return end

    local msg, berr = build_stored_message(p.codec, p.key, p.value, nil, p.headers)
    if not msg then
        return fail(conn, correl, proto.ERR_INTERNAL, berr)
    end
    local part_id, offset, werr = server.producer:produce(p.topic, msg)
    if werr then
        return fail_write(conn, correl, "produce", werr)
    end

    metrics.inc("moonmq_produce_records_total", 1, { topic = p.topic })

    conn:send(proto.encode_produce_ack(correl, part_id, offset))
end

local function build_batch_messages(records, codec, txn)
    local msgs = {}
    for i = 1, #records do
        local r = records[i]
        local msg, berr = build_stored_message(codec, r.key, r.value, txn, r.headers)
        if not msg then return nil, berr end
        msgs[i] = msg
    end
    return msgs, nil
end

local function seq_state_for(conn, ps, topic, durable)
    if durable then
        local m = ps:lookup_memo(conn.pid, topic)
        if m and (m.epoch or 0) == conn.epoch then return m end
        return { last_seq = -1 }
    end
    return conn.seq_state[topic] or { last_seq = -1 }
end

function M.produce_batch(server, conn, correl, payload)
    local b = decode(conn, correl, proto.decode_produce_batch, payload)
    if not b then return end
    local count = #b.records

    if conn.rate_limiter and not conn.rate_limiter:take(count) then
        return fail(conn, correl, proto.ERR_RATE_LIMITED, "produce rate exceeded")
    end

    if not authorize(conn, correl, acl_m.RES_TOPIC, b.topic, acl_m.OP_WRITE) then return end
    if not charge(server, conn, correl, b.topic, quota_m.DIM_REQUESTS, 1) then return end

    if not b.idempotent then
        if not charge_append(server, conn, correl, b.topic, count,
                             record_bytes(b.records)) then return end
        local msgs, berr = build_batch_messages(b.records, b.codec)
        if not msgs then
            return fail(conn, correl, proto.ERR_INTERNAL, berr)
        end
        local acks, perr = server.producer:produce_batch(b.topic, msgs)
        if perr and #acks == 0 then
            return fail_write(conn, correl, "produce", perr)
        end
        if #acks > 0 then
            metrics.inc("moonmq_produce_records_total", #acks, { topic = b.topic })
            metrics.inc("moonmq_produce_batches_total", 1, { topic = b.topic })
        end
        conn:send(proto.encode_produce_batch_ack(correl, acks,
            perr and proto.ERR_INTERNAL or 0,
            perr and client_write_error(conn, "produce", perr)))
        return
    end

    if not conn.pid then
        return fail(conn, correl, proto.ERR_NO_PRODUCER_ID,
            "INIT_PRODUCER_ID required before an idempotent PRODUCE_BATCH")
    end
    if b.pid ~= conn.pid then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "pid mismatch: frame=%d conn=%d", b.pid, conn.pid)
    end
    if count > proto.MAX_IDEMPOTENT_BATCH then
        return fail(conn, correl, proto.ERR_BATCH_TOO_LARGE,
            "idempotent batch of %d exceeds the %d-record limit; split it", count,
            proto.MAX_IDEMPOTENT_BATCH)
    end
    if refuse_timed_out_txn(conn, correl) then return end

    local ps      = server.broker.producer_state
    local durable = conn.producer_name ~= nil

    if durable then
        local cur = ps:current_epoch(conn.pid)
        if cur ~= nil and b.epoch ~= cur then
            return fail(conn, correl, proto.ERR_PRODUCER_FENCED,
                "producer fenced: frame epoch %d != current %d", b.epoch, cur)
        end
    end

    local state    = seq_state_for(conn, ps, b.topic, durable)
    local last_seq = state.last_seq
    local base     = b.base_seq
    local last     = base + count - 1

    if state.acks and state.base_seq == base and last_seq == last then
        conn:send(proto.encode_produce_batch_ack(correl, state.acks, 0, nil))
        return
    end
    if base ~= last_seq + 1 then
        return fail(conn, correl, proto.ERR_OUT_OF_ORDER_SEQUENCE,
            "expected base seq %d, got %d..%d (pid=%d %s)", last_seq + 1, base, last, conn.pid,
            b.topic)
    end

    -- Charged only now that the append is known to be fresh, so a retry of a
    -- batch that already landed is not billed twice.
    if not charge_append(server, conn, correl, b.topic, count,
                         record_bytes(b.records)) then return end

    local in_txn = conn.in_txn and conn.producer_name ~= nil
    local msgs, berr = build_batch_messages(b.records, b.codec,
        in_txn and { pid = conn.pid, epoch = conn.epoch } or nil)
    if not msgs then
        return fail(conn, correl, proto.ERR_INTERNAL, berr)
    end

    local produce_opts
    local enrol_err, enrol_code
    if in_txn then
        produce_opts = {
            pre_append = function(topic_name, partition_id, _partition, remote)
                local pok, perr, pcode = server.broker.transactions:add_partition(
                    conn.producer_name, conn.pid, conn.epoch, topic_name, partition_id,
                    remote)
                if not pok then
                    enrol_err, enrol_code = perr, pcode
                    return nil, "failed to enrol partition in txn: " .. tostring(perr)
                end
                return true
            end,
        }
    end

    local acks, perr = server.producer:produce_batch(b.topic, msgs, produce_opts)

    if perr and #acks == 0 then
        if enrol_err then
            return fail(conn, correl, txn_err_code(enrol_code), "%s",
                client_write_error(conn, "produce", perr))
        end
        return fail_write(conn, correl, "produce", perr)
    end

    local applied  = #acks
    local last_ack = acks[applied]
    local memo     = { base_seq = base, acks = acks }
    if durable then
        local ok, rerr = ps:record_produce(conn.pid, b.topic, base + applied - 1,
            last_ack.offset, last_ack.partition, conn.epoch, memo)
        if not ok then
            conn:send(proto.encode_produce_batch_ack(correl, acks, proto.ERR_INTERNAL,
                internal_error(conn, "persisting producer state", rerr)))
            return
        end
    else
        conn.seq_state[b.topic] = {
            last_seq       = base + applied - 1,
            last_offset    = last_ack.offset,
            last_partition = last_ack.partition,
            base_seq       = base,
            acks           = acks,
        }
    end

    metrics.inc("moonmq_produce_records_total", applied, { topic = b.topic })
    metrics.inc("moonmq_idempotent_produce_total", applied, { topic = b.topic })
    metrics.inc("moonmq_produce_batches_total", 1, { topic = b.topic })

    conn:send(proto.encode_produce_batch_ack(correl, acks,
        perr and proto.ERR_INTERNAL or 0,
        perr and client_write_error(conn, "produce", perr)))
end

-- The transaction a connection has open belongs to the identity it is giving
-- up: abort it now, or it pins the LSO until the transaction timeout. When the
-- name stays the same, abort_orphaned_txn covers it under the new epoch.
local function abandon_txn(server, conn, new_name)
    local was_open = conn.in_txn and conn.producer_name ~= nil
    conn.in_txn        = false
    conn.txn_timed_out = nil
    if not was_open or conn.producer_name == new_name then return end
    local ok, err = server.broker.transactions:end_txn(
        conn.producer_name, conn.pid, conn.epoch, false)
    if not ok then
        log:warn("conn=%s could not abort txn=%s before switching producer: %s",
            conn.id_short, conn.producer_name, tostring(err))
    end
end

-- A new session of a named producer fences the previous one, which can then no
-- longer end the transaction it left open.
local function abort_orphaned_txn(server, conn, name, pid, epoch)
    local txns = server.broker.transactions
    local t = txns and txns:current(name)
    if not t or t.state ~= txn_m.STATES.ONGOING then return end
    local ok, err = txns:end_txn(name, pid, epoch, false)
    if ok then
        log:info("conn=%s aborted the transaction a previous session of %s left open",
            conn.id_short, name)
    else
        log:warn("conn=%s could not abort the open transaction of %s: %s",
            conn.id_short, name, tostring(err))
    end
end

function M.init_producer_id(server, conn, correl, payload)
    local req = decode(conn, correl, proto.decode_init_producer_id, payload)
    if not req then return end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end

    local ps = server.broker.producer_state

    if req.producer_name == "" then
        abandon_txn(server, conn, nil)
        local pid = ps:allocate_ephemeral()
        conn.pid           = pid
        conn.epoch         = 0
        conn.producer_name = nil
        conn.seq_state     = {}
        log:info("conn=%s assigned ephemeral producer_id=%d", conn.id_short, pid)
        conn:send(proto.encode_producer_id(correl, pid, 0))
        return
    end

    if not authorize(conn, correl, acl_m.RES_TRANSACTIONAL_ID, req.producer_name,
                     acl_m.OP_WRITE) then return end

    local pid, epoch, gerr = ps:get_or_create_producer(req.producer_name)
    if not pid then
        return fail(conn, correl, proto.ERR_INTERNAL, "%s",
            internal_error(conn, "producer id allocation", gerr))
    end
    abandon_txn(server, conn, req.producer_name)
    conn.pid           = pid
    conn.epoch         = epoch
    conn.producer_name = req.producer_name
    conn.seq_state     = {}
    abort_orphaned_txn(server, conn, req.producer_name, pid, epoch)
    log:info("conn=%s producer_id=%d epoch=%d name=%s",
        conn.id_short, pid, epoch, req.producer_name)
    conn:send(proto.encode_producer_id(correl, pid, epoch))
end

function M.produce_idempotent(server, conn, correl, payload)
    if conn.rate_limiter and not conn.rate_limiter:take(1) then
        return fail(conn, correl, proto.ERR_RATE_LIMITED, "produce rate exceeded")
    end

    if not conn.pid then
        return fail(conn, correl, proto.ERR_NO_PRODUCER_ID,
            "INIT_PRODUCER_ID required before PRODUCE_IDEMPOTENT")
    end

    local p = decode(conn, correl, proto.decode_produce_idempotent, payload)
    if not p then return end

    if p.pid ~= conn.pid then
        return fail(conn, correl, proto.ERR_BAD_PROTOCOL,
            "pid mismatch: frame=%d conn=%d", p.pid, conn.pid)
    end
    if refuse_timed_out_txn(conn, correl) then return end

    if not authorize(conn, correl, acl_m.RES_TOPIC, p.topic, acl_m.OP_WRITE) then return end
    if not charge(server, conn, correl, p.topic, quota_m.DIM_REQUESTS, 1) then return end

    local ps       = server.broker.producer_state
    local durable  = conn.producer_name ~= nil

    if durable then
        local cur = ps:current_epoch(conn.pid)
        if cur ~= nil and p.epoch ~= cur then
            return fail(conn, correl, proto.ERR_PRODUCER_FENCED,
                "producer fenced: frame epoch %d != current %d", p.epoch, cur)
        end
    end

    local state = seq_state_for(conn, ps, p.topic, durable)
    local last_seq, last_offset, last_partition =
        state.last_seq, state.last_offset, state.last_partition

    if p.seq == last_seq and last_offset ~= nil then
        conn:send(proto.encode_produce_ack(correl, last_partition, last_offset))
        return
    elseif p.seq < last_seq or p.seq > last_seq + 1 then
        return fail(conn, correl, proto.ERR_OUT_OF_ORDER_SEQUENCE,
            "expected seq %d, got %d (pid=%d %s)", last_seq + 1, p.seq, conn.pid, p.topic)
    end

    if not charge_append(server, conn, correl, p.topic, 1,
                         #p.key + #p.value + headers_m.size(p.headers)) then return end

    local in_txn = conn.in_txn and conn.producer_name ~= nil
    local msg, berr = build_stored_message(p.codec, p.key, p.value,
        in_txn and { pid = conn.pid, epoch = conn.epoch } or nil, p.headers)
    if not msg then
        return fail(conn, correl, proto.ERR_INTERNAL, berr)
    end
    local produce_opts
    local enrol_err, enrol_code
    if in_txn then
        produce_opts = {
            pre_append = function(topic_name, partition_id, _partition, remote)
                local pok, perr, pcode = server.broker.transactions:add_partition(
                    conn.producer_name, conn.pid, conn.epoch, topic_name, partition_id,
                    remote)
                if not pok then
                    enrol_err, enrol_code = perr, pcode
                    return nil, "failed to enrol partition in txn: " .. tostring(perr)
                end
                return true
            end,
        }
    end
    local partition_id, offset, werr =
        server.producer:produce(p.topic, msg, produce_opts)
    if werr then
        if enrol_err then
            return fail(conn, correl, txn_err_code(enrol_code), "%s",
                client_write_error(conn, "produce", werr))
        end
        return fail_write(conn, correl, "produce", werr)
    end

    if durable then
        local ok, rerr = ps:record_produce(conn.pid, p.topic, p.seq,
            offset, partition_id, conn.epoch)
        if not ok then
            return fail(conn, correl, proto.ERR_INTERNAL, "%s",
                internal_error(conn, "persisting producer state", rerr))
        end
    else
        conn.seq_state[p.topic] = {
            last_seq       = p.seq,
            last_offset    = offset,
            last_partition = partition_id,
        }
    end

    metrics.inc("moonmq_produce_records_total", 1, { topic = p.topic })
    metrics.inc("moonmq_idempotent_produce_total", 1, { topic = p.topic })

    conn:send(proto.encode_produce_ack(correl, partition_id, offset))
end

return M
