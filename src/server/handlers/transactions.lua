-- BEGIN_TXN, END_TXN and TXN_OFFSET_COMMIT.
local proto  = require("src.wire.protocol")
local acl_m  = require("src.security.acl")
local quota_m = require("src.security.quota")
local log    = require("src.log.logger").get("server")
local common = require("src.server.handlers.common")

local fail         = common.fail
local authorize    = common.authorize
local charge       = common.charge
local bad_position = common.bad_position
local txn_err_code = common.txn_err_code

local M = {}

function M.begin_txn(server, conn, correl, _payload)
    if not conn.producer_name then
        return fail(conn, correl, proto.ERR_INVALID_TXN_STATE,
            "transactions require a durable producer (producer_name in INIT_PRODUCER_ID)")
    end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end
    local ok, err, code = server.broker.transactions:begin(
        conn.producer_name, conn.pid, conn.epoch)
    if not ok then
        return fail(conn, correl, txn_err_code(code), err)
    end
    conn.in_txn = true
    conn.txn_timed_out = nil
    log:info("conn=%s began txn=%s epoch=%d", conn.id_short, conn.producer_name, conn.epoch)
    conn:send(proto.encode_ok(correl))
end

function M.end_txn(server, conn, correl, payload)
    -- Ending a timed-out transaction is how the client acknowledges the abort.
    conn.txn_timed_out = nil
    -- A transaction left PREPARE_* by a failed finish outlives the session
    -- that began it; the coordinator tells such a producer to "retry
    -- END_TXN", so a reconnected session must be allowed to.
    local resumable = conn.producer_name
        and server.broker.transactions:has_unresolved(conn.producer_name)
    if not conn.producer_name or (not conn.in_txn and not resumable) then
        return fail(conn, correl, proto.ERR_INVALID_TXN_STATE, "no transaction in progress")
    end
    local e, derr = proto.decode_end_txn(payload)
    if not e then
        return fail(conn, correl, proto.ERR_BAD_FRAME, derr)
    end
    local ok, err, code = server.broker.transactions:end_txn(
        conn.producer_name, conn.pid, conn.epoch, e.commit)
    if not ok then
        return fail(conn, correl, txn_err_code(code), err)
    end
    conn.in_txn = false
    log:info("conn=%s %s txn=%s", conn.id_short,
        e.commit and "committed" or "aborted", conn.producer_name)
    conn:send(proto.encode_ok(correl))
end

function M.txn_offset_commit(server, conn, correl, payload)
    if conn.txn_timed_out then
        return fail(conn, correl, proto.ERR_TRANSACTION_TIMED_OUT,
            "the transaction timed out and was aborted")
    end
    if not conn.in_txn or not conn.producer_name then
        return fail(conn, correl, proto.ERR_INVALID_TXN_STATE, "no transaction in progress")
    end
    local t, derr = proto.decode_txn_offset_commit(payload)
    if not t then
        return fail(conn, correl, proto.ERR_BAD_FRAME, derr)
    end
    if not authorize(conn, correl, acl_m.RES_GROUP, t.group,
                     acl_m.OP_READ) then return end
    for _, o in ipairs(t.offsets) do
        if not authorize(conn, correl, acl_m.RES_TOPIC, o.topic,
                         acl_m.OP_READ) then return end
    end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end
    for _, o in ipairs(t.offsets) do
        local code, perr = bad_position(server, o.topic, o.partition, o.offset)
        if code then return fail(conn, correl, code, "%s", perr) end
    end

    local ok, err, code = server.broker.transactions:add_offsets(
        conn.producer_name, conn.pid, conn.epoch, t.group, t.offsets)
    if not ok then
        return fail(conn, correl, txn_err_code(code), err)
    end
    conn:send(proto.encode_ok(correl))
end

return M
