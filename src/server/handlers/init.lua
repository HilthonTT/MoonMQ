-- Opcode dispatch table. Each handler takes (server, conn, correl, payload)
-- and lives in the module for its area; this merges them.
local proto  = require("src.wire.protocol")
local common = require("src.server.handlers.common")

local M = {
    permitted = common.permitted,
    authorize = common.authorize,
    charge    = common.charge,
}

for _, area in ipairs({
    require("src.server.handlers.session"),
    require("src.server.handlers.produce"),
    require("src.server.handlers.consume"),
    require("src.server.handlers.topics"),
    require("src.server.handlers.groups"),
    (require("src.server.handlers.transactions")),
}) do
    for name, fn in pairs(area) do
        assert(M[name] == nil, "duplicate handler: " .. name)
        M[name] = fn
    end
end

M.BY_OP = {
    [proto.OP_HELLO]              = M.hello,
    [proto.OP_AUTH]               = M.auth,
    [proto.OP_AUTH_SCRAM]         = M.auth_scram,
    [proto.OP_AUTH_SCRAM_FINAL]   = M.auth_scram_final,
    [proto.OP_IDENTIFY_CLIENT]    = M.identify_client,
    [proto.OP_PRODUCE]            = M.produce,
    [proto.OP_PRODUCE_BATCH]      = M.produce_batch,
    [proto.OP_INIT_PRODUCER_ID]   = M.init_producer_id,
    [proto.OP_PRODUCE_IDEMPOTENT] = M.produce_idempotent,
    [proto.OP_SUBSCRIBE]          = M.subscribe,
    [proto.OP_FETCH]              = M.fetch,
    [proto.OP_COMMIT]             = M.commit,
    [proto.OP_NACK]               = M.nack,
    [proto.OP_CREATE_TOPIC]       = M.create_topic,
    [proto.OP_LIST_TOPICS]        = M.list_topics,
    [proto.OP_LIST_OFFSETS]       = M.list_offsets,
    [proto.OP_DELETE_TOPIC]       = M.delete_topic,
    [proto.OP_DESCRIBE_TOPIC]     = M.describe_topic,
    [proto.OP_ALTER_TOPIC_CONFIG] = M.alter_topic_config,
    [proto.OP_CREATE_PARTITIONS]  = M.create_partitions,
    [proto.OP_LIST_GROUPS]      = M.list_groups,
    [proto.OP_DESCRIBE_GROUP]     = M.describe_group,
    [proto.OP_DELETE_GROUP]       = M.delete_group,
    [proto.OP_JOIN_GROUP]         = M.join_group,
    [proto.OP_LEAVE_GROUP]        = M.leave_group,
    [proto.OP_GROUP_HEARTBEAT]    = M.group_heartbeat,
    [proto.OP_BEGIN_TXN]          = M.begin_txn,
    [proto.OP_END_TXN]            = M.end_txn,
    [proto.OP_TXN_OFFSET_COMMIT]  = M.txn_offset_commit,
    [proto.OP_GOODBYE]            = M.goodbye,
}

return M
