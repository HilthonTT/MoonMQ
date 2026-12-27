-- Consumer group membership and administration.
local proto   = require("src.wire.protocol")
local acl_m   = require("src.security.acl")
local quota_m = require("src.security.quota")
local log     = require("src.log.logger").get("server")
local common  = require("src.server.handlers.common")

local fail      = common.fail
local decode    = common.decode
local permitted = common.permitted
local authorize = common.authorize
local charge    = common.charge

local M = {}

function M.list_groups(server, conn, correl, _payload)
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end
    local groups = server.coordinator:list()

    if conn.principal then
        local visible = {}
        for _, g in ipairs(groups) do
            if permitted(conn, acl_m.RES_GROUP, g.group_id, acl_m.OP_DESCRIBE) then
                visible[#visible + 1] = g
            end
        end
        groups = visible
    end

    conn:send(proto.encode_group_list(correl, groups))
end

function M.describe_group(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_describe_group, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_GROUP, c.group_id,
                     acl_m.OP_DESCRIBE) then return end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end

    local desc, derr = server.coordinator:describe(c.group_id)
    if not desc then
        return fail(conn, correl, proto.ERR_GROUP_MISSING, derr or "group missing")
    end

    conn:send(proto.encode_group_description(correl, desc))
end

function M.delete_group(server, conn, correl, payload)
    local c = decode(conn, correl, proto.decode_delete_group, payload)
    if not c then return end

    if not authorize(conn, correl, acl_m.RES_GROUP, c.group_id,
                     acl_m.OP_DELETE) then return end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end

    local n, derr, not_empty = server.coordinator:delete(c.group_id)
    if not n then
        local code = not_empty and proto.ERR_GROUP_NOT_EMPTY
            or proto.ERR_GROUP_MISSING
        return fail(conn, correl, code, derr)
    end

    log:info("group '%s' deleted (%d committed offset(s) cleared)", c.group_id, n)
    conn:send(proto.encode_ok(correl))
end

function M.join_group(server, conn, correl, payload)
    local j = decode(conn, correl, proto.decode_join_group, payload)
    if not j then return end
    if #j.topics == 0 then
        return fail(conn, correl, proto.ERR_BAD_FRAME, "join_group requires at least one topic")
    end
    if not authorize(conn, correl, acl_m.RES_GROUP, j.group_id,
                     acl_m.OP_READ) then return end
    for _, topic in ipairs(j.topics) do
        if not authorize(conn, correl, acl_m.RES_TOPIC, topic,
                         acl_m.OP_READ) then return end
    end
    if not charge(server, conn, correl, nil, quota_m.DIM_REQUESTS, 1) then return end

    if conn.group_id and conn.group_id ~= j.group_id then
        return fail(conn, correl, proto.ERR_GROUP_CONFLICT,
            "connection already in group %s", conn.group_id)
    end

    local member_id = j.member_id
    if member_id == "" then
        member_id = conn.member_id or conn.id_short
    end

    if conn.group_id == j.group_id and conn.member_id and conn.member_id ~= member_id then
        server.coordinator:leave(conn.group_id, conn.member_id)
        log:info("conn=%s left group=%s member=%s to rejoin as member=%s",
            conn.id_short, conn.group_id, conn.member_id, member_id)
        conn.group_id  = nil
        conn.member_id = nil
    end

    local assignment, jerr, jcode =
        server.coordinator:join(j.group_id, member_id, j.topics)
    if not assignment then
        local code = proto.ERR_INTERNAL
        if jcode == "limit" then
            code = proto.ERR_RATE_LIMITED
        elseif jcode == "topic" then
            code = proto.ERR_TOPIC_MISSING
        end
        return fail(conn, correl, code, jerr or "join failed")
    end

    conn.group_id  = j.group_id
    conn.member_id = member_id
    server.coordinator:apply_assignment(conn)
    log:info("conn=%s joined group=%s member=%s",
        conn.id_short, j.group_id, member_id)
    conn:send(proto.encode_group_assignment(correl, member_id, assignment))
end

function M.leave_group(server, conn, correl, payload)
    local l = decode(conn, correl, proto.decode_leave_group, payload)
    if not l then return end
    if conn.group_id ~= l.group_id then
        return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN, "not a member of this group")
    end

    local ok = server.coordinator:leave(l.group_id, conn.member_id)
    if not ok then
        return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN, "not a member of this group")
    end
    log:info("conn=%s left group=%s member=%s",
        conn.id_short, l.group_id, conn.member_id)
    conn.group_id  = nil
    conn.member_id = nil
    conn:send(proto.encode_ok(correl))
end

function M.group_heartbeat(server, conn, correl, payload)
    local h = decode(conn, correl, proto.decode_group_heartbeat, payload)
    if not h then return end
    if conn.group_id ~= h.group_id then
        return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN, "not a member of this group")
    end

    local ok, herr = server.coordinator:heartbeat(h.group_id, conn.member_id)
    if not ok then
        return fail(conn, correl, proto.ERR_GROUP_MEMBER_UNKNOWN, herr or "unknown member")
    end
    conn:send(proto.encode_ok(correl))
end

return M
