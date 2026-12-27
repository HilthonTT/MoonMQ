local Session = {}
Session.__index = Session

function Session.new(opts)
    opts = opts or {}
    return setmetatable({
        client         = nil,
        client_factory = opts.client_factory,
        host           = opts.host or "127.0.0.1",
        port           = opts.port or 9092,
        user           = opts.user or "admin",
        password       = opts.password or "admin",
        last_connect   = nil,
        group          = nil,
        assignment     = nil,
    }, Session)
end

local function ok_msg(msg)          return { ok = true, kind = "message", message = msg } end
local function fail(msg)            return { ok = false, error = msg } end

local function client_module()
    return require("src.client")
end

function Session:is_connected()
    return self.client ~= nil and not self.client.closed
end

function Session:require_client()
    if not self:is_connected() then
        return nil, "not connected — run CONNECT first"
    end
    return self.client
end

function Session:connect(node)
    if self:is_connected() then
        self.client:close()
        self.client = nil
    end

    local host = node.host or self.host
    local port = node.port or self.port
    local user = node.user or self.user
    local password = node.password or self.password
    local factory = self.client_factory or client_module().new

    local c, err = factory({
        host     = host,
        port     = port,
        username = user,
        password = password,
    })
    if not c then
        return fail(string.format("connect %s:%d failed: %s", host, port, tostring(err)))
    end

    self.client, self.host, self.port, self.user, self.password = c, host, port, user, password
    self.last_connect = { host = host, port = port, user = user, password = password }
    self.group, self.assignment = nil, nil
    return ok_msg(string.format("connected to %s:%d%s",
        host, port, user and (" as " .. user) or ""))
end

function Session:disconnect()
    if not self:is_connected() then
        return ok_msg("already disconnected")
    end
    self.client:close()
    self.client = nil
    self.group, self.assignment = nil, nil
    return ok_msg("disconnected")
end

function Session:create_topic(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, cerr = c:create_topic(node.name, node.partitions)
    if not ok then return fail(cerr) end
    return ok_msg(string.format("topic '%s' created (%d partition%s)",
        node.name, node.partitions, node.partitions == 1 and "" or "s"))
end

function Session:list_topics()
    local c, err = self:require_client()
    if not c then return fail(err) end
    local topics, lerr = c:list_topics()
    if not topics then return fail(lerr) end

    local rows = {}
    for _, t in ipairs(topics) do
        if type(t) == "table" then
            rows[#rows + 1] = { t.name or t[1] or "?", t.partitions or t[2] or "" }
        else
            rows[#rows + 1] = { t, "" }
        end
    end
    return {
        ok = true, kind = "rows",
        columns = { "topic", "partitions" },
        rows = rows,
        note = string.format("%d topic%s", #rows, #rows == 1 and "" or "s"),
    }
end

function Session:drop_topic(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, derr = c:delete_topic(node.name)
    if not ok then return fail(derr) end
    return ok_msg(string.format("topic '%s' dropped", node.name))
end

function Session:drop_group(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, derr = c:delete_group(node.name)
    if not ok then return fail(derr) end
    return ok_msg(string.format("group '%s' dropped", node.name))
end

function Session:alter_config(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, aerr = c:alter_topic_config(node.name, node.config)
    if not ok then return fail(aerr) end
    local keys = {}
    for k, v in pairs(node.config) do keys[#keys + 1] = k .. "=" .. tostring(v) end
    table.sort(keys)
    return ok_msg(string.format("topic '%s' altered (%s)", node.name, table.concat(keys, ", ")))
end

function Session:alter_partitions(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, aerr = c:create_partitions(node.name, node.partitions)
    if not ok then return fail(aerr) end
    return ok_msg(string.format("topic '%s' now has %d partition%s",
        node.name, node.partitions, node.partitions == 1 and "" or "s"))
end

function Session:describe_topic(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local desc, derr = c:describe_topic(node.name)
    if not desc then return fail(derr) end
    local offsets, oerr = c:list_offsets(node.name)
    if not offsets then return fail(oerr) end

    local config_rows = {}
    for k, v in pairs(desc.config or {}) do config_rows[#config_rows + 1] = { k, v } end
    table.sort(config_rows, function(a, b) return a[1] < b[1] end)

    local part_rows = {}
    for _, o in ipairs(offsets) do
        part_rows[#part_rows + 1] = {
            o.partition, o.earliest, o.latest, o.high_watermark,
            o.lso_known and o.lso or "", o.leader and "yes" or "no",
        }
    end
    table.sort(part_rows, function(a, b) return a[1] < b[1] end)

    return {
        ok = true, kind = "multi",
        results = {
            {
                ok = true, kind = "rows",
                columns = { "partition", "earliest", "latest", "high_watermark", "lso", "local" },
                rows = part_rows,
                note = string.format("topic '%s', %d partition%s", desc.name,
                    desc.num_partitions, desc.num_partitions == 1 and "" or "s"),
            },
            {
                ok = true, kind = "rows",
                columns = { "config", "value" },
                rows = config_rows,
                note = #config_rows == 0 and "broker defaults" or nil,
            },
        },
    }
end

function Session:list_groups()
    local c, err = self:require_client()
    if not c then return fail(err) end
    local groups, lerr = c:list_groups()
    if not groups then return fail(lerr) end
    local rows = {}
    for _, g in ipairs(groups) do
        rows[#rows + 1] = { g.group_id, g.state, g.member_count }
    end
    table.sort(rows, function(a, b) return a[1] < b[1] end)
    return {
        ok = true, kind = "rows",
        columns = { "group", "state", "members" },
        rows = rows,
        note = string.format("%d group%s", #rows, #rows == 1 and "" or "s"),
    }
end

function Session:describe_group(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local desc, derr = c:describe_group(node.name)
    if not desc then return fail(derr) end

    local member_rows = {}
    for _, m in ipairs(desc.members or {}) do
        local topics = {}
        for topic in pairs(m.assignment or {}) do topics[#topics + 1] = topic end
        table.sort(topics)
        if #topics == 0 then
            member_rows[#member_rows + 1] = { m.member_id, "", "" }
        end
        for _, topic in ipairs(topics) do
            member_rows[#member_rows + 1] = { m.member_id, topic, table.concat(m.assignment[topic], ",") }
        end
    end

    local hwm = {}
    local offset_rows = {}
    for _, o in ipairs(desc.offsets or {}) do
        if hwm[o.topic] == nil then
            hwm[o.topic] = {}
            local list = c:list_offsets(o.topic)
            for _, e in ipairs(list or {}) do hwm[o.topic][e.partition] = e.high_watermark end
        end
        local end_offset = hwm[o.topic][o.partition]
        offset_rows[#offset_rows + 1] = {
            o.topic, o.partition, o.offset,
            end_offset or "", end_offset and math.max(0, end_offset - o.offset) or "",
        }
    end
    table.sort(offset_rows, function(a, b)
        if a[1] ~= b[1] then return a[1] < b[1] end
        return a[2] < b[2]
    end)

    return {
        ok = true, kind = "multi",
        results = {
            {
                ok = true, kind = "rows",
                columns = { "member", "topic", "partitions" },
                rows = member_rows,
                note = string.format("group '%s' is %s, %d member%s", desc.group_id, desc.state,
                    #(desc.members or {}), #(desc.members or {}) == 1 and "" or "s"),
            },
            {
                ok = true, kind = "rows",
                columns = { "topic", "partition", "committed", "high_watermark", "lag" },
                rows = offset_rows,
                note = #offset_rows == 0 and "no committed offsets" or nil,
            },
        },
    }
end

function Session:produce(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ack, perr = c:produce(node.topic, node.key, node.value)
    if not ack then return fail(perr) end
    return ok_msg(string.format("produced to %s → partition %d, offset %d",
        node.topic, ack.partition, ack.offset))
end

function Session:fetch(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local records, ferr = c:fetch(node.topic, node.group or "", node.limit)
    if not records then return fail(ferr) end
    return self:_records_result(records)
end

function Session:subscribe(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, serr = c:subscribe(node.topic, node.group or "")
    if not ok then return fail(serr) end

    local records = {}
    local limit = node.limit
    while not (limit and #records >= limit) do
        local rec, rerr = c:next_record(node.timeout)
        if not rec then
            if rerr == "timeout" then break end
            return fail(rerr)
        end
        records[#records + 1] = rec
    end
    return self:_records_result(records)
end

function Session:_records_result(records)
    local rows = {}
    for _, r in ipairs(records) do
        rows[#rows + 1] = { r.partition, r.offset, r.key, r.value }
    end
    return {
        ok = true, kind = "rows",
        columns = { "partition", "offset", "key", "value" },
        rows = rows,
        note = string.format("%d record%s", #rows, #rows == 1 and "" or "s"),
    }
end

function Session:commit(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local ok, cerr = c:commit(node.topic, node.partition, node.offset)
    if not ok then return fail(cerr) end
    return ok_msg(string.format("committed %s[%d] @ offset %d",
        node.topic, node.partition, node.offset))
end

function Session:join_group(node)
    local c, err = self:require_client()
    if not c then return fail(err) end
    local res, jerr = c:join_group(node.group, node.topics)
    if not res then return fail(jerr) end
    self.group, self.assignment = node.group, res.assignment
    return self:_assignment_result(node.group, res.member_id, res.assignment)
end

function Session:_assignment_result(group, member_id, assignment)
    local rows = {}
    for topic, parts in pairs(assignment or {}) do
        rows[#rows + 1] = { topic, table.concat(parts, ",") }
    end
    table.sort(rows, function(a, b) return a[1] < b[1] end)
    return {
        ok = true, kind = "rows",
        columns = { "topic", "partitions" },
        rows = rows,
        note = string.format("joined group '%s' as %s", group, member_id or "?"),
    }
end

function Session:show_group()
    if not self.group then
        return ok_msg("not a member of any group in this session")
    end
    return self:_assignment_result(self.group, self.client and self.client.member_id, self.assignment)
end

function Session:leave_group()
    local c, err = self:require_client()
    if not c then return fail(err) end
    if not self.group then return ok_msg("not a member of any group") end
    local ok, lerr = c:leave_group()
    if not ok then return fail(lerr) end
    local left = self.group
    self.group, self.assignment = nil, nil
    return ok_msg(string.format("left group '%s'", left))
end

function Session:heartbeat()
    local c, err = self:require_client()
    if not c then return fail(err) end
    if not self.group then return fail("not a member of any group") end
    local ok, herr = c:group_heartbeat()
    if not ok then return fail(herr) end
    return ok_msg(string.format("heartbeat sent for group '%s'", self.group))
end

local HANDLERS = {
    connect      = Session.connect,
    disconnect   = function(s) return s:disconnect() end,
    create_topic = Session.create_topic,
    list_topics  = function(s) return s:list_topics() end,
    drop_topic       = Session.drop_topic,
    drop_group       = Session.drop_group,
    alter_config     = Session.alter_config,
    alter_partitions = Session.alter_partitions,
    describe_topic   = Session.describe_topic,
    describe_group   = Session.describe_group,
    list_groups      = function(s) return s:list_groups() end,
    produce      = Session.produce,
    fetch        = Session.fetch,
    subscribe    = Session.subscribe,
    commit       = Session.commit,
    join_group   = Session.join_group,
    leave_group  = function(s) return s:leave_group() end,
    show_group   = function(s) return s:show_group() end,
    heartbeat    = function(s) return s:heartbeat() end,
    help         = function(_, node) return { ok = true, kind = "help", topic = node.topic } end,
    quit         = function() return { ok = true, kind = "quit" } end,
}

local RETRYABLE = {
    create_topic = true,
    list_topics  = true,
    list_groups    = true,
    describe_topic = true,
    describe_group = true,
    produce      = true,
    fetch        = true,
    commit       = true,
}

local function looks_disconnected(err)
    err = tostring(err or ""):lower()
    return err:find("closed") or err:find("broken pipe")
        or err:find("refused") or err:find("aborted")
        or err:find("reset") or err:find("timeout")
end

-- The client rejects some arguments by raising. One bad statement must not
-- take the console down with it.
local function run(handler, session, node)
    local ok, res = pcall(handler, session, node)
    if ok then return res end
    return fail((tostring(res):gsub("^[^:]+:%d+: ", "")))
end

function Session:execute(node)
    local handler = HANDLERS[node.type]
    if not handler then
        return fail("internal: no handler for '" .. tostring(node.type) .. "'")
    end

    local res = run(handler, self, node)

    if res and res.ok == false and RETRYABLE[node.type] and self.last_connect
        and (looks_disconnected(res.error) or (self.client and self.client.closed)) then
        -- A produce that timed out may well have been stored; sending it again
        -- would write the record twice. The user can see the error and decide.
        if node.type == "produce" and res.error == "timeout" then return res end
        local rc = self:connect(self.last_connect)
        if rc.ok then
            res = run(handler, self, node)
        end
    end

    return res
end

return Session
