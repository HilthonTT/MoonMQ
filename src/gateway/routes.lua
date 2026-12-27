-- The gateway's REST surface: each handler maps one HTTP call onto the client.
local json = require("dkjson")
local http = require("src.gateway.http")

local json_response = http.json
local err_response  = http.error

local M = {}

local function home(req, pool)
    return 200, "text/html; charset=utf-8", [[<!doctype html>
<meta charset="utf-8">
<title>moonmq-gateway</title>
<style>body{font:14px/1.5 system-ui,sans-serif;max-width:48em;margin:3em auto;padding:0 1em}code{background:#eee;padding:.1em .3em;border-radius:3px}</style>
<h1>moonmq HTTP gateway</h1>
<table>
<tr><td><code>GET /topics</code></td><td>list topics</td></tr>
<tr><td><code>POST /topics</code></td><td><code>{"name":"...","partitions":N}</code></td></tr>
<tr><td><code>POST /topics/{t}/records</code></td><td><code>{"key":"...","value":"..."}</code></td></tr>
<tr><td><code>POST /topics/{t}/records/fetch</code></td><td><code>{"group":"...","max":N}</code></td></tr>
<tr><td><code>POST /topics/{t}/commits</code></td><td><code>{"group":"...","partition":N,"offset":N}</code></td></tr>
<tr><td><code>GET /healthz</code></td><td>liveness</td></tr>
</table>
]]
end

local function healthz(req, pool)
    return 200, "text/plain", "ok\n"
end

local function list_topics(req, pool)
    local topics, err = pool:with(function(c) return c:list_topics() end)
    if not topics then return err_response(502, err or "list failed") end
    return json_response(200, topics)
end

local function create_topic(req, pool)
    local data, _, jerr = json.decode(req.body)
    if not data then return err_response(400, "bad json: " .. tostring(jerr)) end
    if type(data.name) ~= "string" or type(data.partitions) ~= "number" then
        return err_response(400, "require {name: string, partitions: number}")
    end

    local _, err = pool:with(function(c)
        return c:create_topic(data.name, math.floor(data.partitions))
    end)
    if err then return err_response(502, err) end
    return json_response(201, { name = data.name, partitions = math.floor(data.partitions) })
end

local function produce(req, pool, topic)
    local data, _, jerr = json.decode(req.body)
    if not data then return err_response(400, "bad json: " .. tostring(jerr)) end
    if type(data.key) ~= "string" or type(data.value) ~= "string" then
        return err_response(400, "require {key: string, value: string}")
    end

    local ack, err = pool:with(function(c)
        return c:produce(topic, data.key, data.value)
    end)
    if not ack then return err_response(502, err or "produce failed") end
    return json_response(200, { partition = ack.partition, offset = ack.offset })
end

local function fetch(req, pool, topic)
    local data, _, jerr = json.decode(req.body)
    if not data then return err_response(400, "bad json: " .. tostring(jerr)) end
    if type(data.group) ~= "string" then
        return err_response(400, "require {group: string, max?: number}")
    end
    local max_records = data.max and math.floor(data.max) or 100

    local records, err = pool:with(function(c)
        return c:fetch(topic, data.group, max_records)
    end)
    if not records then return err_response(502, err or "fetch failed") end
    return json_response(200, records)
end

local function commit(req, pool, topic)
    local data, _, jerr = json.decode(req.body)
    if not data then return err_response(400, "bad json: " .. tostring(jerr)) end
    if type(data.group) ~= "string"
       or type(data.partition) ~= "number"
       or type(data.offset)    ~= "number" then
        return err_response(400, "require {group, partition, offset}")
    end

    local _, err = pool:with(function(c)
        local _, ferr = c:fetch(topic, data.group, 0)
        if ferr then return nil, ferr end
        return c:commit(topic, math.floor(data.partition), math.floor(data.offset))
    end)
    if err then return err_response(502, err) end
    return json_response(200, { committed = true })
end

local ROUTES = {
    { method = "GET",  pattern = "^/$",                                handler = home          },
    { method = "GET",  pattern = "^/healthz$",                         handler = healthz       },
    { method = "GET",  pattern = "^/topics$",                          handler = list_topics   },
    { method = "POST", pattern = "^/topics$",                          handler = create_topic  },
    { method = "POST", pattern = "^/topics/([^/]+)/records$",          handler = produce       },
    { method = "POST", pattern = "^/topics/([^/]+)/records/fetch$",    handler = fetch         },
    { method = "POST", pattern = "^/topics/([^/]+)/commits$",          handler = commit        },
}

function M.route(req, pool)
    local path = req.path:gsub("%?.*", "")

    local found_pattern = false
    for _, r in ipairs(ROUTES) do
        local caps = { path:match(r.pattern) }
        if #caps > 0 or path:match(r.pattern) then
            found_pattern = true
            if r.method == req.method then
                if #caps == 0 then caps = {} end
                return r.handler(req, pool, table.unpack(caps))
            end
        end
    end
    if found_pattern then return err_response(405, "method not allowed") end
    return err_response(404, "not found: " .. path)
end

return M
