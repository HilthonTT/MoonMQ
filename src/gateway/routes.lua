-- The gateway's REST surface: each handler maps one HTTP call onto the client.
local json = require("dkjson")
local http = require("src.gateway.http")

local json_response = http.json
local err_response  = http.error

local M = {}

local MAX_PARTITIONS = 1024
local MAX_FETCH      = 10000

local function decode_object(body)
    -- pcall: the decoder recurses, so deep nesting overflows its stack.
    local ok, data, pos, jerr = pcall(json.decode, body, 1, json.null)
    if not ok then return nil, "bad json: nested too deeply" end
    if data == nil then return nil, "bad json: " .. tostring(jerr or "empty body") end
    local mt = type(data) == "table" and getmetatable(data)
    if type(data) ~= "table" or data == json.null
        or (mt and mt.__jsontype == "array") then
        return nil, "the body must be a JSON object"
    end
    if body:find("%S", pos) then return nil, "bad json: text after the object" end
    return data
end

-- An integer in lo..hi, or nil. Rejects fractions, NaN and infinity, none of
-- which math.tointeger can represent.
local function int_in(value, lo, hi)
    local n = type(value) == "number" and math.tointeger(value) or nil
    if n and n >= lo and n <= hi then return n end
    return nil
end

local function percent_decode(segment)
    if segment:gsub("%%%x%x", ""):find("%", 1, true) then return nil end
    return (segment:gsub("%%(%x%x)", function(h)
        return string.char(tonumber(h, 16))
    end))
end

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
    local data, jerr = decode_object(req.body)
    if not data then return err_response(400, jerr) end
    local partitions = int_in(data.partitions, 1, MAX_PARTITIONS)
    if type(data.name) ~= "string" or not partitions then
        return err_response(400, string.format(
            "require {name: string, partitions: integer 1..%d}", MAX_PARTITIONS))
    end

    local _, err = pool:with(function(c)
        return c:create_topic(data.name, partitions)
    end)
    if err then return err_response(502, err) end
    return json_response(201, { name = data.name, partitions = partitions })
end

local function produce(req, pool, topic)
    local data, jerr = decode_object(req.body)
    if not data then return err_response(400, jerr) end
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
    local data, jerr = decode_object(req.body)
    if not data then return err_response(400, jerr) end
    local max_records = 100
    if data.max ~= nil and data.max ~= json.null then
        max_records = int_in(data.max, 0, MAX_FETCH)
    end
    if type(data.group) ~= "string" or not max_records then
        return err_response(400, string.format(
            "require {group: string, max?: integer 0..%d}", MAX_FETCH))
    end

    local records, err = pool:with_consumer(function(c)
        return c:fetch(topic, data.group, max_records)
    end)
    if not records then return err_response(502, err or "fetch failed") end
    return json_response(200, records)
end

local function commit(req, pool, topic)
    local data, jerr = decode_object(req.body)
    if not data then return err_response(400, jerr) end
    local partition = int_in(data.partition, 1, MAX_PARTITIONS)
    local offset    = int_in(data.offset, 0, math.maxinteger)
    if type(data.group) ~= "string" or not partition or not offset then
        return err_response(400, string.format(
            "require {group: string, partition: integer 1..%d, offset: integer >= 0}",
            MAX_PARTITIONS))
    end

    local _, err = pool:with_consumer(function(c)
        local _, ferr = c:fetch(topic, data.group, 0)
        if ferr then return nil, ferr end
        return c:commit(topic, partition, offset)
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
        if #caps > 0 then
            found_pattern = true
            if r.method == req.method then
                -- string.match returns the whole path when a pattern has no
                -- captures; those routes ignore the extra argument.
                for i, segment in ipairs(caps) do
                    caps[i] = percent_decode(segment)
                    if not caps[i] then
                        return err_response(400, "invalid percent-encoding in the path")
                    end
                end
                return r.handler(req, pool, table.unpack(caps))
            end
        end
    end
    if found_pattern then return err_response(405, "method not allowed") end
    return err_response(404, "not found: " .. path)
end

return M
