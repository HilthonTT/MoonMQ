-- Environment overrides for appsettings, so a container or a systemd unit can
-- configure the broker without templating JSON:
--
--   MOONMQ__Server__Port=9192                     -> Server.Port = 9192
--   MOONMQ__Auth__Users='[{"Username": ...}]'     -> a whole JSON list
--   MOONMQ__Gateway__Token__FILE=/run/secrets/t   -> the file's contents
local json = require("dkjson")

local M = {}

local PREFIX      = "MOONMQ__"
local FILE_SUFFIX = "__FILE"

local SECTIONS = { Server = true, Auth = true, Logging = true, Gateway = true }

-- Never reinterpreted as JSON: a password of 12345 or true is still text.
local TEXT_KEYS = {
    Password = true, PasswordHash = true, MoonMQPassword = true,
    Token = true, Username = true, MoonMQUsername = true,
}

-- Every variable of this process as a table. os.getenv only answers for a
-- name already known, which overrides are not.
function M.all()
    local ok, stdlib = pcall(require, "posix.stdlib")
    if ok and stdlib.getenv then
        local got, env = pcall(stdlib.getenv)
        if got and type(env) == "table" then return env end
    end

    local out = {}
    local f = io.open("/proc/self/environ", "rb")
    if f then
        for entry in (f:read("a") or ""):gmatch("[^%z]+") do
            local k, v = entry:match("^([^=]+)=(.*)$")
            if k then out[k] = v end
        end
        f:close()
    end
    return out
end

local function read_secret(path)
    local f, err = io.open(path, "rb")
    if not f then return nil, err end
    local content = f:read("a")
    f:close()
    if not content then return nil, "could not read " .. path end
    return (content:gsub("[\r\n]+$", ""))
end

local function coerce(raw, key, current)
    if TEXT_KEYS[key] or type(current) == "string" then return raw end
    local value, _, err = json.decode(raw)
    if err == nil and value ~= nil then
        if type(value) == "table" then setmetatable(value, nil) end
        return value
    end
    -- Something that opens like JSON but does not parse is a typo, not text.
    if raw:match("^%s*[%[{]") then return nil, tostring(err) end
    return raw
end

local function assign(cfg, segments, raw)
    local node = cfg
    for i = 1, #segments - 1 do
        local key = segments[i]
        if node[key] == nil then node[key] = {} end
        node = node[key]
        if type(node) ~= "table" then
            return string.format("%s is not a section",
                table.concat(segments, ".", 1, i))
        end
    end
    local key = segments[#segments]
    local value, err = coerce(raw, key, node[key])
    if err then return "invalid JSON: " .. err end
    node[key] = value
    return nil
end

-- Returns a config tree holding only the overrides, or nil and an error.
-- `base` is consulted for the type of an existing value and never modified.
function M.overlay(base, env)
    local names = {}
    for name in pairs(env) do
        if name:sub(1, #PREFIX) == PREFIX then names[#names + 1] = name end
    end
    table.sort(names)

    local out = {}
    for _, name in ipairs(names) do
        local raw  = env[name]
        local path = name:sub(#PREFIX + 1)

        if path:sub(-#FILE_SUFFIX) == FILE_SUFFIX then
            path = path:sub(1, -#FILE_SUFFIX - 1)
            local content, ferr = read_secret(raw)
            if not content then
                return nil, string.format("%s: %s", name, tostring(ferr))
            end
            raw = content
        end

        local segments = {}
        for segment in (path .. "__"):gmatch("(.-)__") do
            if segment == "" then
                return nil, name .. ": empty path segment"
            end
            segments[#segments + 1] = segment
        end
        if not SECTIONS[segments[1]] or #segments < 2 then
            return nil, string.format(
                "%s: expected MOONMQ__<Server|Auth|Logging|Gateway>__<Key>", name)
        end

        -- Seed the leaf with the base value so coerce() can see its type.
        local current = base
        for _, segment in ipairs(segments) do
            current = type(current) == "table" and current[segment] or nil
        end
        if type(current) == "string" then
            local node = out
            for i = 1, #segments - 1 do
                if type(node[segments[i]]) ~= "table" then node[segments[i]] = {} end
                node = node[segments[i]]
            end
            node[segments[#segments]] = current
        end

        local err = assign(out, segments, raw)
        if err then return nil, name .. ": " .. err end
    end
    return out, nil
end

return M
