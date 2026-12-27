local json  = require("dkjson")
local env_m = require("src.config.env")

local M = {}

-- Layers, lowest first: appsettings.json, appsettings.<environment>.json,
-- then MOONMQ__Section__Key variables (see env.lua).

local function read_file(path)
    local f, err = io.open(path, "rb")
    if not f then return nil, err end
    local content = f:read("*a")
    f:close()
    return content
end

local function deep_copy(v)
    if type(v) ~= "table" then return v end
    local out = {}
    for k, x in pairs(v) do out[k] = deep_copy(x) end
    return out
end

local function deep_merge(base, override)
    if type(override) ~= "table" then return override end
    if type(base) ~= "table" then return deep_copy(override) end

    -- A list in the overlay replaces the base value wholesale (merging
    -- arrays element-wise is never what a config author means). An *empty*
    -- or object-shaped overlay must not erase a base list, though: an overlay
    -- of `{}` (or one that only touches unrelated keys) has to leave
    -- Auth.Users / Cluster.Peers / ... intact.
    if override[1] ~= nil then
        return deep_copy(override)
    end
    if base[1] ~= nil and next(override) == nil then
        return deep_copy(base)
    end

    local result = {}
    for k, v in pairs(base) do
        result[k] = deep_copy(v)
    end

    for k, v in pairs(override) do
        if type(v) == "table" and type(result[k]) == "table" then
            result[k] = deep_merge(result[k], v)
        else
            result[k] = v
        end
    end
    return result
end

-- A layer that sets one form of a credential replaces the other form from the
-- layer below. PasswordHash outranks Password when both are present, so
-- without this an overlay's Password would be ignored and the shipped
-- credential would keep working.
local function supersede_credentials(base, override)
    local lower = type(base) == "table" and base.Auth
    local upper = type(override) == "table" and override.Auth
    if type(lower) ~= "table" or type(upper) ~= "table" then return end
    local function set(v) return v ~= nil and v ~= "" end
    if set(upper.Password) and not set(upper.PasswordHash) then
        lower.PasswordHash = nil
    elseif set(upper.PasswordHash) and not set(upper.Password) then
        lower.Password = nil
    end
end

local function apply_layer(base, override)
    local lower = deep_copy(base)
    supersede_credentials(lower, override)
    return deep_merge(lower, override)
end

local function load_json(path, required)
    local content, ferr = read_file(path)
    if not content then
        if required then
            return nil, string.format("could not read %s: %s", path, ferr)
        end
        return nil, nil
    end

    local parsed, _, perr = json.decode(content)
    if not parsed then
        return nil, string.format("failed to parse %s: %s", path, perr)
    end
    if type(parsed) ~= "table" then
        return nil, string.format("%s must hold a JSON object", path)
    end
    return parsed, nil
end

function M.load(opts)
    opts = opts or {}
    local vars = opts.env or env_m.all()
    local dir = opts.dir or vars.MOONMQ_CONFIG_DIR or "."
    local env = opts.environment or vars.MOONMQ_ENVIRONMENT or "Development"
    if env:find("[/\\]") then
        return nil, "MOONMQ_ENVIRONMENT must be a plain name, got " .. env
    end

    local base_path = dir .. "/appsettings.json"
    local overlay_path = dir .. "/appsettings." .. env .. ".json"

    local base, berr = load_json(base_path, true)
    if not base then return nil, berr end

    local overlay, oerr = load_json(overlay_path, false)
    if oerr then return nil, oerr end

    local merged = overlay and apply_layer(base, overlay) or base

    local overrides, verr = env_m.overlay(merged, vars)
    if not overrides then return nil, "environment: " .. verr end
    merged = apply_layer(merged, overrides)
    merged._environment = env
    return merged, nil
end

function M.get(cfg, path, default)
    local cur = cfg
    for part in path:gmatch("[^.]+") do
        if type(cur) ~= "table" then return default end
        cur = cur[part]
        if cur == nil then return default end
    end
    return cur
end


return M