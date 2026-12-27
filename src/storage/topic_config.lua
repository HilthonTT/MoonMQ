local fs_m    = require("src.io.fs")

local FILE_NAME = "topic.config"
local ENOENT    = 2

local NUMBER_KEYS = {
    "max_segment_size",
    "retention",
    "cleaner_interval",
    "max_log_bytes",
}

local STRING_KEYS = {
    "backend",
    "cleanup_policy",
}

local function in_list(list, key)
    for i = 1, #list do
        if list[i] == key then return true end
    end
    return false
end

local function is_number_key(key) return in_list(NUMBER_KEYS, key) end
local function is_string_key(key) return in_list(STRING_KEYS, key) end

local function load(topic_dir)
    assert(type(topic_dir) == "string", "topic_dir must be a string")

    local path = fs_m.join_path(topic_dir, FILE_NAME)
    local f, oerr, code = io.open(path, "rb")
    if not f then
        -- Only a missing file means "defaults". Guessing after any other error
        -- could open a commitlog topic with the segmented backend.
        if code == ENOENT then return {}, nil end
        return nil, tostring(oerr)
    end

    local body, rerr = f:read("*a")
    f:close()
    if not body then
        return nil, string.format("%s: %s", path, tostring(rerr))
    end

    local opts = {}
    local lineno = 0
    for line in (body .. "\n"):gmatch("([^\n]*)\n") do
        lineno = lineno + 1
        local stripped = line:gsub("\r$", ""):match("^%s*(.-)%s*$")
        if stripped ~= "" and stripped:sub(1, 1) ~= "#" then
            local key, val = stripped:match("^([%w_]+)%s*=%s*(.+)$")
            if not key then
                return nil, string.format(
                    "%s: malformed line %d: %q", path, lineno, line)
            end
            if is_number_key(key) then
                local n = tonumber(val)
                if not n then
                    return nil, string.format(
                        "%s: non-numeric value for %s on line %d: %q",
                        path, key, lineno, val)
                end
                opts[key] = n
            elseif is_string_key(key) then
                opts[key] = val
            end
        end
    end

    return opts, nil
end

local function save(topic_dir, opts)
    assert(type(topic_dir) == "string", "topic_dir must be a string")
    assert(type(opts) == "table", "opts must be a table")

    local lines = {}
    for i = 1, #NUMBER_KEYS do
        local key = NUMBER_KEYS[i]
        local val = opts[key]
        if val ~= nil then
            if type(val) ~= "number" then
                return false, string.format(
                    "opts.%s must be a number, got %s", key, type(val))
            end
            if val ~= val or val == math.huge or val == -math.huge then
                return false, string.format(
                    "opts.%s must be finite, got %s", key, tostring(val))
            end
            lines[#lines + 1] = string.format("%s=%.f", key, val)
        end
    end
    for i = 1, #STRING_KEYS do
        local key = STRING_KEYS[i]
        local val = opts[key]
        if val ~= nil then
            if type(val) ~= "string" then
                return false, string.format(
                    "opts.%s must be a string, got %s", key, type(val))
            end
            if val:find("%c") then
                return false, string.format(
                    "opts.%s must not contain control characters", key)
            end
            lines[#lines + 1] = string.format("%s=%s", key, val)
        end
    end

    local path = fs_m.join_path(topic_dir, FILE_NAME)
    local ok, err = fs_m.atomic_write(path, table.concat(lines, "\n") .. "\n")
    if not ok then return false, err end
    return true
end

return {
    load = load,
    save = save,
    FILE_NAME = FILE_NAME,
}
