local Config  = require("src.config.loader")
local Gateway = require("src.gateway")

local function script_is_main()
    local name = arg and arg[0]
    return name and (name:match("moonmq%-gateway") or name:match("gateway%.lua$")) ~= nil
end

if script_is_main() then
    local cfg, cerr = Config.load()
    if not cfg then
        io.stderr:write("[gateway] refusing to start: " .. tostring(cerr) .. "\n")
        os.exit(1)
    end

    local gw, gerr = Gateway.new(Gateway.options_from_config(cfg))
    if not gw then
        io.stderr:write("[gateway] refusing to start: " .. tostring(gerr) .. "\n")
        os.exit(1)
    end

    local ok, err = gw:start()
    if not ok then
        io.stderr:write("[gateway] failed to start: " .. tostring(err) .. "\n")
        os.exit(1)
    end
end

return Gateway
