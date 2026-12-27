local Config  = require("src.config.loader")
local Gateway = require("src.gateway")

local function script_is_main()
    return arg and arg[0] and arg[0]:match("moonmq%-gateway")
end

if script_is_main() then
    local cfg = Config.load() or {}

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
