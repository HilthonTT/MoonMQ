local loader  = require("src.config.loader")
local env_m   = require("src.config.env")
local options = require("src.config.options")
local json    = require("dkjson")

local function with_files(files, fn)
    local dir = os.tmpname()
    os.remove(dir)
    assert(os.execute("mkdir -p '" .. dir .. "'"))
    for name, content in pairs(files) do
        local f = assert(io.open(dir .. "/" .. name, "wb"))
        f:write(type(content) == "table" and json.encode(content) or content)
        f:close()
    end
    local ok, err = pcall(fn, dir)
    os.execute("rm -rf '" .. dir .. "'")
    if not ok then error(err, 0) end
end

describe("config layers", function()
    it("applies environment variables over the overlay over the base", function()
        with_files({
            ["appsettings.json"] = { Server = { Host = "a", Port = 1, MaxTopics = 7 } },
            ["appsettings.Production.json"] = { Server = { Host = "b", Port = 2 } },
        }, function(dir)
            local cfg = assert(loader.load({ dir = dir, env = {
                MOONMQ_ENVIRONMENT = "Production",
                MOONMQ__Server__Port = "3",
            } }))
            assert.are.same({ Host = "b", Port = 3, MaxTopics = 7 }, cfg.Server)
        end)
    end)

    it("lets an overlay Password replace the base PasswordHash", function()
        with_files({
            ["appsettings.json"] = { Auth = { Username = "admin", PasswordHash = "old" } },
            ["appsettings.Production.json"] = { Auth = { Password = "new" } },
        }, function(dir)
            local cfg = assert(loader.load({ dir = dir, environment = "Production", env = {} }))
            assert.is_nil(cfg.Auth.PasswordHash)
            assert.are.equal("new", cfg.Auth.Password)

            cfg = assert(loader.load({ dir = dir, env = { MOONMQ__Auth__Password = "env" } }))
            assert.is_nil(cfg.Auth.PasswordHash)
            assert.are.equal("env", cfg.Auth.Password)
        end)
    end)

    it("rejects an environment name that is a path", function()
        local cfg, err = loader.load({ dir = ".", environment = "../x", env = {} })
        assert.is_nil(cfg)
        assert.is_truthy(err:find("plain name"))
    end)
end)

describe("environment overrides", function()
    it("types values, but keeps secrets and existing strings as text", function()
        local out = assert(env_m.overlay({ Logging = { File = "" } }, {
            MOONMQ__Server__Tls = '{"CertFile":"/c"}',
            MOONMQ__Server__Replication__Enabled = "true",
            MOONMQ__Server__Host = "0.0.0.0",
            MOONMQ__Auth__Password = "12345",
            MOONMQ__Logging__File = "42",
            PATH = "/bin",
        }))
        assert.are.same({
            Server  = { Tls = { CertFile = "/c" }, Replication = { Enabled = true },
                        Host = "0.0.0.0" },
            Auth    = { Password = "12345" },
            Logging = { File = "42" },
        }, out)
    end)

    it("reads __FILE variables and trims the trailing newline", function()
        with_files({ secret = "s3cret\n" }, function(dir)
            local out = assert(env_m.overlay({}, {
                MOONMQ__Gateway__Token__FILE = dir .. "/secret" }))
            assert.are.equal("s3cret", out.Gateway.Token)
        end)
        local out, err = env_m.overlay({}, { MOONMQ__Gateway__Token__FILE = "/nonexistent" })
        assert.is_nil(out)
        assert.is_truthy(err:find("MOONMQ__Gateway__Token__FILE", 1, true))
    end)

    it("refuses unknown sections and broken JSON instead of ignoring them", function()
        assert.is_nil((env_m.overlay({}, { MOONMQ__Sever__Port = "1" })))
        assert.is_nil((env_m.overlay({}, { MOONMQ__Server = "1" })))
        assert.is_nil((env_m.overlay({}, { MOONMQ__Auth__Users = "[{" })))
    end)

    it("sees the variables of the real process", function()
        assert.are.equal(os.getenv("PATH"), env_m.all().PATH)
    end)
end)

describe("exposure check", function()
    local shipped = assert(loader.load({ dir = ".", env = {} }))

    local function check(server, auth)
        return options.check_exposure({ Server = server, Auth = auth })
    end

    it("accepts the shipped config, which binds loopback", function()
        assert.is_nil(options.check_exposure(shipped))
        assert.are.equal("127.0.0.1", shipped.Server.Host)
    end)

    it("refuses the shipped credential on a reachable address", function()
        assert.is_truthy(check({ Host = "0.0.0.0" }, shipped.Auth):find("default password"))
        assert.is_truthy(check({ Host = "0.0.0.0" }, { Users = {
            { Username = "a", Password = "admin" } } }):find("default password"))
    end)

    it("refuses an open broker on a reachable address", function()
        assert.is_truthy(check({ Host = "10.0.0.1" }, {}):find("no credentials"))
        assert.is_truthy(check({}, {}):find("no credentials"))
    end)

    it("accepts a real credential, loopback, or an explicit override", function()
        assert.is_nil(check({ Host = "0.0.0.0" }, { Username = "a", Password = "long enough" }))
        assert.is_nil(check({ Host = "127.0.0.1" }, {}))
        assert.is_nil(check({ Host = "::1" }, {}))
        assert.is_nil(check({ Host = "0.0.0.0", AllowInsecure = true }, {}))
        assert.is_truthy(check({ Host = "127.evil.example" }, {}))
    end)
end)
