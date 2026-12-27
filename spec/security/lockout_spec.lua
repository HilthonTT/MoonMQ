local auth    = require("src.security.auth")
local users_m = require("src.security.users")

local function hash(pw) return auth.hash_password(pw, { iterations = 1 }) end

describe("login lockout", function()
    local store

    before_each(function()
        store = assert(users_m.load({ Users = {
            { Username = "admin", PasswordHash = hash("root"), Superuser = true },
            { Username = "mallory", PasswordHash = hash("mine") },
        } }))
    end)

    local function authenticator(opts)
        opts = opts or {}
        opts.store = store
        opts.max_failures = opts.max_failures or 3
        return auth.authenticator(opts)
    end

    it("is not reset by logging in as somebody else", function()
        local a = authenticator()
        for _ = 1, 3 do
            assert.is_false((a:verify("admin", "guess", "ip")))
            a:verify("mallory", "mine", "ip")
        end
        assert.is_true((a:is_banned("ip")))
    end)

    it("forgives a user's own typos", function()
        local a = authenticator()
        for _ = 1, 3 do
            a:verify("mallory", "typo", "ip")
            a:verify("mallory", "typo", "ip")
            assert.is_true((a:verify("mallory", "mine", "ip")))
        end
        assert.is_false((a:is_banned("ip")))
        assert.are.equal(0, a.failures_n)
    end)

    it("does not let an in-flight login lift or outrun a ban", function()
        local a = authenticator({ max_inflight = 8 })
        -- Stands in for the pure-Lua derivation, which yields to the reactor.
        local real = auth.verify_password
        auth.verify_password = function() coroutine.yield(); return true end
        local ok, err
        local co = coroutine.create(function() ok, err = a:verify("mallory", "mine", "ip") end)
        assert(coroutine.resume(co))
        auth.verify_password = real
        for _ = 1, 3 do a:note_failure("ip", "admin") end
        assert(coroutine.resume(co))
        assert.is_false(ok)
        assert.is_truthy(err:find("banned", 1, true))
        assert.is_true((a:is_banned("ip")))
    end)

    it("keeps an active ban when a success is noted", function()
        local a = authenticator()
        for _ = 1, 3 do a:note_failure("ip", "admin") end
        a:note_success("ip", "mallory")
        a:note_success("ip", "admin")
        assert.is_true((a:is_banned("ip")))
    end)

    it("stays bounded when every tracked address is banned", function()
        local a = authenticator({ max_failures = 1, max_failure_entries = 100 })
        for i = 1, 500 do a:note_failure("ip" .. i, "x") end
        assert.is_true(a.failures_n <= 100)
        local n = 0
        for _ in pairs(a.failures) do n = n + 1 end
        assert.are.equal(a.failures_n, n)
        assert.is_true((a:is_banned("ip500")))
    end)

    it("sweeps stale entries on a broker that only sees SCRAM logins", function()
        local a = authenticator({ failure_window = 0.001 })
        a:note_failure("old", "x")
        require("socket").sleep(0.01)
        a.last_sweep = 0
        a:note_failure("new", "x")
        assert.is_nil(a.failures.old)
    end)
end)
