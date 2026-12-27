local socket  = require("socket")
local Client  = require("src.client")
local Pool    = require("src.gateway.pool")
local routes  = require("src.gateway.routes")
local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_gateway_pool_test"

describe("gateway pool", function()
    local real_new = Client.new
    after_each(function() Client.new = real_new end)

    local function fake(connects)
        return function(opts)
            connects.n = (connects.n or 0) + 1
            if connects.hook then
                local c, err = connects.hook(connects.n, opts)
                if err then return nil, err end
                if c then return c end
            end
            return { id = connects.n, close = function(self) self.closed = true end }
        end
    end

    it("wakes a waiter when the connection it waits behind cannot be made", function()
        local results = {}
        harness.with_reactor(function(r)
            local connects = { hook = function(n)
                r:sleep(0.05)
                if n == 1 then return nil, "refused" end
            end }
            local pool = Pool.new({ reactor = r, max = 1 })
            Client.new = fake(connects)
            for i = 1, 2 do
                r:spawn(function() results[i] = { pool:with(function(c) return c.id end) } end)
            end
            r:sleep(0.4)
            assert.are.equal(1, pool.active)
        end)
        assert.are.same({ nil, "refused" }, results[1])
        assert.are.same({ 2 }, results[2])
    end)

    it("gives the slot back when connecting raises", function()
        harness.with_reactor(function(r)
            local pool = Pool.new({ reactor = r, max = 1 })
            Client.new = function() error("secret path") end
            local ok, err = pool:with(function() return true end)
            assert.is_nil(ok)
            assert.is_nil(err:find("secret", 1, true))
            assert.are.equal(0, pool.active)
        end)
    end)

    it("discards a client that lost a reply", function()
        harness.with_reactor(function(r)
            local pool = Pool.new({ reactor = r, max = 1 })
            Client.new = fake({})
            local first, second
            pool:with(function(c) first = c; c.reply_lost = true; return nil, "timeout" end)
            pool:with(function(c) second = c; return true end)
            assert.is_true(first.closed)
            assert.is_not.equal(first, second)
        end)
    end)

    it("keeps a clean client and discards one that raised or served a consumer", function()
        harness.with_reactor(function(r)
            local connects = {}
            local pool = Pool.new({ reactor = r, max = 2 })
            Client.new = fake(connects)
            local seen = {}
            local function take(c) seen[#seen + 1] = c; return true end
            pool:with(take)
            pool:with(function(c) take(c); c.reply_lost = true end)
            pool:with(function(c) take(c); error("boom") end)
            pool:with_consumer(take)
            pool:with(take)
            assert.are.equal(seen[1], seen[2])
            for i = 2, 4 do
                assert.is_true(seen[i].closed)
                assert.is_not.equal(seen[i], seen[i + 1])
            end
            assert.are.equal(1, pool.active)
        end)
    end)

    it("retires idle connections and ones the broker has spoken on", function()
        harness.with_reactor(function(r)
            local port = harness.port()
            local listener = assert(socket.bind("127.0.0.1", port))
            local peers = {}
            local pool = Pool.new({ reactor = r, max = 1, idle_timeout = 0.2 })
            Client.new = function()
                local sock = assert(socket.connect("127.0.0.1", port))
                peers[#peers + 1] = assert(listener:accept())
                return { sock = sock, close = function(self) self.closed = true; sock:close() end }
            end
            local function id() return pool:with(function(c) return c end) end
            local a = id()
            assert.are.equal(a, id())
            peers[1]:close()
            r:sleep(0.05)
            local b = id()
            assert.is_not.equal(a, b)
            r:sleep(0.25)
            assert.is_not.equal(b, id())
            assert.are.equal(1, pool.active)
            listener:close()
        end)
    end)

    it("serves different groups and topics against a real broker", function()
        harness.rmdir(DIR)
        harness.with_broker({ data_dir = DIR }, function(server)
            local pool = Pool.new({ reactor = server.reactor, max = 1, host = "127.0.0.1",
                port = server.port, username = "u", password = "p", timeout = 5 })
            local json = require("dkjson")
            local function post(path, body)
                local status, _, out = routes.route(
                    { method = "POST", path = path, body = json.encode(body) }, pool)
                assert(status < 300, out)
                return json.decode(out)
            end
            post("/topics", { name = "a", partitions = 1 })
            post("/topics", { name = "b", partitions = 1 })
            post("/topics/a/records", { key = "k", value = "a1" })
            post("/topics/b/records", { key = "k", value = "b1" })

            assert.are.equal("a1", post("/topics/a/records/fetch", { group = "g1" })[1].value)
            assert.are.equal("a1", post("/topics/a/records/fetch", { group = "g2" })[1].value)

            -- A record of topic a must not come back, committed, from topic b.
            post("/topics/a/records", { key = "k", value = "a2" })
            local got = post("/topics/b/records/fetch", { group = "g1" })
            assert.are.equal(1, #got)
            assert.are.equal("b1", got[1].value)

            -- A rewind has to be visible to the next fetch.
            assert.are.equal("a2", post("/topics/a/records/fetch", { group = "g1" })[1].value)
            post("/topics/a/commits", { group = "g1", partition = 1, offset = 0 })
            assert.are.equal("a1", post("/topics/a/records/fetch", { group = "g1" })[1].value)
        end)
        harness.rmdir(DIR)
    end)
end)
