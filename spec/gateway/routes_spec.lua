local json   = require("dkjson")
local routes = require("src.gateway.routes")

describe("gateway routes", function()
    local calls, pool

    before_each(function()
        calls = {}
        local client = setmetatable({}, { __index = function(_, name)
            return function(_, ...)
                calls[#calls + 1] = { name, ... }
                if name == "produce" then return { partition = 1, offset = 0 } end
                if name == "fetch" then return {} end
                return true
            end
        end })
        local function run(_, fn) return fn(client) end
        pool = { with = run, with_consumer = run }
    end)

    local function post(path, body)
        local status, _, out = routes.route({ method = "POST", path = path, body = body }, pool)
        return status, json.decode(out)
    end

    it("answers 400 to JSON that is not an object", function()
        for _, path in ipairs({ "/topics", "/topics/t/records", "/topics/t/records/fetch",
                                "/topics/t/commits" }) do
            for _, body in ipairs({ "5", '"x"', "true", "null", "[]", "[1]", "", "{",
                                    '{"a":1} trailing', ("["):rep(200000) }) do
                assert.are.equal(400, (post(path, body)), path .. " " .. body:sub(1, 20))
            end
        end
        assert.are.equal(0, #calls)
    end)

    it("accepts only integers in range", function()
        local bad = { "0", "-1", "1.5", "1e999", "-1e999", "1025", '"3"', "null", "1e300" }
        for _, v in ipairs(bad) do
            assert.are.equal(400, (post("/topics", '{"name":"a","partitions":' .. v .. "}")), v)
            assert.are.equal(400, (post("/topics/t/commits",
                '{"group":"g","offset":0,"partition":' .. v .. "}")), v)
        end
        for _, v in ipairs({ "-1", "1.5", "1e999", '"3"', "10001" }) do
            assert.are.equal(400, (post("/topics/t/records/fetch",
                '{"group":"g","max":' .. v .. "}")), v)
        end
        for _, v in ipairs({ "-1", "0.5", "1e999", "1e19", "null" }) do
            assert.are.equal(400, (post("/topics/t/commits",
                '{"group":"g","partition":1,"offset":' .. v .. "}")), v)
        end
        assert.are.equal(0, #calls)

        assert.are.equal(201, (post("/topics", '{"name":"a","partitions":3}')))
        assert.are.equal(200, (post("/topics/t/records/fetch", '{"group":"g"}')))
        assert.are.equal(200, (post("/topics/t/commits", '{"group":"g","partition":1,"offset":0}')))
        assert.are.same({ "create_topic", "a", 3 }, calls[1])
        assert.are.same({ "fetch", "t", "g", 100 }, calls[2])
        assert.are.same({ "commit", "t", 1, 0 }, calls[4])
    end)

    it("percent-decodes the topic", function()
        assert.are.equal(200, (post("/topics/orders%2Eeu%2dwest/records?x=1", '{"key":"","value":"v"}')))
        assert.are.equal("orders.eu-west", calls[1][2])
        assert.are.equal(400, (post("/topics/bad%zz/records", '{"key":"","value":"v"}')))
        assert.are.equal(400, (post("/topics/bad%2/records", '{"key":"","value":"v"}')))
        assert.are.equal(1, #calls)
    end)
end)
