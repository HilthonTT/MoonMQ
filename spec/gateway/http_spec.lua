local socket  = require("socket")
local Gateway = require("src.gateway")
local Log     = require("src.log.logger")
local harness = require("spec.server.harness")

local AUTH = "Authorization: Bearer t0k\r\n"

-- Sends each request to a gateway on a live reactor; returns raw responses.
local function exchange(requests, setup, wait)
    local out = {}
    harness.with_reactor(function(r)
        local gw = assert(Gateway.new({ token = "t0k", port = harness.port(),
            pool_opts = { host = "127.0.0.1", port = 1 } }))
        gw.reactor = r
        gw.pool = { with = function(_, fn) return fn({
                        list_topics = function() return { "a" } end }) end }
        if setup then setup(gw) end
        assert(r:listen("127.0.0.1", gw.port, function(s, p) gw:_accept(s, p) end))
        for i, request in ipairs(requests) do
            local c = assert(socket.connect("127.0.0.1", gw.port))
            assert(c:send(request))
            local parts, deadline = {}, socket.gettime() + (wait or 2)
            c:settimeout(0)
            while socket.gettime() < deadline do
                local data, err, partial = c:receive(4096)
                parts[#parts + 1] = data or partial
                if err == "closed" then parts.closed = true; break end
                r:sleep(0.01)
            end
            out[i] = table.concat(parts)
            out[i .. "closed"] = parts.closed
            c:close()
        end
    end, 40)
    return out
end

local function status(response) return tonumber(response:match("^HTTP/1%.1 (%d+)")) end

describe("gateway request parsing", function()
    local cases = {
        { "negative Content-Length",   400, "Content-Length: -1\r\n" },
        { "fractional Content-Length", 400, "Content-Length: 1.5\r\n" },
        { "hex Content-Length",        400, "Content-Length: 0x10\r\n" },
        { "empty Content-Length",      400, "Content-Length:\r\n" },
        { "duplicate Content-Length",  400, "Content-Length: 0\r\nContent-Length: 5\r\n" },
        { "repeated Content-Length",   400, "Content-Length: 0\r\nContent-Length: 0\r\n" },
        { "chunked body",              501, "Transfer-Encoding: chunked\r\n" },
        { "both framings",             501, "Content-Length: 0\r\nTransfer-Encoding: chunked\r\n" },
        { "oversized body",            413, "Content-Length: 99999999\r\n" },
        { "absurd body",               413, "Content-Length: " .. ("9"):rep(40) .. "\r\n" },
        { "oversized headers",         431, "X-Pad: " .. ("a"):rep(20000) .. "\r\n" },
        { "folded header",             400, "X-A: b\r\n c\r\n" },
        { "space before the colon",    400, "Content-Length : 5\r\n" },
    }
    it("answers malformed and oversized requests instead of hanging up", function()
        local requests = {}
        for i, case in ipairs(cases) do
            requests[i] = "GET /topics HTTP/1.1\r\n" .. AUTH .. case[3] .. "\r\n"
        end
        local got = exchange(requests)
        for i, case in ipairs(cases) do
            assert.are.equal(case[2], status(got[i]), case[1])
        end
    end)

    it("handles a request with no headers and a bad request line", function()
        local got = exchange({ "GET /healthz HTTP/1.1\r\n\r\n",
                               "GET /topics HTTP/1.1\r\n\r\n",
                               "nonsense\r\n\r\n" })
        assert.are.equal(200, status(got[1]))
        assert.are.equal(401, status(got[2]))
        assert.are.equal(400, status(got[3]))
    end)

    it("ignores bytes past Content-Length", function()
        local seen
        exchange({ "GET /topics HTTP/1.1\r\n" .. AUTH .. "Content-Length: 2\r\n\r\nabEXTRA" },
            function(gw)
                gw._dispatch = function(_, req) seen = req.body; return 200, "text/plain", "" end
            end)
        assert.are.equal("ab", seen)
    end)

    it("serves liveness without a token and says nothing else", function()
        local got = exchange({ "GET /healthz HTTP/1.1\r\nHost: x\r\n\r\n",
                               "GET /healthz/ HTTP/1.1\r\nHost: x\r\n\r\n",
                               "POST /healthz HTTP/1.1\r\nHost: x\r\n\r\n" })
        assert.are.equal(200, status(got[1]))
        assert.are.equal("ok\n", got[1]:match("\r\n\r\n(.*)$"))
        assert.are.equal(401, status(got[2]))
        assert.are.equal(401, status(got[3]))
    end)

    it("refuses a missing token without waiting for the body", function()
        local got = exchange({ "POST /topics HTTP/1.1\r\nContent-Length: 1000000\r\n\r\nabc" })
        assert.are.equal(401, status(got[1]))
    end)

    it("logs a handler crash and answers without details", function()
        local lines = {}
        Log.configure({ sink = { write = function(_, l) lines[#lines + 1] = l end } })
        local got = exchange({ "GET /topics HTTP/1.1\r\n" .. AUTH .. "\r\n" }, function(gw)
            gw._dispatch = function() error("secret at /srv/path") end
        end)
        Log.configure({})
        assert.are.equal(500, status(got[1]))
        assert.is_nil(got[1]:find("secret", 1, true))
        assert.is_truthy(table.concat(lines):find("secret at /srv/path", 1, true))
    end)

    it("drops a client that never finishes its headers", function()
        local got = exchange({ "GET /topics HTTP/1.1\r\nX-Slow: " }, nil, 12)
        assert.is_true(got["1closed"])
        assert.are.equal(408, status(got[1]))
    end)
end)

describe("bin/gateway.lua", function()
    it("starts when run directly, not only through make", function()
        local out = io.popen("MOONMQ_GATEWAY_TOKEN= timeout 3 "
            .. "lua5.4 bin/gateway.lua 2>&1; echo done"):read("a")
        assert.is_truthy(out:find("[gateway]", 1, true), out)
    end)
end)
