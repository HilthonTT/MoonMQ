local socket  = require("socket")
local Reactor = require("src.net.reactor")
local harness = require("spec.server.harness")

describe("Reactor timers", function()
    it("resumes a coroutine once when another timer releases it in the same pass", function()
        local r = Reactor.new()
        local socks = { {}, {} }
        local wakes = { 0, 0 }
        local due = socket.gettime() + 0.02
        for i = 1, 2 do
            r:spawn(function()
                r:wait_readable(socks[i], due)
                wakes[i] = wakes[i] + 1
                -- Whichever runs first wakes the other, as Connection:close does.
                r:release(socks[3 - i])
                coroutine.yield()
                wakes[i] = wakes[i] + 1
            end)
        end
        r:spawn(function() r:sleep(0.3); r:stop() end)
        -- select cannot watch the stand-in sockets, only the timers matter.
        r._drop_unwatchable = function() end
        local real = socket.select
        socket.select = function(_, _, t) socket.sleep(math.min(t, 0.01)); return {}, {} end
        local ok, err = pcall(r.run, r)
        socket.select = real
        assert(ok, err)
        assert.are.same({ 1, 1 }, wakes)
    end)

    it("does not cut short a sleep started in the same pass", function()
        local r = Reactor.new()
        local cos, slept = {}, {}
        local function body(i)
            r:sleep(0.02)
            if not slept[3 - i] and not slept[i] then
                slept[i] = "first"
                -- Hand the other coroutine a later wake-up.
                r.timer_waiters[cos[3 - i]] = socket.gettime() + 0.2
                slept.at = socket.gettime()
            else
                slept.gap = socket.gettime() - slept.at
                r:stop()
            end
        end
        for i = 1, 2 do cos[i] = r:spawn(body, i) end
        r:spawn(function() r:sleep(1); r:stop() end)
        r:run()
        assert.is_true(slept.gap >= 0.15, "woke after " .. tostring(slept.gap))
    end)
end)

describe("Reactor listeners", function()
    it("stops accepting without stopping the loop", function()
        local accepted = 0
        harness.with_reactor(function(r)
            local port = harness.port()
            assert(r:listen("127.0.0.1", port, function(s) accepted = accepted + 1; s:close() end))
            r:sleep(0.05)
            local a = assert(socket.connect("127.0.0.1", port))
            r:sleep(0.05)
            r:close_listeners()
            r:sleep(0.05)
            assert.is_nil((socket.connect("127.0.0.1", port)))
            a:close()
        end)
        assert.are.equal(1, accepted)
    end)

    it("bounds the TLS handshakes one address can hold open", function()
        harness.with_reactor(function(r)
            local port = harness.port()
            r.tls_handshake = function(_, sock)
                r:sleep(1)
                sock:close()
                return nil, "slow"
            end
            assert(r:listen("127.0.0.1", port, function() end,
                { tls = { params = {} }, max_handshakes_per_ip = 2 }))
            local socks = {}
            for i = 1, 4 do socks[i] = assert(socket.connect("127.0.0.1", port)) end
            r:sleep(0.3)
            local refused = 0
            for i = 1, 4 do
                socks[i]:settimeout(0)
                local _, err = socks[i]:receive(1)
                if err == "closed" then refused = refused + 1 end
                socks[i]:close()
            end
            assert.are.equal(2, refused)
        end)
    end)
end)
