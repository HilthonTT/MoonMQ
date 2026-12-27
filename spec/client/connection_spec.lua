local socket  = require("socket")
local proto   = require("src.wire.protocol")
local uuid    = require("src.core.uuid")
local Client  = require("src.client")
local tls_m   = require("src.io.tls")
local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_client_connection_test"

-- A socket that replays a script: strings are data, false is a timeout.
local function scripted(script, timeout_err)
    local s = { sent = {} }
    function s.settimeout() end
    function s:close() self.was_closed = true end
    function s:send(d) self.sent[#self.sent + 1] = d; return #d end
    function s:receive(n)
        local head = script[1]
        if head == nil then return nil, "closed", "" end
        if head == false then table.remove(script, 1); return nil, timeout_err or "timeout", "" end
        if type(head) == "function" then head = head(self); script[1] = head end
        if #head > n then script[1] = head:sub(n + 1); return head:sub(1, n) end
        table.remove(script, 1)
        if #head < n then return nil, "timeout", head end
        return head
    end
    return s
end

local function client(sock, fields)
    local c = setmetatable({ sock = sock, closed = false, timeout = 0.3, next_seq = {},
        unacked = {}, pushed = {}, pushed_head = 1, compression = 0 }, Client)
    for k, v in pairs(fields or {}) do c[k] = v end
    return c
end

local function correl_of(sock) return sock.sent[#sock.sent]:sub(6, 21) end

describe("client connection handling", function()
    it("says goodbye when it closes", function()
        local sock = scripted({})
        client(sock):close()
        assert.are.equal(1, #sock.sent)
        assert.are.equal(proto.OP_GOODBYE, (harness.unframe(sock.sent[1])))
        assert.is_true(sock.was_closed)
    end)

    it("closes the socket when the stream can no longer be trusted", function()
        local sock = scripted({ string.pack(">I4", 1 << 30) })
        local c = client(sock)
        assert.is_nil((c:list_topics()))
        assert.is_true(c.closed)
        assert.is_true(sock.was_closed)

        sock = scripted({})
        sock.send = function() return nil, "timeout", 3 end
        c = client(sock)
        assert.is_nil((c:list_topics()))
        assert.is_true(c.closed)
    end)

    it("reports why the broker hung up", function()
        local bye = proto.encode_error(uuid.ZERO, proto.ERR_INTERNAL, "server shutting down")
        local _, err = client(scripted({ bye })):list_topics()
        assert.is_truthy(err:find("server shutting down", 1, true))
        _, err = client(scripted({ bye })):next_record(0.2)
        assert.is_truthy(err:find("server shutting down", 1, true))
    end)

    it("gives up on a reply that never comes even while heartbeats do", function()
        local sock = scripted({})
        sock.receive = function(self, n)
            socket.sleep(0.02)
            self.buf = (self.buf and #self.buf > 0) and self.buf
                or proto.encode_heartbeat_req(uuid.bytes())
            local out = self.buf:sub(1, n)
            self.buf = self.buf:sub(n + 1)
            self.reads = (self.reads or 0) + 1
            if self.reads > 200 then return nil, "closed", "" end
            return out
        end
        local c = client(sock)
        local _, err = c:list_topics()
        assert.are.equal("timeout", err)
        assert.is_true(c.reply_lost)
    end)

    it("keeps records pushed while it waits for another reply", function()
        local rec = proto.encode_record(uuid.ZERO, "orders", 1, 7, 0, "k", "v")
        local c = client(scripted({ rec, function(s) return proto.encode_ok(correl_of(s)) end }))
        assert.is_true(c:commit("orders", 1, 7))
        local got = assert(c:next_record(0.1))
        assert.are.equal("v", got.value)
        assert.are.equal(7, got.offset)
    end)

    it("treats a TLS read that timed out as no record yet", function()
        local rec = proto.encode_record(uuid.ZERO, "orders", 1, 7, 0, "k", "v")
        local c = client(scripted({ false, false, rec }, "wantread"))
        assert.are.equal("v", assert(c:next_record(1)).value)
    end)

    it("refuses an unknown mechanism instead of sending the password", function()
        local c, err = Client.new({ host = "127.0.0.1", port = 1, username = "u",
            password = "p", mechanism = "scram-sha256" })
        assert.is_nil(c)
        assert.is_truthy(err:find("unknown mechanism", 1, true), err)
    end)

    it("does not reuse a sequence number for a different record", function()
        local sock = scripted({ false })
        local c = client(sock, { pid = 9, epoch = 0 })
        local _, err = c:produce("orders", "k", "first")
        assert.are.equal("timeout", err)
        _, err = c:produce("orders", "k", "second")
        assert.is_truthy(err:find("unknown", 1, true), err)
        assert.are.equal(1, #sock.sent)

        -- The same record is the retry the sequence number exists for.
        local script = {}
        sock.receive = function(self, n)
            if #script == 0 then script[1] = proto.encode_produce_ack(correl_of(self), 1, 0) end
            local out = script[1]:sub(1, n)
            script[1] = script[1]:sub(n + 1)
            return out
        end
        assert.are.equal(0, assert(c:produce("orders", "k", "first")).offset)
        assert.are.equal(1, c.next_seq.orders)
    end)
end)

describe("client on a reactor", function()
    it("times out instead of holding a coroutine forever", function()
        harness.with_reactor(function(r)
            local port = harness.port()
            local listener = assert(socket.bind("127.0.0.1", port))
            local ticks, busy = 0, true
            r:spawn(function() while busy do ticks = ticks + 1; r:sleep(0.02) end end)
            local t0 = socket.gettime()
            local c, err = Client.new({ host = "127.0.0.1", port = port, reactor = r, timeout = 0.3 })
            busy = false
            assert.is_nil(c)
            assert.is_truthy(err:find("timeout", 1, true), err)
            assert.is_true(socket.gettime() - t0 < 2)
            assert.is_true(ticks > 5)
            listener:close()
        end, 3)
    end)

    it("honours the next_record timeout and keeps its place in the stream", function()
        harness.rmdir(DIR)
        harness.with_broker({ data_dir = DIR }, function(_, connect)
            local c = assert(connect())
            assert(c:create_topic("orders", 1))
            assert(c:subscribe("orders", "g"))
            local t0 = socket.gettime()
            local _, err = c:next_record(0.2)
            assert.are.equal("timeout", err)
            assert.is_true(socket.gettime() - t0 < 1)
            assert(assert(connect()):produce("orders", "k", "v"))
            assert.are.equal("v", assert(c:next_record(2)).value)
        end)
        harness.rmdir(DIR)
    end)

    it("connects through a name with several addresses", function()
        harness.with_reactor(function(r)
            local port = harness.port()
            local listener = assert(socket.bind("127.0.0.1", port))
            local real = socket.dns.getaddrinfo
            socket.dns.getaddrinfo = function()
                return { { addr = "::1", family = "inet6" }, { addr = "127.0.0.1", family = "inet" } }
            end
            local _, err = Client.new({ host = "broker", port = port, reactor = r, timeout = 0.2 })
            socket.dns.getaddrinfo = real
            assert.is_truthy(err:find("read welcome", 1, true), err)
            listener:close()
        end)
    end)
end)

describe("client TLS handshake", function()
    it("gives up after handshake_timeout, not the longer socket timeout", function()
        if not tls_m.available then return end
        local port = harness.port()
        local listener = assert(socket.bind("127.0.0.1", port))
        local t0 = socket.gettime()
        local c = Client.new({ host = "127.0.0.1", port = port, timeout = 4,
            tls = { insecure = true, handshake_timeout = 0.3 } })
        assert.is_nil(c)
        assert.is_true(socket.gettime() - t0 < 2)
        listener:close()
    end)
end)

describe("group descriptions", function()
    it("decodes a group with more offsets and members than one topic has", function()
        local desc = { group_id = "g", state = "stable", members = {}, offsets = {} }
        for i = 1, 300 do desc.members[i] = { member_id = "m" .. i, assignment = {} } end
        for i = 1, 2048 do
            desc.offsets[i] = { topic = "t" .. (i % 2), partition = i, offset = i }
        end
        local _, _, payload = harness.unframe(proto.encode_group_description(uuid.bytes(), desc))
        local got = assert(proto.decode_group_description(payload))
        assert.are.equal(300, #got.members)
        assert.are.equal(2048, #got.offsets)
        assert.is_nil((proto.decode_group_list(string.pack(">I4", 0xFFFFFFFF))))
    end)
end)
