local socket  = require("socket")
local metrics = require("src.metrics")
local proto   = require("src.wire.protocol")
local MetricsHttp = require("src.server.metrics_http")
local harness = require("spec.server.harness")

local DIR = "/tmp/moonmq_connection_limits_test"

describe("connection limits", function()
    before_each(function() harness.rmdir(DIR) end)
    after_each(function() harness.rmdir(DIR) end)

    it("refuses a large frame from a peer that has not logged in", function()
        harness.with_broker({ data_dir = DIR }, function(server)
            local raw = assert(socket.connect("127.0.0.1", server.port))
            assert(raw:send(string.pack(">I4", 512 * 1024)))
            server.reactor:sleep(0.2)
            raw:settimeout(0)
            local head = assert(raw:receive(4))
            local _, _, payload = proto.parse_frame(raw:receive((string.unpack(">I4", head))))
            assert.are.equal(proto.ERR_FRAME_TOO_LARGE, proto.decode_error(payload).code)
            raw:close()
        end)
    end)

    it("still takes a large frame after login", function()
        harness.with_broker({ data_dir = DIR }, function(_, connect)
            local c = assert(connect())
            assert(c:create_topic("orders", 1))
            local records = {}
            for i = 1, 10 do records[i] = { key = "k", value = ("x"):rep(50000) } end
            assert.are.equal(10, #assert(c:produce_batch("orders", records)))
        end)
    end)

    it("caps concurrent metrics requests", function()
        harness.with_reactor(function(r)
            local port = harness.port()
            assert(MetricsHttp.new({ reactor = r, port = port, max_connections = 2 }):start())
            local socks = {}
            for i = 1, 3 do
                socks[i] = assert(socket.connect("127.0.0.1", port))
                r:sleep(0.05)
            end
            socks[3]:settimeout(0)
            local _, err = socks[3]:receive(1)
            assert.are.equal("closed", err)
            assert(socks[1]:send("GET /health HTTP/1.1\r\n\r\n"))
            r:sleep(0.1)
            socks[1]:settimeout(0)
            assert.is_truthy(assert(socks[1]:receive("*l")):find("200", 1, true))
        end)
    end)

    it("does not send internals when a snapshot fails", function()
        local out = {}
        local sock = { settimeout = function() end, close = function() end,
            receive = function() return "GET /stats HTTP/1.1\r\n\r\n" end,
            send = function(_, d) out[#out + 1] = d; return #d end }
        MetricsHttp.new({ reactor = require("src.net.reactor").new(),
            server = { snapshot = function() error("secret /srv/path") end } })
            :_handle(sock, "peer", "ip")
        assert.is_truthy(table.concat(out):find("500", 1, true))
        assert.is_nil(table.concat(out):find("secret", 1, true))
    end)

    it("reports pending bytes back down to zero once they are sent", function()
        harness.with_broker({ data_dir = DIR }, function(server, connect)
            assert(connect())
            server.reactor:sleep(0.1)
            local _, conn = next(server.connections_by_id)
            assert.are.equal(0,
                metrics.gauges['moonmq_pending_bytes{conn="' .. conn.id_short .. '"}'])
        end)
    end)

    it("keeps a member that rejoined elsewhere when its old connection goes", function()
        harness.with_broker({ data_dir = DIR }, function(server, connect)
            local old = assert(connect())
            assert(old:create_topic("orders", 1))
            assert(old:join_group("g", { "orders" }, "worker-1"))
            local new = assert(connect())
            assert(new:join_group("g", { "orders" }, "worker-1"))
            old:close()
            server.reactor:sleep(0.2)
            assert.is_true(new:group_heartbeat())
            new:close()
            server.reactor:sleep(0.2)
            assert.is_false(server.coordinator:member_alive("g", "worker-1"))
        end)
    end)
end)
