local Parser  = require("src.repl.sql.parser")
local Session = require("src.repl.sql.executor")

local function connected(client, opts)
    local connects = 0
    local s = Session.new({ client_factory = function()
        connects = connects + 1
        client.closed = false
        return client
    end })
    assert(s:execute({ type = "connect" }).ok)
    return s, function() return connects end, opts
end

describe("MQL input the broker could never accept", function()
    it("is a syntax error with a position, not a crash", function()
        for _, src in ipairs({
            "CREATE TOPIC a PARTITIONS 99999999999999999999;",
            "CREATE TOPIC a PARTITIONS 5000000000;",
            "ALTER TOPIC a PARTITIONS 0;",
            "FETCH FROM a LIMIT 4294967296;",
            "COMMIT a PARTITION 1 OFFSET 99999999999999999999;",
            "CONNECT HOST 'h' PORT 70000;",
        }) do
            local stmts, err = Parser.parse(src)
            assert.is_nil(stmts, src)
            assert.is_number(err.col)
        end
        assert.is_truthy(Parser.parse("COMMIT a PARTITION 1 OFFSET 9223372036854775807;"))
    end)

    it("reports a client that raises instead of ending the console", function()
        local s = connected({ close = function() end,
            create_partitions = function() error("total must be a positive integer") end })
        local res = s:execute({ type = "alter_partitions", name = "a", partitions = 0 })
        assert.is_false(res.ok)
        assert.are.equal("total must be a positive integer", res.error)
    end)

    it("does not send a produce that timed out a second time", function()
        local sent = 0
        local s = connected({ close = function() end,
            produce = function() sent = sent + 1; return nil, "timeout" end })
        assert.is_false(s:execute({ type = "produce", topic = "a", key = "", value = "v" }).ok)
        assert.are.equal(1, sent)
    end)

    it("reconnects when the broker closed the idle connection with a reason", function()
        local client = { close = function() end }
        local n = 0
        client.list_topics = function(self)
            n = n + 1
            if n == 1 then
                self.closed = true
                return nil, "deadline exceeded"
            end
            return { "a" }
        end
        local s, connects = connected(client)
        assert.is_true(s:execute({ type = "list_topics" }).ok)
        assert.are.equal(2, connects())
    end)
end)
