-- Bounded pool of broker connections shared by the gateway's requests.
local socket = require("socket")
local Client = require("src.client")
local log    = require("src.log.logger").get("gateway")

local Pool = {}
Pool.__index = Pool

-- Nobody reads a pooled connection, so the broker's heartbeats go unanswered
-- and it hangs up. Retire idle ones before the first heartbeat (30 s) is due.
local DEFAULT_IDLE_S = 20

function Pool.new(opts)
    return setmetatable({
        opts      = opts,
        reactor   = opts.reactor,
        max       = opts.max or 8,
        idle_s    = opts.idle_timeout or DEFAULT_IDLE_S,
        available = {},
        active    = 0,
        waiters   = {},
    }, Pool)
end

-- The slot a connection held is free again: let the longest waiter retry.
function Pool:_wake()
    if #self.waiters > 0 then
        self.reactor:schedule(table.remove(self.waiters, 1))
    end
end

function Pool:_discard(c)
    pcall(c.close, c)
    self.active = self.active - 1
end

-- An idle connection has nothing to say. If it is readable, that is a
-- heartbeat, an error or a hang-up, and it must not serve a request.
local function quiet(c)
    if not c.sock then return true end
    local ok, readable = pcall(socket.select, { c.sock }, nil, 0)
    return ok and #readable == 0
end

function Pool:acquire()
    local co = assert(coroutine.running(), "Pool:acquire needs a coroutine")
    -- Loop rather than "wait once": a wakeup only means the pool *changed*.
    -- The released client may have been closed (so nothing went back to
    -- `available`, but a slot opened up), or another request may have taken
    -- it between the schedule and our resume. Either way, re-evaluate.
    while true do
        while #self.available > 0 do
            local entry = table.remove(self.available)
            local c = entry.client
            if not c.closed and socket.gettime() - entry.since < self.idle_s
                and quiet(c) then
                return c
            end
            self:_discard(c)
        end

        if self.active < self.max then
            self.active = self.active + 1
            local ok, c, err = pcall(Client.new, self.opts)
            if ok and c then return c end
            self.active = self.active - 1
            self:_wake()
            if not ok then
                log:error("connecting to the broker failed: %s", tostring(c))
                return nil, "broker connection failed"
            end
            return nil, err
        end

        table.insert(self.waiters, co)
        coroutine.yield()
    end
end

function Pool:release(c, discard)
    if not c then return end

    if c.closed or c.reply_lost or discard then
        self:_discard(c)
    else
        table.insert(self.available, { client = c, since = socket.gettime() })
    end
    self:_wake()
end

local function run(self, fn, discard)
    local c, err = self:acquire()
    if not c then return nil, err end
    local ok, result, oerr = pcall(fn, c)
    self:release(c, discard or not ok)
    if not ok then
        log:error("broker request failed: %s", tostring(result))
        return nil, "broker request failed"
    end
    return result, oerr
end

-- For requests that leave nothing behind on the connection.
function Pool:with(fn)
    return run(self, fn, false)
end

-- For requests that join a consumer group. The broker binds a connection to
-- one group for life, delivers every topic it ever fetched, and keeps its own
-- read positions, so reusing it would refuse other groups, mix topics and
-- ignore offsets committed elsewhere. The connection is closed afterwards.
function Pool:with_consumer(fn)
    return run(self, fn, true)
end

return Pool
