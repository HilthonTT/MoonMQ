-- Bounded pool of broker connections shared by the gateway's requests.
local Client = require("src.client")

local Pool = {}
Pool.__index = Pool

function Pool.new(opts)
    return setmetatable({
        opts      = opts,
        reactor   = opts.reactor,
        max       = opts.max or 8,
        available = {},
        active    = 0,
        waiters   = {},
    }, Pool)
end

function Pool:acquire()
    local co = assert(coroutine.running(), "Pool:acquire needs a coroutine")
    -- Loop rather than "wait once": a wakeup only means the pool *changed*.
    -- The released client may have been closed (so nothing went back to
    -- `available`, but a slot opened up), or another request may have taken
    -- it between the schedule and our resume. Either way, re-evaluate.
    while true do
        while #self.available > 0 do
            local c = table.remove(self.available)
            if not c.closed then return c end
            self.active = self.active - 1
        end

        if self.active < self.max then
            self.active = self.active + 1
            local c, err = Client.new(self.opts)
            if not c then
                self.active = self.active - 1
                return nil, err
            end
            return c
        end

        table.insert(self.waiters, co)
        coroutine.yield()
    end
end

function Pool:release(c)
    if not c then return end

    if c.closed then
        self.active = self.active - 1
    else
        table.insert(self.available, c)
    end
    if #self.waiters > 0 then
        local co = table.remove(self.waiters, 1)
        self.reactor:schedule(co)
    end
end

function Pool:with(fn)
    local c, err = self:acquire()
    if not c then return nil, err end
    local ok, result, oerr = pcall(fn, c)
    self:release(c)
    if not ok then return nil, "client error: " .. tostring(result) end
    return result, oerr
end

return Pool
