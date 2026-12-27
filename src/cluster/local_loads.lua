local M = {}

-- partition.offset is not a size: it never goes down when retention deletes
-- segments, and on the commitlog backend it counts records.
local function disk_bytes(p)
    local bytes = 0
    if p.commitlog then
        for _, seg in ipairs(p.commitlog.segments) do bytes = bytes + seg.position end
    else
        for _, seg in ipairs(p.segments or {}) do bytes = bytes + seg.bytes_written end
    end
    return bytes
end

function M.collect(broker, assignments)
    local loads = {}
    local traffic = broker.traffic
    for name, topic in pairs(broker.topic_manager.topics) do
        if name:sub(1, 2) ~= "__" then
            for _, p in ipairs(topic.partitions) do
                if assignments:owned_by_self(name, p.id) then
                    local bin, bout = 0, 0
                    if traffic then bin, bout = traffic:totals(name, p.id) end
                    loads[#loads + 1] = {
                        topic           = name,
                        partition       = p.id,
                        disk_bytes      = disk_bytes(p),
                        bytes_in_total  = bin,
                        bytes_out_total = bout,
                    }
                end
            end
        end
    end
    return loads
end

return M
