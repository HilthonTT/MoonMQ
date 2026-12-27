-- The JSON-able broker summary behind GET /stats. Mixed into Server.
local proto = require("src.wire.protocol")

local M = {}

function M:snapshot()
    local topics = self.broker:list_topics()
    table.sort(topics)
    local truncated = false
    if #topics > self.max_list_topics then
        local keep = {}
        for i = 1, self.max_list_topics do keep[i] = topics[i] end
        topics = keep
        truncated = true
    end

    local topic_summaries = {}
    local with_bytes = {}
    for _, name in ipairs(topics) do
        local t = self.broker.topic_manager.topics[name]
        if t then
            local parts = t.partitions or {}
            local total_bytes = 0
            local total_segments = 0
            for _, p in ipairs(parts) do
                total_bytes = total_bytes + (p.offset or 0)
                total_segments = total_segments + (p.segments and #p.segments or 0)
            end
            topic_summaries[#topic_summaries + 1] = {
                name           = name,
                partitions     = #parts,
                bytes_on_disk  = total_bytes,
                segment_count  = total_segments,
            }
            with_bytes[#with_bytes + 1] = topic_summaries[#topic_summaries]
        end
    end

    table.sort(with_bytes, function(a, b)
        return a.bytes_on_disk > b.bytes_on_disk
    end)
    local top_n = {}
    for i = 1, math.min(10, #with_bytes) do top_n[i] = with_bytes[i] end

    return {
        server = {
            name     = proto.SERVER_NAME,
            version  = proto.SERVER_VERSION,
            protocol = proto.PROTOCOL_VERSION,
            host     = self.host,
            port     = self.port,
        },
        connections = {
            open       = self.connections,
            max        = self.max_connections,
            max_per_ip = self.max_connections_per_ip,
        },
        topics = {
            count            = #self.broker:list_topics(),
            max              = self.max_topics,
            listed           = #topic_summaries,
            listed_truncated = truncated,
            top_by_bytes     = top_n,
        },
        replication = self.replication_group and self.replication_group:status() or nil,
    }
end

return M
