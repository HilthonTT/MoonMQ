-- Wires the optional subsystems (replication, failover, clustering) from the
-- Server options, so server.lua only owns the listener and its lifecycle.
local Replicator       = require("src.replication.replicator")
local replica_m        = require("src.replication.replica_client")
local ReplicationGroup = require("src.replication.group")
local ReplicaFetcher   = require("src.replication.fetcher")
local Assignments      = require("src.cluster.assignments")
local Peer             = require("src.cluster.peer")
local Router           = require("src.cluster.router")
local Reassigner       = require("src.cluster.reassigner")
local ControllerFence  = require("src.cluster.controller_fence")
local RaftFence        = require("src.cluster.raft_fence")
local RaftStore        = require("src.raft.store")
local RaftNode         = require("src.raft.node")
local RaftService      = require("src.raft.service")

local M = {}

function M.replicator(reactor, rc)
    if not rc or not rc.enabled then return nil end
    local role = rc.role or "leader"
    if role ~= "leader" and role ~= "both" then return nil end
    local followers = {}
    for _, peer in ipairs(rc.peers or {}) do
        followers[#followers + 1] = {
            id     = peer.id,
            client = replica_m.ReplicaClient.new(peer.address, rc.ack_timeout,
                { tls = rc.tls, token = rc.token }),
        }
    end
    if #followers == 0 then return nil end
    return Replicator.new(reactor, rc.replica_id or 1, followers, {
        lag_max     = rc.lag_max,
        ack_timeout = rc.ack_timeout,
    })
end

function M.group(reactor, broker, rc, data_dir)
    local fo = rc.failover
    local members = {}
    for _, peer in ipairs(rc.peers or {}) do
        if peer.id == nil or type(peer.address) ~= "string" then
            return nil, "Replication.Peers entries need Id and Address for failover"
        end
        members[#members + 1] = {
            id             = tostring(peer.id),
            address        = peer.address,
            client_address = peer.client_address,
        }
    end
    local role = rc.role or "leader"
    local group, err = ReplicationGroup.new({
        id              = tostring(rc.replica_id or 1),
        data_dir        = data_dir,
        broker          = broker,
        reactor         = reactor,
        members         = members,
        client_address  = rc.client_address,
        preferred       = role == "leader" or role == "both",
        token           = rc.token,
        tls             = rc.tls,
        election_min    = fo.election_min,
        election_max    = fo.election_max,
        heartbeat_s     = fo.heartbeat_s,
        rpc_timeout     = fo.rpc_timeout,
        commit_wait     = fo.commit_wait,
        max_log_entries = fo.max_log_entries,
        isr_lag_s       = fo.isr_lag_s,
        min_isr         = fo.min_isr,
        max_fetch_wait  = fo.max_fetch_wait,
        max_fetch_bytes = fo.max_fetch_bytes,
        ack_timeout     = rc.ack_timeout,
    })
    if not group then return nil, err end
    ReplicaFetcher.new(group)
    return group
end

-- nil (no error) when clustering is off.
function M.cluster(reactor, broker, cc, data_dir)
    if not cc or cc.enabled == false then return nil, nil end
    assert(type(cc.broker_id) == "string" and #cc.broker_id > 0,
        "cluster.broker_id required")
    local assignments, aerr = Assignments.new(data_dir, cc.broker_id)
    if not assignments then return nil, aerr end

    local fence, ferr = ControllerFence.new(data_dir)
    if not fence then return nil, ferr end

    local peers = {}
    local addresses, tokens, member_ids = {}, {}, { cc.broker_id }
    for _, p in ipairs(cc.peers or {}) do
        peers[p.id] = Peer.new(p.id, p.address,
            { token = p.token or cc.token, timeout = cc.peer_timeout,
              tls = cc.tls })
        addresses[p.id]  = p.address
        tokens[p.id]     = p.token or cc.token
        member_ids[#member_ids + 1] = p.id
    end

    broker.cluster_assignments = assignments

    local raft_node, raft_service
    local rf = cc.raft
    if rf and rf.enabled ~= false then
        local store, rerr = RaftStore.new(data_dir)
        if not store then return nil, rerr end

        raft_node = RaftNode.new({
            id              = cc.broker_id,
            peers           = member_ids,
            store           = store,
            election_min    = rf.election_min,
            election_max    = rf.election_max,
            max_log_entries = rf.max_log_entries,
            apply = function(entry)
                if entry.kind ~= RaftNode.KIND_OWNER then return true end
                local d = entry.data
                if type(d) ~= "table"
                   or not Assignments.validate(d.topic, d.partition, d.owner) then
                    return true
                end
                return assignments:set_owner(d.topic, d.partition, d.owner)
            end,
            snapshot = function()
                return { owners = assignments:entries() }
            end,
            restore = function(state)
                return assignments:replace(
                    type(state) == "table" and state.owners or {})
            end,
        })

        raft_service = RaftService.new({
            node        = raft_node,
            reactor     = reactor,
            addresses   = addresses,
            tokens      = tokens,
            token       = cc.token,
            tls         = cc.tls,
            heartbeat_s = rf.heartbeat_s,
            rpc_timeout = rf.rpc_timeout,
            commit_wait = rf.commit_wait,
        })
        fence = RaftFence.new(raft_node)
    end

    return {
        broker_id   = cc.broker_id,
        assignments = assignments,
        peers       = peers,
        router      = Router.new({
            assignments = assignments, peers = peers, self_id = cc.broker_id,
        }),
        reassigner  = Reassigner.new({
            broker = broker, assignments = assignments, peers = peers,
            self_id = cc.broker_id, reactor = reactor,
            batch_bytes = cc.batch_bytes,
            raft_commit = raft_service and function(topic, partition, owner)
                return raft_service:commit(RaftNode.KIND_OWNER, {
                    topic = topic, partition = partition, owner = owner,
                })
            end or nil,
        }),
        host  = cc.host or "127.0.0.1",
        port  = cc.port,
        token = cc.token,
        fence = fence,
        raft  = raft_node,
        raft_service = raft_service,
        server_tls = cc.server_tls,
    }
end

return M
