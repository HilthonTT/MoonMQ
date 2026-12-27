local socket           = require("socket")
local Reactor          = require("src.net.reactor")
local fs_m             = require("src.io.fs")
local proto            = require("src.wire.protocol")
local Connection       = require("src.server.connection")
local handlers         = require("src.server.handlers")
local GroupCoordinator = require("src.server.group_coordinator")
local uuid             = require("src.core.uuid")
local brk_m            = require("src.broker")
local prd_m            = require("src.broker.producer")
local metrics          = require("src.metrics")
local MetricsHttp      = require("src.server.metrics_http")
local metrics_catalog  = require("src.server.metrics_catalog")
local builders         = require("src.server.builders")
local tls_m            = require("src.io.tls")
local ReplicaServer    = require("src.replication.replica_server")
local version_m        = require("src.core.version")
local ClusterServer    = require("src.cluster.cluster_server")
local BalanceLoop      = require("src.cluster.balance_loop")
local log              = require("src.log.logger").get("server")

local ACKS_BY_NAME = {
    none   = prd_m.AckMode.AckNone,
    leader = prd_m.AckMode.AckLeader,
    all    = prd_m.AckMode.AckAll,
}

local DEFAULT_MAX_FRAME           = 1 * 1024 * 1024
local DEFAULT_MAX_PENDING_BYTES   = 16 * 1024 * 1024
local DEFAULT_SEND_DEADLINE       = 30
local DEFAULT_HANDSHAKE_DEADLINE  = 5
local DEFAULT_PRE_AUTH_READ_DEADLINE = 5
local DEFAULT_IDLE_DEADLINE          = 60
local DEFAULT_HEARTBEAT_INTERVAL  = 30
local DEFAULT_HEARTBEAT_MISS      = 3
local DEFAULT_PUSH_INTERVAL       = 0.05
local DEFAULT_PUSH_BATCH          = 256
local DEFAULT_MAX_CONNECTIONS = 1024
local DEFAULT_FD_RESERVE = 64

local DEFAULT_MAX_TOPICS = 1024
local DEFAULT_MAX_LIST_TOPICS = 1024
local DEFAULT_GROUP_COMMIT_LINGER_S    = 0.002
local DEFAULT_GROUP_COMMIT_MAX_WAITERS = 64
local DEFAULT_GROUP_REAPER_INTERVAL_S  = 10
local DEFAULT_MAX_GROUPS = 1024
local DEFAULT_CLEANER_TICK_INTERVAL_S = 5
local DEFAULT_PRODUCER_EXPIRY_S       = 24 * 60 * 60
local DEFAULT_PRODUCER_EXPIRY_CHECK_INTERVAL_S = 300

local SHUTDOWN_POLL_S  = 0.1
-- Bounds on a graceful stop: how long replies already queued may take to
-- drain, and when to stop waiting for connections altogether.
local SHUTDOWN_FLUSH_S = 0.5
local SHUTDOWN_LIMIT_S = 2

local Server = {}
Server.__index = Server

for _, mixin in ipairs({ require("src.server.reload"), (require("src.server.snapshot")) }) do
    for name, fn in pairs(mixin) do Server[name] = fn end
end

function Server.new(opts)
    opts = opts or {}
    assert(opts.data_dir, "opts.data_dir required")

    local rc = opts.replication
    local failover = rc ~= nil and rc.enabled == true and rc.failover ~= nil
    if failover and opts.cluster and opts.cluster.enabled ~= false then
        return nil, "Replication.Failover cannot be combined with Server.Cluster"
    end

    local broker, berr = brk_m.Broker.new(opts.data_dir, {
        default_backend = opts.default_backend,
        dlq             = opts.dlq,
        -- With a cluster, txn recovery must wait for the router (below).
        transactions    = { defer_recovery = opts.cluster ~= nil or failover },
    })
    if not broker then return nil, berr end

    metrics.set("moonmq_topic_count", #broker:list_topics())

    local vinfo = version_m.GetVersionInfo()
    metrics_catalog.describe_all()
    metrics.set("moonmq_build_info", 1,
        { version = vinfo.version, commit = vinfo.git_commit })
    local reactor = Reactor.new({ fd_limit = opts.fd_limit })

    local fd_reserve = opts.fd_reserve or DEFAULT_FD_RESERVE
    local watchable  = math.max(1, reactor.fd_limit - fd_reserve)
    local requested_connections = opts.max_connections or DEFAULT_MAX_CONNECTIONS
    local max_connections       = requested_connections
    if max_connections > watchable then
        max_connections = watchable
        log:warn("max_connections %d exceeds what select can watch "
            .. "(fd limit %d, reserving %d for listeners/log files); "
            .. "capping at %d",
            requested_connections, reactor.fd_limit, fd_reserve, max_connections)
    end

    local replicator, group
    if failover then
        local gerr
        group, gerr = builders.group(reactor, broker, rc, opts.data_dir)
        if not group then return nil, gerr end
        replicator = group
        broker.high_watermark = function(topic, partition)
            return group:high_watermark(topic, partition)
        end
    else
        replicator = builders.replicator(reactor, opts.replication)
    end

    local cluster, clerr = builders.cluster(reactor, broker, opts.cluster, opts.data_dir)
    if clerr then return nil, clerr end

    local acks = opts.acks
    if type(acks) == "string" then acks = ACKS_BY_NAME[acks:lower()] end
    if acks == nil then acks = prd_m.AckMode.AckLeader end
    local producer = prd_m.Producer.new(broker, acks, {
        replicator = replicator,
        router     = cluster and cluster.router or nil,
    })

    if cluster and broker.transactions then
        broker.transactions:set_router(cluster.router)
    end
    if broker.transactions and broker.transactions.recover and not failover then
        local rok, rerr = broker.transactions:recover()
        if not rok then return nil, rerr end
    end

    local server = setmetatable({
        broker      = broker,
        producer    = producer,
        reactor     = reactor,
        replicator  = replicator,
        replication = opts.replication,
        replication_group = group,
        acks        = acks,
        max_groups  = opts.max_groups or DEFAULT_MAX_GROUPS,
        cluster     = cluster,
        autobalance = opts.autobalance,
        coordinator = GroupCoordinator.new(broker, {
            max_groups = opts.max_groups or DEFAULT_MAX_GROUPS,
            cluster    = cluster and {
                self_id = cluster.broker_id,
                peers   = cluster.peers,
            } or nil,
        }),
        host        = opts.host or "0.0.0.0",
        port        = opts.port or 9092,


        max_frame                = opts.max_frame                or DEFAULT_MAX_FRAME,
        max_pending_bytes        = opts.max_pending_bytes        or DEFAULT_MAX_PENDING_BYTES,
        send_deadline            = opts.send_deadline            or DEFAULT_SEND_DEADLINE,
        handshake_deadline       = opts.handshake_deadline       or DEFAULT_HANDSHAKE_DEADLINE,
        pre_auth_read_deadline   = opts.pre_auth_read_deadline   or DEFAULT_PRE_AUTH_READ_DEADLINE,
        idle_deadline            = opts.idle_deadline            or DEFAULT_IDLE_DEADLINE,
        heartbeat_interval       = opts.heartbeat_interval       or DEFAULT_HEARTBEAT_INTERVAL,
        heartbeat_miss_threshold = opts.heartbeat_miss_threshold or DEFAULT_HEARTBEAT_MISS,
        push_interval            = opts.push_interval            or DEFAULT_PUSH_INTERVAL,
        push_batch               = opts.push_batch               or DEFAULT_PUSH_BATCH,
        max_topics               = opts.max_topics               or DEFAULT_MAX_TOPICS,
        max_list_topics          = opts.max_list_topics          or DEFAULT_MAX_LIST_TOPICS,
        max_fetch_records        = opts.max_fetch_records        or 1000,
        transaction_timeout_s    = opts.transaction_timeout_s    or 900,

        max_connections        = max_connections,
        max_connections_per_ip = opts.max_connections_per_ip or 32,
        connections            = 0,
        conn_by_ip             = {},
        connections_by_id      = {},

        metrics_host = opts.metrics_host or "127.0.0.1",
        metrics_port = opts.metrics_port,

        authenticator        = opts.authenticator,
        auth_loader          = opts.auth_loader,
        rate_limiter_factory = opts.rate_limiter_factory,
        quotas               = opts.quotas,
        metrics_auth         = opts.metrics_auth,
        tls                  = opts.tls,
        metrics_tls          = opts.metrics_tls,

        group_commit_linger_s    = opts.group_commit_linger_s
                                   or DEFAULT_GROUP_COMMIT_LINGER_S,
        group_commit_max_waiters = opts.group_commit_max_waiters
                                   or DEFAULT_GROUP_COMMIT_MAX_WAITERS,

        group_reaper_interval = opts.group_reaper_interval
                                or DEFAULT_GROUP_REAPER_INTERVAL_S,
        cleaner_tick_interval = opts.cleaner_tick_interval
                                or DEFAULT_CLEANER_TICK_INTERVAL_S,
        producer_expiry_s     = opts.producer_expiry_s
                                or DEFAULT_PRODUCER_EXPIRY_S,
        producer_expiry_check_interval = opts.producer_expiry_check_interval
                                or DEFAULT_PRODUCER_EXPIRY_CHECK_INTERVAL_S,
        running               = false,
    }, Server)

    broker.group_coordinator = server.coordinator

    if group then
        group.on_promote = function(epoch) return server:_on_promote(epoch) end
        group.on_demote  = function() server:_on_demote() end
    end

    return server
end

function Server:_writable()
    local group = self.replication_group
    return group == nil or group:is_leader()
end

function Server:_on_promote(epoch)
    local ok, err = self.broker:reload_state()
    if not ok then return nil, err end
    local rok, rerr = self.broker.transactions:recover()
    if not rok then return nil, rerr end

    self.coordinator = GroupCoordinator.new(self.broker, { max_groups = self.max_groups })
    self.broker.group_coordinator = self.coordinator
    self.producer = prd_m.Producer.new(self.broker, self.acks, {
        replicator = self.replicator,
    })
    log:info("serving clients as the replication leader for epoch %d", epoch)
    return true
end

function Server:_on_demote()
    local message = self.replication_group:not_leader_message()
    local open = {}
    for _, conn in pairs(self.connections_by_id) do open[#open + 1] = conn end
    for _, conn in ipairs(open) do
        conn:close(Connection.REASON_NOT_LEADER, proto.ERR_NOT_LEADER, message)
    end
    log:info("no longer the replication leader; closed %d client connection(s)", #open)
end

function Server:_register_conn(ip)
    if self.connections >= self.max_connections then
        return false, "server at capacity"
    end
    local n = self.conn_by_ip[ip] or 0
    if n >= self.max_connections_per_ip then
        return false, "too many connections from this address"
    end
    self.connections = self.connections + 1
    self.conn_by_ip[ip] = n + 1
    return true
end

function Server:_member_moved(conn)
    if not (conn.group_id and conn.member_id) then return false end
    for _, other in pairs(self.connections_by_id) do
        if other.group_id == conn.group_id and other.member_id == conn.member_id then
            return true
        end
    end
    return false
end

function Server:_unregister_conn(conn)
    if self.connections_by_id[conn.id] == nil then return end
    self.connections_by_id[conn.id] = nil

    -- A member that reconnected and rejoined under the same id is live on its
    -- new connection; the old one going away must not evict it.
    if self:_member_moved(conn) then
        conn.group_id  = nil
        conn.member_id = nil
    end
    self.coordinator:handle_disconnect(conn)

    if conn.in_txn and conn.producer_name and self:_writable() then
        pcall(function()
            self.broker.transactions:end_txn(
                conn.producer_name, conn.pid, conn.epoch, false)
        end)
        conn.in_txn = false
    end

    if self.connections > 0 then
        self.connections = self.connections - 1
    end
    local n = (self.conn_by_ip[conn.ip] or 1) - 1
    if n <= 0 then
        self.conn_by_ip[conn.ip] = nil
    else
        self.conn_by_ip[conn.ip] = n
    end

    metrics.set("moonmq_connections_open", self.connections)
end

function Server:_refuse(sock, frame)
    pcall(function()
        self.reactor:send_all(sock, frame, socket.gettime() + 0.25)
    end)
    pcall(function() sock:close() end)
end

function Server:_handle(sock, peer, ip)
    if self.authenticator and self.authenticator.is_banned then
        local banned, remaining = self.authenticator:is_banned(ip)
        if banned then
            local f = proto.encode_error(uuid.ZERO, proto.ERR_AUTH_FAILED,
                string.format("banned for %ds", remaining))
            self:_refuse(sock, f)
            return
        end
    end

    if self.draining then
        self:_refuse(sock, proto.encode_error(uuid.ZERO, proto.ERR_INTERNAL,
            "server shutting down"))
        return
    end

    local reg_ok, reason = self:_register_conn(ip)
    if not reg_ok then
        local f = proto.encode_error(uuid.ZERO, proto.ERR_RATE_LIMITED, reason)
        self:_refuse(sock, f)
        return
    end

    local made_ok, conn = pcall(Connection.new, self, sock, peer, ip)
    if not made_ok then
        log:error("Connection.new failed for %s: %s", ip, tostring(conn))
        if self.connections > 0 then self.connections = self.connections - 1 end
        local n = (self.conn_by_ip[ip] or 1) - 1
        self.conn_by_ip[ip] = n > 0 and n or nil
        pcall(function() sock:close() end)
        return
    end
    self.connections_by_id[conn.id] = conn

    metrics.inc("moonmq_connections_accepted_total")
    metrics.set("moonmq_connections_open", self.connections)

    local start_ok, start_err = pcall(conn.start, conn)
    if not start_ok then
        log:error("conn=%s start failed: %s",
            conn.id_short, tostring(start_err))
        conn:close(Connection.REASON_READ_ERROR)
    end
end

function Server:dispatch(conn, op, correl, payload)
    local stop = metrics.timer(
        "moonmq_dispatch_duration_seconds",
        { op = string.format("0x%02x", op) })

    local group = self.replication_group
    if group and not group:is_leader() then
        local frame = proto.encode_error(correl, proto.ERR_NOT_LEADER,
            group:not_leader_message())
        pcall(function()
            self.reactor:send_all(conn.sock, frame, socket.gettime() + 0.25)
        end)
        conn:close(Connection.REASON_NOT_LEADER)
        stop()
        return
    end

    local handler = handlers.BY_OP[op]
    if handler then
        handler(self, conn, correl, payload)
    else
        conn:send(proto.encode_error(correl, proto.ERR_UNKNOWN_OP,
            string.format("op 0x%02X", op)))
    end

    stop()
end

function Server:_every(interval, name, fn)
    while self.running do
        self.reactor:sleep(interval)
        if not self.running then return end
        local ok, err = pcall(fn)
        if not ok then log:error("%s: %s", name, tostring(err)) end
    end
end

function Server:expire_transactions(now_ms)
    local txns = self.broker.transactions
    if not (txns and txns.expire and self:_writable()) then return {} end
    local expired = txns:expire(self.transaction_timeout_s, now_ms)
    if #expired == 0 then return expired end
    local names = {}
    for _, txn_id in ipairs(expired) do names[txn_id] = true end
    for _, conn in pairs(self.connections_by_id) do
        if conn.in_txn and conn.producer_name and names[conn.producer_name] then
            conn.in_txn = false
            conn.txn_timed_out = true
        end
    end
    metrics.inc("moonmq_txn_timeouts_total", #expired)
    return expired
end

function Server:_run_group_reaper()
    self:_every(self.group_reaper_interval, "group reaper", function()
        if self:_writable() then self.coordinator:reap() end
        self:expire_transactions()
    end)
end

function Server:_run_cleaner_tick()
    self:_every(self.cleaner_tick_interval, "cleaner tick", function()
        self.broker:tick_cleaners()
    end)
end

function Server:_run_producer_expiry()
    local max_idle_ms = self.producer_expiry_s * 1000
    self:_every(self.producer_expiry_check_interval, "producer expiry sweep", function()
        if not self:_writable() then return end
        local expired, err = self.broker:expire_idle_producers(max_idle_ms, {
            is_active = function(_name, pid)
                for _, conn in pairs(self.connections_by_id) do
                    if conn.pid == pid then return true end
                end
                return false
            end,
        })
        if err then
            log:warn("producer expiry sweep incomplete (%d expired): %s",
                expired or 0, tostring(err))
        elseif expired and expired > 0 then
            metrics.inc("moonmq_producers_expired_total", expired)
        end
    end)
end

function Server:_install_signal_handlers()
    local ok, signal = pcall(require, "posix.signal")
    if not ok then
        log:warn("luaposix missing, no signal handling")
        return
    end

    -- Runs in a Lua debug hook, inside whichever coroutine happens to be
    -- running, so it may only set flags; _run_shutdown_watch does the work.
    local function on_signal(signo)
        if self.shutdown_signal then
            self.reactor:stop()
        else
            self.shutdown_signal = signo
        end
    end

    signal.signal(signal.SIGINT,  on_signal)
    signal.signal(signal.SIGTERM, on_signal)
    signal.signal(signal.SIGTSTP, on_signal)

    if signal.SIGHUP then
        signal.signal(signal.SIGHUP, function()
            self.tls_reload_requested = true
            self.auth_reload_requested = true
        end)
        log:info("SIGHUP reloads TLS certificates and users without a restart")
    end
end

-- Tell every client why it is being disconnected, all at once, so the whole
-- stop is bounded no matter how many there are or how slowly they read.
function Server:_drain()
    if self.draining then return end
    self.draining = true
    self.reactor:close_listeners()

    local flush_by = socket.gettime() + SHUTDOWN_FLUSH_S
    local stop_by  = socket.gettime() + SHUTDOWN_LIMIT_S
    local open = {}
    for _, conn in pairs(self.connections_by_id) do open[#open + 1] = conn end
    local remaining = #open
    for _, conn in ipairs(open) do
        self.reactor:spawn(function()
            local ok, err = pcall(function()
                while conn.state ~= Connection.STATE_CLOSED
                    and conn.send_flushed < conn.send_tail
                    and socket.gettime() < flush_by do
                    self.reactor:sleep(0.01)
                end
                conn:close(Connection.REASON_SERVER_SHUTDOWN,
                    proto.ERR_INTERNAL, "server shutting down")
            end)
            remaining = remaining - 1
            if not ok then
                log:error("conn=%s close: %s", conn.id_short, tostring(err))
            end
        end)
    end
    while remaining > 0 and socket.gettime() < stop_by do
        self.reactor:sleep(0.01)
    end
    log:info("closed %d client connection(s)", #open - remaining)
end

function Server:_run_shutdown_watch()
    while self.running do
        self.reactor:sleep(SHUTDOWN_POLL_S)
        if self.shutdown_signal then
            log:info("got signal %s, shutting down (send it again to stop at once)",
                tostring(self.shutdown_signal))
            self:stop()
            return
        end
    end
end

-- A broker missing one of its listeners looks healthy to its clients and dead
-- to its peers, so any of them failing undoes the whole startup.
function Server:_abort_start(what, err)
    self.running = false
    self.broker:detach_committers()
    self.reactor:shutdown()
    local cok, cerr = self.broker:close()
    if not cok then log:error("closing partitions: %s", tostring(cerr)) end
    return nil, string.format("%s: %s", what, tostring(err))
end

function Server:start()
    local _, err = self.reactor:listen(self.host, self.port,
        function(sock, peer, ip) self:_handle(sock, peer, ip) end,
        {
            tls = self.tls,
            max_handshakes        = self.max_connections,
            max_handshakes_per_ip = self.max_connections_per_ip,
            pre_tls = function(_sock, _peer, ip)
                if not (self.authenticator and self.authenticator.is_banned) then
                    return true
                end
                return not self.authenticator:is_banned(ip)
            end,
        })
    if err then
        return self:_abort_start(string.format("client listener %s:%s",
            self.host, tostring(self.port)), err)
    end

    local linger      = self.group_commit_linger_s
    local max_waiters = self.group_commit_max_waiters
    local reactor     = self.reactor
    self.broker:attach_committer_factory(function(p)
        p:attach_committer(reactor, {
            linger_s    = linger,
            max_waiters = max_waiters,
        })
    end)
    log:info("group commit: linger=%.3fs max_waiters=%d",
        linger, max_waiters)

    self:_install_signal_handlers()

    if self.authenticator and self.authenticator.set_yield_fn then
        self.authenticator:set_yield_fn(function() reactor:sleep(0) end)
    end

    self.running = true
    self.reactor:spawn(function() self:_run_group_reaper() end)
    self.reactor:spawn(function() self:_run_cleaner_tick() end)
    self.reactor:spawn(function() self:_run_tls_reload_watch() end)
    self.reactor:spawn(function() self:_run_shutdown_watch() end)
    if self.producer_expiry_s and self.producer_expiry_s > 0 then
        self.reactor:spawn(function() self:_run_producer_expiry() end)
    end

    log:info("listening on %s:%d (proto v%d, %s/%s, %s)",
        self.host, self.port, proto.PROTOCOL_VERSION,
        proto.SERVER_NAME, proto.SERVER_VERSION, tls_m.describe(self.tls))

    if not self.tls and self.host ~= "127.0.0.1" and self.host ~= "localhost"
       and self.host ~= "::1" then
        log:warn("client listener on %s:%d is PLAINTEXT: records, topic names "
            .. "and group names are readable on the path. Configure Server.Tls, "
            .. "or keep the broker on a private network.", self.host, self.port)
    end

    if fs_m.backend == "shell" then
        log:warn("filesystem backend=shell: every directory check forks a "
            .. "process on the reactor thread. Install luaposix "
            .. "(luarocks install luaposix) for syscall-based file I/O.")
    else
        log:info("filesystem backend=%s, connection cap=%d (fd limit %d)",
            fs_m.backend, self.max_connections, self.reactor.fd_limit)
    end

    if self.metrics_port then
        local mh = MetricsHttp.new({
            reactor = self.reactor,
            host    = self.metrics_host,
            port    = self.metrics_port,
            server  = self,
            auth          = self.metrics_auth,
            authenticator = self.authenticator,
            tls           = self.metrics_tls,
        })
        local mok, merr = mh:start()
        if not mok then
            return self:_abort_start(string.format("metrics listener %s:%s",
                self.metrics_host, tostring(self.metrics_port)), merr)
        end
    end

    if self.cluster and self.cluster.port then
        local cs = ClusterServer.new({
            reactor     = self.reactor,
            broker      = self.broker,
            assignments = self.cluster.assignments,
            broker_id   = self.cluster.broker_id,
            host        = self.cluster.host,
            port        = self.cluster.port,
            token       = self.cluster.token,
            tls         = self.cluster.server_tls,
            fence       = self.cluster.fence,
            raft        = self.cluster.raft,
            group_coordinator = self.coordinator,
        })
        local cok, cerr = cs:start()
        if not cok then
            return self:_abort_start(string.format("cluster listener %s:%s",
                self.cluster.host, tostring(self.cluster.port)), cerr)
        end

        if self.cluster.raft_service then
            self.reactor:spawn(function()
                self.cluster.raft_service:run(function() return self.running end)
            end)
            log:info("controller consensus: raft over %d member(s), "
                .. "restored at term %d index %d",
                self.cluster.raft:size(), self.cluster.raft:term(),
                self.cluster.raft:last_index())
        end
    end

    local ac = self.autobalance
    if ac and ac.enabled ~= false then
        if not self.cluster then
            log:warn("autobalance configured without cluster config; ignoring")
        else
            local loop = BalanceLoop.new({
                broker      = self.broker,
                assignments = self.cluster.assignments,
                peers       = self.cluster.peers,
                self_id     = self.cluster.broker_id,
                reassigner  = self.cluster.reassigner,
                fence       = self.cluster.fence,
                raft        = self.cluster.raft,
                interval_s  = ac.interval_s,
                dry_run     = ac.dry_run,
                goals       = ac.goals,
                window      = ac.window,
                min_valid   = ac.min_valid,
                percentile  = ac.percentile,
                max_actions_per_detect = ac.max_actions_per_detect,
            })
            self.balance_loop = loop
            self.reactor:spawn(function()
                loop:run(self.reactor, function() return self.running end)
            end)
            log:info("autobalance: interval=%ss dry_run=%s",
                tostring(loop.interval_s), tostring(loop.dry_run))
        end
    end

    local rc = self.replication
    if self.replication_group then
        local group = self.replication_group
        local rs = ReplicaServer.new({
            reactor = self.reactor,
            broker  = self.broker,
            host    = rc.replicate_host or "127.0.0.1",
            port    = rc.replicate_port,
            tls     = rc.server_tls,
            group   = group,
            token   = rc.token,
        })
        local rok, rerr = rs:start()
        if not rok then
            return self:_abort_start(string.format("replication listener %s:%s",
                rc.replicate_host or "127.0.0.1", tostring(rc.replicate_port)), rerr)
        end
        self.reactor:spawn(function()
            group:run(function() return self.running end)
        end)
        log:info("replication failover: replica %s of %d, raft restored at term %d",
            group.id, #group.members, group.node:term())
    elseif rc and rc.enabled then
        local role = rc.role or "leader"
        if role == "follower" or role == "both" then
            local rs = ReplicaServer.new({
                reactor = self.reactor,
                broker  = self.broker,
                host    = rc.replicate_host or "127.0.0.1",
                port    = rc.replicate_port,
                tls     = rc.server_tls,
                token   = rc.token,
            })
            local rok, rerr = rs:start()
            if not rok then
                return self:_abort_start(string.format("replication listener %s:%s",
                    rc.replicate_host or "127.0.0.1", tostring(rc.replicate_port)), rerr)
            end
        end
        if self.replicator then
            log:info("replication: leader id=%s followers=%d ack_timeout=%ss",
                tostring(rc.replica_id or 1), #self.replicator.followers,
                tostring(self.replicator.ack_timeout))
        end
    end

    self.reactor:run()
    self.running = false

    self.broker:detach_committers()

    log:info("reactor stopped, closing sockets")
    self.reactor:shutdown()

    local cok, cerr = self.broker:close()
    if not cok then
        log:error("closing partitions: %s", tostring(cerr))
    end

    return true
end

-- Stop gracefully; start() then returns once the partitions are closed. Outside
-- a coroutine nothing can wait for the clients, so the watcher does it.
function Server:stop()
    if coroutine.isyieldable() then
        self:_drain()
        self.reactor:stop()
    else
        self.shutdown_signal = self.shutdown_signal or "stop"
    end
end

return Server
