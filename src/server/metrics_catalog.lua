-- Help text and type of every metric the broker exports.
local metrics = require("src.metrics")

local M = {}

M.ENTRIES = {
    { "moonmq_build_info", "gauge", "Build metadata; value is always 1." },
    { "moonmq_topic_count", "gauge", "Number of user topics." },
    { "moonmq_connections_open", "gauge", "Currently open connections." },
    { "moonmq_connections_refused_fd_total", "counter",
        "Connections refused because their descriptor exceeded the select limit." },
    { "moonmq_produce_records_total", "counter", "Records produced." },
    { "moonmq_fetch_records_total", "counter", "Records delivered to consumers." },
    { "moonmq_produce_batches_total", "counter",
        "PRODUCE_BATCH frames accepted (records land in moonmq_produce_records_total)." },
    { "moonmq_producers_expired_total", "counter",
        "Idle durable producer identities expired from __producer_state." },
    { "moonmq_nack_total", "counter",
        "Processing failures reported by consumers via NACK." },
    { "moonmq_dlq_records_total", "counter",
        "Records moved to a dead-letter topic." },
    { "moonmq_dlq_dropped_total", "counter",
        "Records from a dead-letter topic dropped after exhausting their deliveries." },
    { "moonmq_txn_timeouts_total", "counter",
        "Transactions aborted for exceeding Server.TransactionTimeout." },
    { "moonmq_authz_denied_total", "counter",
        "Requests refused by an ACL, labelled by resource and operation." },
    { "moonmq_quota_throttled_total", "counter",
        "Requests refused or delayed by a quota, labelled by scope and dimension." },
    { "moonmq_auth_success_total", "counter",
        "Successful authentications, labelled by mechanism." },
    { "moonmq_auth_failures_total", "counter",
        "Failed authentications, labelled by mechanism." },
    { "moonmq_metrics_http_unauthorized_total", "counter",
        "Metrics-endpoint requests refused for missing or bad credentials." },
    { "moonmq_raft_term", "gauge",
        "Current controller-consensus term on this broker." },
    { "moonmq_raft_is_controller", "gauge",
        "1 when this broker is the elected controller, 0 otherwise." },
    { "moonmq_raft_commit_index", "gauge",
        "Highest committed index in the controller metadata log." },
    { "moonmq_raft_elections_total", "counter",
        "Controller elections this broker has started." },
    { "moonmq_replication_is_leader", "gauge",
        "1 when this replica is the elected replication leader serving clients." },
    { "moonmq_replication_epoch", "gauge",
        "Current replication leader epoch." },
    { "moonmq_replication_isr_size", "gauge",
        "Replicas in the committed in-sync set, the leader included." },
    { "moonmq_replication_isr_shrinks_total", "counter",
        "Replicas dropped from the in-sync set for falling behind." },
    { "moonmq_replication_isr_expands_total", "counter",
        "Replicas added back to the in-sync set after catching up." },
    { "moonmq_replication_leader_changes_total", "counter",
        "Times this replica took over as replication leader." },
    { "moonmq_replication_truncations_total", "counter",
        "Partition logs truncated to match a new leader." },
    { "moonmq_replication_fetched_records_total", "counter",
        "Records a follower copied from the replication leader." },
    { "moonmq_tls_handshakes_total", "counter",
        "Completed TLS handshakes across every listener." },
    { "moonmq_tls_reloads_total", "counter",
        "TLS listener configurations revalidated and swapped in on SIGHUP." },
    { "moonmq_tls_reload_failures_total", "counter",
        "SIGHUP reloads refused because the new certificate or key was unusable." },
    { "moonmq_auth_reloads_total", "counter",
        "User, ACL and quota configurations swapped in on SIGHUP." },
    { "moonmq_auth_reload_failures_total", "counter",
        "SIGHUP user reloads refused; the running users, ACLs and quotas were kept." },
    { "moonmq_tls_handshake_failures_total", "counter",
        "TLS handshakes that failed: an untrusted or missing client "
        .. "certificate, a plaintext client on a TLS port, or a stalled peer." },
}

function M.describe_all()
    for _, entry in ipairs(M.ENTRIES) do
        metrics.describe(entry[1], entry[2], entry[3])
    end
end

return M
