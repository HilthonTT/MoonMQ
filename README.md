<p align="center">
  <img src="assets/logo.svg" alt="MoonMQ logo" width="112" />
</p>

<h1 align="center">MoonMQ</h1>

<p align="center">
  A log-structured, partitioned message broker written in Lua 5.4.
</p>

<p align="center">
  <a href="https://github.com/HilthonTT/MoonMQ/actions/workflows/ci.yml"><img src="https://github.com/HilthonTT/MoonMQ/actions/workflows/ci.yml/badge.svg" alt="CI" /></a>
  <img src="https://img.shields.io/badge/Lua-5.4-2C2D72?logo=lua&logoColor=white" alt="Lua 5.4" />
  <img src="https://img.shields.io/badge/license-MIT-green" alt="MIT" />
</p>

---

Clients speak a compact binary protocol over TCP to produce, fetch or
subscribe, manage topics and commit consumer offsets. Topics are partitioned
append-only logs with CRC-checked on-disk records.

| | |
| --- | --- |
| **Storage** | Segmented log with time + offset indexes, group-commit fsync, retention, crash recovery; a second backend with key compaction |
| **Delivery** | Pull (`FETCH`) or push (`SUBSCRIBE`), record headers, consumer groups with durable offsets, DLQ with NACK, batching on both sides |
| **Correctness** | Idempotent producer, multi-partition transactions, `read_committed` |
| **Replication** | Raft-elected leader, in-sync replica set for `acks=all`, high watermark, epoch-based truncation, client leader-following |
| **Cluster** | Static peers, autobalancer, live partition migration, cluster-wide groups, optional Raft metadata controller |
| **Security** | TLS/mTLS with `SIGHUP` reload, per-user ACLs, SCRAM-SHA-256 with channel binding, client-certificate login, quotas |
| **Ops** | Prometheus `/metrics`, JSON `/stats`, per-IP lockout, SQL-like console, HTTP gateway, Docker image |

## Quick start

On Debian or Ubuntu:

```bash
sudo apt install lua5.4 liblua5.4-dev luarocks build-essential libssl-dev zlib1g-dev
sudo make deps
make run           # 127.0.0.1:9092, user admin, password admin
```

With Docker, which needs a credential of your own because it listens on all
interfaces:

```bash
make docker
mkdir -p secrets
printf '%s' 'your password' | docker run --rm -i moonmq:local hash --scram > secrets/admin_hash
docker compose up -d
```

Then, from Lua:

```lua
local Client = require("src.client")
local c = assert(Client.new{ host = "127.0.0.1", port = 9092,
                             username = "admin", password = "admin" })

assert(c:create_topic("orders", 4))
assert(c:produce("orders", "customer-42", "order placed", { ["trace-id"] = "abc123" }))

for _, record in ipairs(assert(c:fetch("orders", "billing", 100))) do
    print(record.partition, record.offset, record.value)
end
```

`lua5.4 main.lua --repl` opens the console and `make gateway` starts the HTTP
gateway. More client code is in `examples/`.

> [!WARNING]
> Every listener is **plaintext** until a `Tls` block says otherwise. The broker
> refuses to start on a reachable address without a credential of your own.
> Read [Running in production](docs/production.mdx) before exposing it.

## Documentation

Published at **[hilthontt.github.io/MoonMQ](https://hilthontt.github.io/MoonMQ/)**
from the files in [`docs/`](docs/).

- **Getting started:** [introduction](docs/index.mdx), [installation](docs/installation.mdx),
  [Docker](docs/docker.mdx), [configuration](docs/configuration.mdx)
- **Using it:** [client API](docs/client.mdx), [headers](docs/headers.mdx),
  [batching](docs/batching.mdx), [dead letters](docs/dlq.mdx),
  [transactions](docs/transactions.mdx), [console](docs/mql.mdx)
- **Operating it:** [production](docs/production.mdx), [security](docs/security.mdx),
  [replication](docs/replication.mdx), [clustering](docs/cluster.mdx)
- **Internals:** [architecture](docs/architecture.mdx), [design notes](docs/design-notes.mdx),
  [contributing](CONTRIBUTING.md)

## Development

```bash
make check         # luacheck, busted and the storage smoke test, as in CI
make website       # builds the documentation site
```

## Credits

Built on ideas from [jocko](https://github.com/travisjeffery/jocko) (commitlog
backend), [AutoMQ](https://github.com/AutoMQ/automq) (autobalancer),
[lua-state-machine](https://github.com/kyleconroy/lua-state-machine),
[luaprompt](https://github.com/dpapavas/luaprompt),
[croissant](https://github.com/giann/croissant) and
[Building a Kafka clone in Go](https://support.tools/post/building-kafka-clone-in-go/).

[MIT License](LICENSE) · [Security policy](SECURITY.md)
