import Link from "next/link";

import { CodeBlock } from "@/components/code-block";
import { LogDiagram } from "@/components/home/log-diagram";
import { site } from "@/lib/site";

const run = `
git clone ${site.repo} && cd MoonMQ
sudo make deps
make run
`;

const client = `
local Client = require("src.client")
local c = assert(Client.new{ host = "127.0.0.1", port = 9092,
                             username = "admin", password = "admin" })

assert(c:create_topic("orders", 3))
assert(c:produce("orders", "customer-42", "order placed"))

for _, r in ipairs(assert(c:fetch("orders", "billing", 100))) do
    print(r.partition, r.offset, r.value)
end
`;

const features = [
  { title: "Storage", href: "/docs/architecture/", text: "Segmented logs with time and offset indexes, group-commit fsync, retention and crash recovery. A second backend adds key compaction." },
  { title: "Delivery", href: "/docs/client/", text: "Pull or push, record headers, batching, consumer groups with durable offsets, and a dead-letter queue for records that keep failing." },
  { title: "Transactions", href: "/docs/transactions/", text: "Idempotent producers, atomic writes across partitions, and consumers that only see committed records." },
  { title: "Replication", href: "/docs/replication/", text: "An elected leader, an in-sync replica set behind acks=all, and clients that follow the leader when it changes." },
  { title: "Clustering", href: "/docs/cluster/", text: "Partitions spread over several brokers, moved between them while running, by hand or by the autobalancer." },
  { title: "Security", href: "/docs/security/", text: "TLS and mutual TLS, SCRAM-SHA-256 with channel binding, per-user ACLs, quotas, and lockout after failed logins." },
  { title: "Operations", href: "/docs/production/", text: "Prometheus metrics, a health probe, certificate and user reload without a restart, and an SQL-like console." },
  { title: "Docker", href: "/docs/docker/", text: "An unprivileged image that refuses to start with a default password, and a Compose file with a persistent volume." },
];

export default function Home() {
  return (
    <main id="content" className="flex-1">
      <section className="container grid items-center gap-10 py-16 lg:grid-cols-2 lg:gap-16 lg:py-24">
        <div>
          <h1 className="text-4xl font-semibold tracking-tight text-balance text-ink sm:text-5xl">
            A partitioned message broker, written in Lua
          </h1>
          <p className="mt-5 max-w-xl text-lg text-muted">
            MoonMQ keeps topics as append-only logs on disk. It has consumer
            groups, transactions and replication with failover, in a codebase
            small enough to read.
          </p>
          <div className="mt-8 flex flex-wrap gap-3">
            <Link href="/docs/" className="button-primary">Get started</Link>
            <a href={site.repo} className="button-secondary">View on GitHub</a>
          </div>
        </div>
        <LogDiagram />
      </section>

      <section className="border-y border-line bg-subtle">
        <div className="container grid gap-10 py-16 lg:grid-cols-2 lg:gap-16">
          <div className="min-w-0">
            <h2 className="section-title">Run a broker</h2>
            <p className="mt-2 mb-5 text-muted">
              It starts on 127.0.0.1:9092. There is also a{" "}
              <Link href="/docs/docker/" className="text-accent hover:underline">Docker image</Link>.
            </p>
            <CodeBlock code={run} lang="bash" />
          </div>
          <div className="min-w-0">
            <h2 className="section-title">Produce and consume</h2>
            <p className="mt-2 mb-5 text-muted">
              Records with the same key stay in order, in the same partition.
            </p>
            <CodeBlock code={client} lang="lua" />
          </div>
        </div>
      </section>

      <section className="container py-16">
        <h2 className="section-title">What is in it</h2>
        <dl className="mt-8 grid gap-x-16 gap-y-8 sm:grid-cols-2">
          {features.map((f) => (
            <div key={f.title} className="border-t border-line pt-4">
              <dt>
                <Link href={f.href} className="font-semibold text-ink hover:text-accent">{f.title}</Link>
              </dt>
              <dd className="mt-1.5 text-muted">{f.text}</dd>
            </div>
          ))}
        </dl>
      </section>

      <section className="border-t border-line">
        <div className="container py-16">
          <h2 className="section-title">Before you depend on it</h2>
          <p className="mt-3 max-w-2xl text-muted">
            MoonMQ is pre-1.0. A broker uses one CPU core and serves up to about
            960 clients, cluster membership is static, and it does not speak the
            Kafka protocol. The{" "}
            <Link href="/docs/production/" className="text-accent hover:underline">production guide</Link>{" "}
            covers security, durability and monitoring.
          </p>
        </div>
      </section>
    </main>
  );
}
