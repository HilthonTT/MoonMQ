export const site = {
  name: "MoonMQ",
  tagline: "A partitioned message broker written in Lua",
  description:
    "MoonMQ is a log-structured, partitioned message broker written in Lua 5.4, with consumer groups, transactions, replication with failover, clustering, TLS, SCRAM and ACLs.",
  url: "https://hilthontt.github.io/MoonMQ",
  repo: "https://github.com/HilthonTT/MoonMQ",
  branch: "main",
};

/** Prefixes a public path for deployments below a sub-path (GitHub Pages). */
export function withBase(path: string): string {
  return `${process.env.NEXT_PUBLIC_BASE_PATH ?? ""}${path}`;
}
