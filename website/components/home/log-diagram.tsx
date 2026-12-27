/** A topic as the broker stores it: numbered records, and how far a group has read. */
const partitions = [
  { first: 118, records: 7, committed: 5 },
  { first: 94, records: 5, committed: 5 },
  { first: 131, records: 8, committed: 4 },
];

export function LogDiagram() {
  return (
    <figure className="rounded-lg border border-line bg-subtle p-5 sm:p-6">
      <div role="img" aria-label="Topic orders with three partitions. The group billing has read 5 of 7, 5 of 5 and 4 of 8 records.">
        <p className="mb-4 font-mono text-sm text-ink">orders</p>
        <div className="space-y-4">
          {partitions.map((p, i) => (
            <div key={i} className="flex items-center gap-3">
              <span className="w-5 shrink-0 font-mono text-xs text-muted">p{i + 1}</span>
              <div className="grid flex-1 grid-cols-8 gap-1">
                {Array.from({ length: p.records }, (_, r) => (
                  <span
                    key={r}
                    className={`rounded-sm py-1.5 text-center font-mono text-xs ${
                      r < p.committed ? "bg-accent text-on-accent" : "bg-page text-ink ring-1 ring-line ring-inset"
                    }`}
                  >
                    {p.first + r}
                  </span>
                ))}
              </div>
            </div>
          ))}
        </div>
      </div>
      <figcaption className="mt-5 flex flex-wrap gap-x-5 gap-y-1 text-sm text-muted">
        <span className="flex items-center gap-2">
          <span className="size-3 rounded-sm bg-accent" /> read by group <code className="font-mono text-ink">billing</code>
        </span>
        <span className="flex items-center gap-2">
          <span className="size-3 rounded-sm bg-page ring-1 ring-line ring-inset" /> waiting
        </span>
      </figcaption>
    </figure>
  );
}
