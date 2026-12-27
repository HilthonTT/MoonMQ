/** Sidebar order. Titles and descriptions come from each file's frontmatter. */
export type NavEntry = { slug: string; file: string };
export type NavSection = { title: string; entries: NavEntry[] };

const doc = (slug: string): NavEntry => ({ slug, file: `docs/${slug || "index"}.mdx` });

export const navigation: NavSection[] = [
  { title: "Getting started", entries: ["", "installation", "docker", "configuration"].map(doc) },
  {
    title: "Using MoonMQ",
    entries: ["client", "headers", "batching", "dlq", "transactions", "mql"].map(doc),
  },
  { title: "Operating", entries: ["production", "security", "replication", "cluster"].map(doc) },
  {
    title: "Internals",
    entries: [
      ...["architecture", "design-notes"].map(doc),
      { slug: "contributing", file: "CONTRIBUTING.md" },
    ],
  },
];

export const entries: NavEntry[] = navigation.flatMap((section) => section.entries);

export function hrefFor(slug: string): string {
  return slug ? `/docs/${slug}/` : "/docs/";
}
