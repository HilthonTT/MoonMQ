import { readFile } from "node:fs/promises";
import path from "node:path";
import { cache } from "react";
import matter from "gray-matter";

import { entries, hrefFor, navigation } from "./navigation";

const repoRoot = path.resolve(process.cwd(), "..");

export type Doc = {
  slug: string;
  file: string;
  href: string;
  title: string;
  description: string;
  body: string;
};

export type DocLink = Pick<Doc, "title" | "href">;

export const loadDoc = cache(async (slug: string): Promise<Doc | undefined> => {
  const entry = entries.find((e) => e.slug === slug);
  if (!entry) return undefined;

  const { data, content } = matter(await readFile(path.join(repoRoot, entry.file), "utf8"));
  // Plain Markdown (CONTRIBUTING.md) carries its title as a heading instead.
  const heading = /^#\s+(.+)\n/.exec(content.trimStart());
  const title: string | undefined = data.title ?? heading?.[1];
  if (!title) throw new Error(`${entry.file} has no title`);

  return {
    slug,
    file: entry.file,
    href: hrefFor(slug),
    title,
    description: data.description ?? "How to set up, test and send changes.",
    body: heading && !data.title ? content.trimStart().slice(heading[0].length) : content,
  };
});

export const loadSidebar = cache(async () =>
  Promise.all(
    navigation.map(async (section) => ({
      title: section.title,
      links: await Promise.all(
        section.entries.map(async ({ slug }): Promise<DocLink> => {
          const { title, href } = (await loadDoc(slug))!;
          return { title, href };
        }),
      ),
    })),
  ),
);
