import type { Metadata } from "next";
import { notFound } from "next/navigation";

import { Pager } from "@/components/docs/pager";
import { TableOfContents } from "@/components/docs/toc";
import { loadDoc } from "@/lib/docs";
import { renderDoc } from "@/lib/mdx";
import { entries } from "@/lib/navigation";
import { site } from "@/lib/site";

type Props = { params: Promise<{ slug?: string[] }> };

export const dynamicParams = false;

export function generateStaticParams() {
  return entries.map(({ slug }) => ({ slug: slug ? [slug] : [] }));
}

const slugOf = async (params: Props["params"]) => ((await params).slug ?? []).join("/");

export async function generateMetadata({ params }: Props): Promise<Metadata> {
  const doc = await loadDoc(await slugOf(params));
  return doc ? { title: doc.title, description: doc.description } : {};
}

export default async function DocPage({ params }: Props) {
  const slug = await slugOf(params);
  const doc = await loadDoc(slug);
  if (!doc) notFound();

  const { content, headings } = await renderDoc(doc);
  const position = entries.findIndex((e) => e.slug === slug);
  const [previous, next] = await Promise.all(
    [entries[position - 1], entries[position + 1]].map((e) => (e ? loadDoc(e.slug) : undefined)),
  );

  return (
    <div className="xl:grid xl:grid-cols-[minmax(0,1fr)_13rem] xl:gap-12">
      <main id="content" className="min-w-0 py-8 lg:py-10">
        <h1 className="text-3xl font-semibold tracking-tight text-ink sm:text-4xl">{doc.title}</h1>
        <p className="mt-3 text-lg text-muted">{doc.description}</p>
        <article className="doc mt-8">{content}</article>
        <p className="mt-12 text-sm">
          <a href={`${site.repo}/edit/${site.branch}/${doc.file}`} className="text-muted hover:text-ink">
            Edit this page on GitHub
          </a>
        </p>
        <Pager previous={previous} next={next} />
      </main>
      <aside className="hidden xl:block">
        <div className="sticky top-16 max-h-[calc(100vh-4rem)] overflow-y-auto py-10">
          <TableOfContents headings={headings} />
        </div>
      </aside>
    </div>
  );
}
