import { loadDoc } from "@/lib/docs";
import { renderDoc } from "@/lib/mdx";
import { entries } from "@/lib/navigation";

export type SearchEntry = { page: string; heading: string; href: string; text: string };

export const dynamic = "force-static";

const MAX_TEXT = 600;

export async function GET() {
  const pages = await Promise.all(
    entries.map(async ({ slug }): Promise<SearchEntry[]> => {
      const doc = (await loadDoc(slug))!;
      const { sections } = await renderDoc(doc);
      return [
        { page: doc.title, heading: "", href: doc.href, text: doc.description },
        ...sections
          .filter((s) => s.id)
          .map((s) => ({
            page: doc.title,
            heading: s.heading,
            href: `${doc.href}#${s.id}`,
            text: s.text.slice(0, MAX_TEXT),
          })),
      ];
    }),
  );
  return Response.json(pages.flat());
}
