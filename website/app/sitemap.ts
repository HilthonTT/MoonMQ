import type { MetadataRoute } from "next";

import { entries, hrefFor } from "@/lib/navigation";
import { site } from "@/lib/site";

export const dynamic = "force-static";

export default function sitemap(): MetadataRoute.Sitemap {
  return ["/", ...entries.map((e) => hrefFor(e.slug))].map((path) => ({ url: site.url + path }));
}
