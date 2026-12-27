import Link from "next/link";
import { ArrowLeft, ArrowRight } from "lucide-react";

import type { DocLink } from "@/lib/docs";

export function Pager({ previous, next }: { previous?: DocLink; next?: DocLink }) {
  return (
    <nav aria-label="Previous and next page" className="mt-12 flex justify-between gap-6 border-t border-line pt-6 text-sm font-medium">
      {previous ? (
        <Link href={previous.href} className="inline-flex items-center gap-2 text-accent hover:underline">
          <ArrowLeft className="size-4 shrink-0" /> {previous.title}
        </Link>
      ) : <span />}
      {next && (
        <Link href={next.href} className="inline-flex items-center gap-2 text-right text-accent hover:underline">
          {next.title} <ArrowRight className="size-4 shrink-0" />
        </Link>
      )}
    </nav>
  );
}
