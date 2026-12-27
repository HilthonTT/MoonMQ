import Link from "next/link";

import { site } from "@/lib/site";
import { Logo } from "./logo";

export function SiteFooter() {
  return (
    <footer className="border-t border-line">
      <div className="container flex flex-col gap-4 py-8 text-sm text-muted sm:flex-row sm:items-center sm:justify-between">
        <Logo />
        <nav aria-label="Footer" className="flex flex-wrap gap-x-6 gap-y-2">
          <Link href="/docs/" className="hover:text-ink">Docs</Link>
          <Link href="/docs/contributing/" className="hover:text-ink">Contributing</Link>
          <a href={`${site.repo}/security/policy`} className="hover:text-ink">Security policy</a>
          <a href={`${site.repo}/blob/${site.branch}/LICENSE`} className="hover:text-ink">MIT license</a>
        </nav>
      </div>
    </footer>
  );
}
