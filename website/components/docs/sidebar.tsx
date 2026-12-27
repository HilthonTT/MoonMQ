"use client";

import Link from "next/link";
import { usePathname } from "next/navigation";

import type { DocLink } from "@/lib/docs";

export type SidebarSection = { title: string; links: DocLink[] };

export function Sidebar({ sections }: { sections: SidebarSection[] }) {
  const path = usePathname().replace(/\/?$/, "/");
  return (
    <nav aria-label="Documentation" className="space-y-7 text-sm">
      {sections.map((section) => (
        <div key={section.title}>
          <p className="mb-2 font-semibold text-ink">{section.title}</p>
          <ul className="border-l border-line">
            {section.links.map((link) => {
              const active = path === link.href;
              return (
                <li key={link.href}>
                  <Link
                    href={link.href}
                    aria-current={active ? "page" : undefined}
                    className={`-ml-px block border-l py-1 pl-4 ${
                      active
                        ? "border-accent font-medium text-accent"
                        : "border-transparent text-muted hover:border-muted hover:text-ink"
                    }`}
                  >
                    {link.title}
                  </Link>
                </li>
              );
            })}
          </ul>
        </div>
      ))}
    </nav>
  );
}

/** The same menu for narrow screens; remounts, and so closes, on navigation. */
export function MobileSidebar({ sections }: { sections: SidebarSection[] }) {
  return (
    <details key={usePathname()} className="border-b border-line lg:hidden">
      <summary className="cursor-pointer py-3 text-sm font-medium text-ink">All pages</summary>
      <div className="pt-2 pb-6">
        <Sidebar sections={sections} />
      </div>
    </details>
  );
}
