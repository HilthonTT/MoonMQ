import Link from "next/link";

import { SearchDialog } from "@/components/docs/search";
import { site } from "@/lib/site";
import { GithubIcon } from "./github-icon";
import { Logo } from "./logo";
import { ThemeToggle } from "./theme-toggle";

const links = [
  { href: "/docs/", label: "Docs" },
  { href: "/docs/client/", label: "Client API" },
  { href: "/docs/architecture/", label: "Architecture" },
];

export function SiteHeader() {
  return (
    <header className="sticky top-0 z-40 border-b border-line bg-page">
      <div className="container flex h-16 items-center gap-6">
        <Link href="/" aria-label="MoonMQ home">
          <Logo />
        </Link>
        <nav aria-label="Main" className="hidden items-center gap-5 text-sm md:flex">
          {links.map((link) => (
            <Link key={link.href} href={link.href} className="text-muted hover:text-ink">
              {link.label}
            </Link>
          ))}
        </nav>
        <div className="ml-auto flex items-center gap-1">
          <SearchDialog />
          <ThemeToggle />
          <a href={site.repo} aria-label="MoonMQ on GitHub" className="icon-button">
            <GithubIcon />
          </a>
        </div>
      </div>
    </header>
  );
}
