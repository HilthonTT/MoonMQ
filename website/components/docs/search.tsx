"use client";

import Link from "next/link";
import { useEffect, useMemo, useRef, useState } from "react";
import { Search } from "lucide-react";

import { withBase } from "@/lib/site";
import type { SearchEntry } from "@/app/search-index.json/route";

const MAX_RESULTS = 8;

function search(index: SearchEntry[], query: string): SearchEntry[] {
  const terms = query.toLowerCase().split(/\s+/).filter(Boolean);
  if (terms.length === 0) return [];
  return index
    .map((entry) => {
      const title = `${entry.page} ${entry.heading}`.toLowerCase();
      const text = entry.text.toLowerCase();
      let score = 0;
      for (const term of terms) {
        if (title.includes(term)) score += 10;
        else if (text.includes(term)) score += 1;
        else return { entry, score: 0 };
      }
      return { entry, score };
    })
    .filter((r) => r.score > 0)
    .sort((a, b) => b.score - a.score)
    .slice(0, MAX_RESULTS)
    .map((r) => r.entry);
}

export function SearchDialog() {
  const dialog = useRef<HTMLDialogElement>(null);
  const [index, setIndex] = useState<SearchEntry[]>();
  const [failed, setFailed] = useState(false);
  const [query, setQuery] = useState("");
  const results = useMemo(() => search(index ?? [], query), [index, query]);

  const open = () => {
    dialog.current?.showModal();
    if (index) return;
    setFailed(false);
    fetch(withBase("/search-index.json"))
      .then((r) => (r.ok ? r.json() : Promise.reject(new Error(String(r.status)))))
      .then(setIndex)
      .catch(() => setFailed(true));
  };

  useEffect(() => {
    const onKey = (event: KeyboardEvent) => {
      if (event.key.toLowerCase() === "k" && (event.metaKey || event.ctrlKey)) {
        event.preventDefault();
        open();
      }
    };
    window.addEventListener("keydown", onKey);
    return () => window.removeEventListener("keydown", onKey);
  });

  return (
    <>
      <button
        type="button"
        onClick={open}
        aria-label="Search the docs"
        className="flex h-9 items-center gap-2 rounded-md border border-line px-2.5 text-sm text-muted hover:text-ink sm:w-48"
      >
        <Search className="size-4" />
        <span className="hidden sm:inline">Search</span>
        <kbd className="ml-auto hidden font-mono text-xs sm:inline">Ctrl K</kbd>
      </button>
      <dialog
        ref={dialog}
        aria-label="Search the docs"
        className="search-dialog"
        onClick={(event) => event.target === event.currentTarget && dialog.current?.close()}
      >
        <div className="p-3">
          <input
            autoFocus
            type="search"
            value={query}
            onChange={(event) => setQuery(event.target.value)}
            onKeyDown={(event) => {
              if (event.key === "Enter") {
                event.currentTarget.closest("dialog")?.querySelector<HTMLAnchorElement>("a")?.click();
              }
            }}
            placeholder="Search the docs"
            aria-label="Search the docs"
            className="w-full rounded-md border border-line bg-page px-3 py-2 text-ink outline-none focus:border-accent"
          />
          <ul className="mt-2">
            {results.map((r) => (
              <li key={r.href}>
                <Link
                  href={r.href}
                  onClick={() => dialog.current?.close()}
                  className="block rounded-md px-3 py-2 hover:bg-subtle focus:bg-subtle"
                >
                  <span className="block text-sm font-medium text-ink">{r.heading || r.page}</span>
                  <span className="block truncate text-sm text-muted">
                    {r.heading ? `${r.page}: ` : ""}
                    {r.text}
                  </span>
                </Link>
              </li>
            ))}
          </ul>
          {failed && <p className="px-3 py-2 text-sm text-muted">The search index could not be loaded.</p>}
          {!failed && index && query.trim() && results.length === 0 && (
            <p className="px-3 py-2 text-sm text-muted">No matches for “{query}”.</p>
          )}
        </div>
      </dialog>
    </>
  );
}
