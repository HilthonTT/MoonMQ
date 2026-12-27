import Link from "next/link";

export default function NotFound() {
  return (
    <main id="content" className="container flex-1 py-24">
      <h1 className="text-3xl font-semibold text-ink">Page not found</h1>
      <p className="mt-3 text-muted">
        It may have moved. Try the <Link href="/docs/" className="text-accent hover:underline">documentation</Link>.
      </p>
    </main>
  );
}
