import { codeToHtml } from "shiki";

import { codeThemes } from "@/lib/shiki";
import { CopyButton } from "./copy-button";

/** Highlighted code outside the docs pages; matches what MDX fences render to. */
export async function CodeBlock({ code, lang }: { code: string; lang: string }) {
  const html = await codeToHtml(code.trim(), { lang, themes: codeThemes, defaultColor: false });
  return (
    <div className="code-block">
      <div dangerouslySetInnerHTML={{ __html: html }} />
      <CopyButton />
    </div>
  );
}
