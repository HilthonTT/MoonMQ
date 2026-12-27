import { posix } from "node:path";
import * as runtime from "react/jsx-runtime";
import { evaluate } from "@mdx-js/mdx";
import type { Element, Root as HastRoot } from "hast";
import type { Blockquote, Root as MdastRoot } from "mdast";
import { toString } from "hast-util-to-string";
import rehypePrettyCode from "rehype-pretty-code";
import rehypeSlug from "rehype-slug";
import remarkGfm from "remark-gfm";
import { visit } from "unist-util-visit";

import { mdxComponents } from "@/components/docs/mdx-components";
import type { Doc } from "./docs";
import { entries, hrefFor } from "./navigation";
import { codeThemes } from "./shiki";
import { site } from "./site";

export type Heading = { id: string; text: string; depth: number };
export type Section = { id: string; heading: string; text: string };

/** Turns GitHub alerts (> [!NOTE]) into callouts, so the files read well in both places. */
function remarkAlerts() {
  return (tree: MdastRoot) => {
    visit(tree, "blockquote", (node: Blockquote) => {
      const paragraph = node.children[0];
      if (paragraph?.type !== "paragraph") return;
      const text = paragraph.children[0];
      if (text?.type !== "text") return;
      const match = /^\[!(NOTE|TIP|IMPORTANT|WARNING|CAUTION)\]\s*/.exec(text.value);
      if (!match) return;
      const kind = match[1].toLowerCase();
      text.value = text.value.slice(match[0].length);
      node.data = { hName: "aside", hProperties: { className: ["callout"], "data-kind": kind } };
      node.children.unshift({
        type: "paragraph",
        data: { hProperties: { className: ["callout-label"] } },
        children: [{ type: "text", value: kind[0].toUpperCase() + kind.slice(1) }],
      });
    });
  };
}

/** Links between the files work on GitHub; map them to site routes here. */
function resolveHref(href: string, source: string): string {
  if (/^[a-z][a-z0-9+.-]*:/i.test(href) || href.startsWith("#")) return href;
  const [target, hash] = href.split("#");
  const file = posix.normalize(posix.join(posix.dirname(source), target)).replace(/\/$/, "");
  const anchor = hash ? `#${hash}` : "";
  if (file === "README.md" || file === "docs") return hrefFor("") + anchor;
  const entry = entries.find((e) => e.file === file);
  if (entry) return hrefFor(entry.slug) + anchor;
  if (file.endsWith(".mdx")) throw new Error(`${source} links to missing page ${href}`);
  return `${site.repo}/blob/${site.branch}/${file}${anchor}`;
}

function rehypeLinks(source: string) {
  return (tree: HastRoot) => {
    visit(tree, "element", (node: Element) => {
      if (node.tagName === "a" && typeof node.properties.href === "string") {
        node.properties.href = resolveHref(node.properties.href, source);
      }
    });
  };
}

function rehypeOutline(headings: Heading[], sections: Section[]) {
  return (tree: HastRoot) => {
    for (const node of tree.children) {
      if (node.type !== "element") continue;
      const level = /^h([2-3])$/.exec(node.tagName);
      if (level && typeof node.properties.id === "string") {
        const text = toString(node);
        headings.push({ id: node.properties.id, text, depth: Number(level[1]) });
        sections.push({ id: node.properties.id, heading: text, text: "" });
      } else if (node.tagName !== "pre") {
        if (sections.length === 0) sections.push({ id: "", heading: "", text: "" });
        const last = sections[sections.length - 1];
        last.text = `${last.text} ${toString(node)}`.replace(/\s+/g, " ").trim();
      }
    }
  };
}

export async function renderDoc(doc: Doc) {
  const headings: Heading[] = [];
  const sections: Section[] = [];
  const { default: Content } = await evaluate(doc.body, {
    ...runtime,
    format: doc.file.endsWith(".mdx") ? "mdx" : "md",
    remarkPlugins: [remarkGfm, remarkAlerts],
    rehypePlugins: [
      rehypeSlug,
      [rehypeLinks, doc.file],
      [rehypeOutline, headings, sections],
      [rehypePrettyCode, { theme: codeThemes, keepBackground: false }],
    ],
  });
  return { content: <Content components={mdxComponents} />, headings, sections };
}
