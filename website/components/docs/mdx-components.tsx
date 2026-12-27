import Link from "next/link";
import type { MDXComponents } from "mdx/types";

import { CopyButton } from "@/components/copy-button";

export const mdxComponents: MDXComponents = {
  a: ({ href = "", children, ...rest }) =>
    href.startsWith("/") ? (
      <Link href={href} {...rest}>{children}</Link>
    ) : (
      <a href={href} {...rest}>{children}</a>
    ),
  pre: (props) => (
    <div className="code-block">
      <pre {...props} />
      <CopyButton />
    </div>
  ),
  table: (props) => (
    <div className="table-scroll" tabIndex={0} role="region" aria-label="Table">
      <table {...props} />
    </div>
  ),
};
