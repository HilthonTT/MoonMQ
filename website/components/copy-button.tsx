"use client";

import { useState } from "react";
import { Check, Copy } from "lucide-react";

export function CopyButton() {
  const [copied, setCopied] = useState(false);
  return (
    <button
      type="button"
      aria-label={copied ? "Copied" : "Copy code"}
      className="copy-button"
      onClick={async (event) => {
        const code = event.currentTarget.parentElement?.querySelector("code");
        if (!code) return;
        await navigator.clipboard.writeText(code.innerText.trimEnd());
        setCopied(true);
        setTimeout(() => setCopied(false), 1500);
      }}
    >
      {copied ? <Check className="size-3.5" /> : <Copy className="size-3.5" />}
    </button>
  );
}
