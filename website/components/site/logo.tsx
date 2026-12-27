/** Same geometry as assets/logo.svg. */
export function LogoMark({ className = "size-7" }: { className?: string }) {
  return (
    <svg viewBox="0 0 512 512" className={className} aria-hidden="true">
      <rect width="512" height="512" rx="112" fill="#2F55D4" />
      <path fill="#FFFFFF" d="M104 400V112H164L256 282 348 112H408V400H344V237L256 400 168 237V400Z" />
      <circle cx="256" cy="146" r="46" fill="#B9C8FF" />
    </svg>
  );
}

export function Logo() {
  return (
    <span className="flex items-center gap-2.5 text-ink">
      <LogoMark />
      <span className="text-lg font-semibold tracking-tight">MoonMQ</span>
    </span>
  );
}
