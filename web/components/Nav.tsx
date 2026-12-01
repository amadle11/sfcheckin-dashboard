"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useState } from "react";

export interface NavItem {
  key: string;
  href: string;
  label: string;
  section: string;
  child?: boolean;
  /** Other paths that light this item up, e.g. Time Off's external view. */
  match?: string[];
}

const ICONS: Record<string, React.ReactNode> = {
  dashboard: <path d="M4 4h7v7H4zM13 4h7v4h-7zM13 10h7v10h-7zM4 13h7v7H4z" />,
  projects: <path d="M5 4v16M5 5h11l-2 4 2 4H5" />,
  checkin: <path d="M3 12h4l3-7 4 14 3-7h4" />,
  athletics: <path d="M12 3 4 7v5c0 4.5 3.4 8 8 9 4.6-1 8-4.5 8-9V7l-8-4z" />,
  "time-off": <path d="M4 6h16v14H4zM4 10h16M8 3v5M16 3v5" />,
  "time-off-manage": <path d="M4 6h16v14H4zM4 10h16M8 3v5M16 3v5" />,
  admin: <path d="M9 11a4 4 0 1 0 0-8 4 4 0 0 0 0 8zM2 21c0-3.9 3.1-7 7-7s7 3.1 7 7M17 3.5a4 4 0 0 1 0 7.5M22 21c0-3-1.8-5.6-4.5-6.6" />,
  settings: <path d="M12 15a3 3 0 1 0 0-6 3 3 0 0 0 0 6zM19.4 15a1.7 1.7 0 0 0 .3 1.8l.1.1a2 2 0 1 1-2.8 2.8l-.1-.1a1.7 1.7 0 0 0-1.8-.3 1.7 1.7 0 0 0-1 1.5V21a2 2 0 1 1-4 0v-.1a1.7 1.7 0 0 0-1.1-1.5 1.7 1.7 0 0 0-1.8.3l-.1.1a2 2 0 1 1-2.8-2.8l.1-.1a1.7 1.7 0 0 0 .3-1.8 1.7 1.7 0 0 0-1.5-1H3a2 2 0 1 1 0-4h.1a1.7 1.7 0 0 0 1.5-1.1 1.7 1.7 0 0 0-.3-1.8l-.1-.1a2 2 0 1 1 2.8-2.8l.1.1a1.7 1.7 0 0 0 1.8.3H9a1.7 1.7 0 0 0 1-1.5V3a2 2 0 1 1 4 0v.1a1.7 1.7 0 0 0 1 1.5 1.7 1.7 0 0 0 1.8-.3l.1-.1a2 2 0 1 1 2.8 2.8l-.1.1a1.7 1.7 0 0 0-.3 1.8V9a1.7 1.7 0 0 0 1.5 1H21a2 2 0 1 1 0 4h-.1a1.7 1.7 0 0 0-1.5 1z" />,
};
const FALLBACK = <path d="M5 5h14v14H5z" />;

export function Icon({ name }: { name: string }) {
  return (
    <svg className="ico" viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
      {ICONS[name] ?? FALLBACK}
    </svg>
  );
}

export default function Nav({ items }: { items: NavItem[] }) {
  const path = usePathname();
  const [open, setOpen] = useState(false);
  useEffect(() => setOpen(false), [path]);
  const sections = [...new Set(items.map((i) => i.section))];
  const hits = (href: string) => (href === "/" ? path === "/" : path === href || path.startsWith(href + "/"));
  // The most specific match wins, so /time-off/manage doesn't also light up /time-off.
  const scored = items
    .map((i) => ({ key: i.key, len: Math.max(...[i.href, ...(i.match ?? [])].map((h) => (hits(h) ? h.length : -1))) }))
    .filter((s) => s.len >= 0)
    .sort((a, b) => b.len - a.len);
  const active = scored[0]?.key;
  return (
    <>
      <button className="nav-toggle" type="button" aria-expanded={open} aria-controls="app-nav" onClick={() => setOpen((v) => !v)}>
        <span /><span /><span /><b>Menu</b>
      </button>
      <nav id="app-nav" className={`nav${open ? " open" : ""}`}>
        {sections.map((s) => (
          <div key={s} className="nav-group">
            <div className="nav-section">{s}</div>
            {items
              .filter((i) => i.section === s)
              .map((i) => (
                <Link key={i.key} href={i.href} className={`${i.child ? "child " : ""}${active === i.key ? "active" : ""}`} aria-current={active === i.key ? "page" : undefined}>
                  {!i.child && <Icon name={i.key} />}
                  <span>{i.label}</span>
                </Link>
              ))}
          </div>
        ))}
      </nav>
    </>
  );
}
