"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";

export interface ShellItem { key: string; href: string; label: string; match?: string[] }
export interface ShellGroup { key: string; label: string; items: ShellItem[] }

const GROUP_ICONS: Record<string, React.ReactNode> = {
  dashboard: <path d="M2 12h3M19 12h3M9 12h6M5 8.5v7M19 8.5v7M8.5 5.5v13M15.5 5.5v13" />,
  checkins: <><circle cx="9.5" cy="7.5" r="3.5" /><path d="M3 20.5c0-3.9 2.9-6.5 6.5-6.5 1.6 0 3 .5 4.1 1.3M14.5 18.8l2.3 2.2 4.4-4.8" /></>,
  reporting: <path d="M4 20V10M10 20V4M16 20v-7M22 20H2" />,
  operations: <><rect x="3.5" y="5" width="17" height="15.5" rx="2.5" /><path d="M3.5 10h17M8 3v4M16 3v4" /></>,
  groupfit: <><circle cx="12" cy="5" r="2" /><path d="M5 9.5 12 9l7 .5M12 9v5.5M8.5 21l3.5-6.5 3.5 6.5" /></>,
  admin: <path d="M12 3 4 6v6c0 4.5 3.4 8 8 9 4.6-1 8-4.5 8-9V6z" />,
};

function Icon({ name, size = 22 }: { name: string; size?: number }) {
  return (
    <svg className="ico" viewBox="0 0 24 24" width={size} height={size} fill="none" stroke="currentColor" strokeWidth="1.7" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
      {GROUP_ICONS[name]}
    </svg>
  );
}

function useActive(groups: ShellGroup[]) {
  const path = usePathname();
  const hits = (href: string) => (href === "/" ? path === "/" : path === href || path.startsWith(href + "/"));
  let best: { group: ShellGroup; item: ShellItem; len: number } | null = null;
  for (const group of groups) {
    for (const item of group.items) {
      for (const h of [item.href, ...(item.match ?? [])]) {
        if (hits(h) && (!best || h.length > best.len)) best = { group, item, len: h.length };
      }
    }
  }
  return { path, group: best?.group, item: best?.item };
}

/** The lit edge under the current section. It slides between sections with a plain CSS transition. */
function useIndicator(nav: React.RefObject<HTMLElement | null>, path: string) {
  const [box, setBox] = useState<{ x: number; w: number } | null>(null);
  const measure = useCallback(() => {
    const el = nav.current?.querySelector<HTMLElement>("a.on");
    setBox(el ? { x: el.offsetLeft, w: el.offsetWidth } : null);
  }, [nav]);
  useLayoutEffect(measure, [measure, path]);
  useEffect(() => {
    // The font loading changes the widths.
    if (!nav.current || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    ro.observe(nav.current);
    return () => ro.disconnect();
  }, [nav, measure]);
  return box;
}

export default function AppShell({ groups, user, home, soonCount, signOut, dev, children }: {
  groups: ShellGroup[];
  user: { name: string; email: string; role: string };
  home: string;
  soonCount: number;
  signOut?: () => Promise<void>;
  /** The dev copy: shows a "Dev" pill so it's never mistaken for the live app. */
  dev?: boolean;
  children: React.ReactNode;
}) {
  const { path, group: activeGroup, item: activeItem } = useActive(groups);
  const [menu, setMenu] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);
  const navRef = useRef<HTMLElement>(null);
  const subRef = useRef<HTMLElement>(null);

  useEffect(() => { setMenu(false); }, [path]);
  // Phone: like iOS, the page's big title scrolls away and the bar picks it up.
  const [scrolled, setScrolled] = useState(false);
  useEffect(() => {
    const on = () => setScrolled(window.scrollY > 48);
    on();
    window.addEventListener("scroll", on, { passive: true });
    return () => window.removeEventListener("scroll", on);
  }, [path]);
  // Phone: keep the current page's name in view in the strip of pages.
  useEffect(() => {
    const strip = subRef.current;
    const on = strip?.querySelector<HTMLElement>("a.on");
    if (strip && on) strip.scrollLeft = on.offsetLeft - (strip.clientWidth - on.offsetWidth) / 2;
  }, [path]);
  useEffect(() => {
    if (!menu) return;
    const close = (e: MouseEvent | TouchEvent) => { if (!menuRef.current?.contains(e.target as Node)) setMenu(false); };
    const esc = (e: KeyboardEvent) => { if (e.key === "Escape") setMenu(false); };
    document.addEventListener("mousedown", close);
    document.addEventListener("touchstart", close, { passive: true });
    document.addEventListener("keydown", esc);
    return () => {
      document.removeEventListener("mousedown", close);
      document.removeEventListener("touchstart", close);
      document.removeEventListener("keydown", esc);
    };
  }, [menu]);

  const ind = useIndicator(navRef, path);
  const initial = user.name.slice(0, 1).toUpperCase();
  const title = activeItem?.label ?? (path === "/coming-soon" ? "Coming soon" : "");
  const tabs = groups.length > 1;
  const subnav = activeGroup && activeGroup.items.length > 1 ? activeGroup : null;

  // A section opens on its first page; the section's other pages sit in the strip under the bar.
  const sections = groups.map((g) => {
    const active = activeGroup?.key === g.key;
    return { ...g, active, name: g.items.length === 1 ? g.items[0].label : g.label, href: (active && activeItem ? activeItem : g.items[0]).href };
  });

  return (
    <div className={`app${tabs ? " has-tabs" : ""}${subnav ? " has-sub" : ""}${scrolled ? " scrolled" : ""}`}>
      <header className="top">
        <div className="top-row">
          <Link className="brand" href={home} aria-label="Signature Fitness home">
            <img src="/sfLogo-dark.png" alt="" />
            <span>Signature Fitness</span>
          </Link>
          <b className="top-title" aria-hidden>{title}</b>

          <nav className="nav" ref={navRef} aria-label="Main">
            <span className="nav-ind" aria-hidden style={ind ? { transform: `translateX(${ind.x}px)`, width: ind.w, opacity: 1 } : { opacity: 0 }} />
            {sections.map((s) => (
              <Link key={s.key} href={s.href} className={s.active ? "on" : ""} aria-current={s.active ? "page" : undefined}>{s.name}</Link>
            ))}
            {soonCount > 0 && <Link href="/coming-soon" className={path === "/coming-soon" ? "on" : ""}>Coming soon <i>{soonCount}</i></Link>}
          </nav>

          {dev && <span className="env-pill" title="Test copy. Changes here never touch the live app.">Dev</span>}
          <div className="user" ref={menuRef}>
            <button type="button" className="user-btn" aria-expanded={menu} aria-haspopup="menu" aria-label={`Account: ${user.name}`} onClick={() => setMenu((m) => !m)}>
              <span className="avatar-sm">{initial}</span>
              <span className="user-name">{user.name}</span>
              <svg className="user-chev" viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden><path d="m6 9 6 6 6-6" /></svg>
            </button>
            {menu && (
              <div className="user-menu" role="menu">
                <div className="um-head">
                  <span className="avatar-sm lg">{initial}</span>
                  <div><b>{user.name}</b><span>{user.email}</span></div>
                  <em>{user.role}</em>
                </div>
                {soonCount > 0 && <Link className="um-item um-soon" role="menuitem" href="/coming-soon">Coming soon<b>{soonCount}</b></Link>}
                {signOut && (
                  <form action={signOut}>
                    <button type="submit" className="um-item" role="menuitem">Sign out</button>
                  </form>
                )}
              </div>
            )}
          </div>
        </div>
        {subnav && (
          <nav className="subnav" ref={subRef} aria-label={subnav.label}>
            {subnav.items.map((i) => (
              <Link key={i.key} href={i.href} className={activeItem?.key === i.key ? "on" : ""} aria-current={activeItem?.key === i.key ? "page" : undefined}>{i.label}</Link>
            ))}
          </nav>
        )}
      </header>

      <main className="main">{children}</main>

      {tabs && (
        <nav className="tabbar" aria-label="Sections">
          {sections.map((s) => (
            <Link key={s.key} href={s.href} className={s.active ? "on" : ""} aria-current={s.active ? "page" : undefined}>
              <Icon name={s.key} />
              <span>{s.name}</span>
            </Link>
          ))}
        </nav>
      )}
    </div>
  );
}
