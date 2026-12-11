"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";

export interface ShellItem { key: string; href: string; label: string; match?: string[] }
export interface ShellGroup { key: string; label: string; items: ShellItem[] }

const GROUP_ICONS: Record<string, React.ReactNode> = {
  dashboard: <path d="M3 10.5 12 3l9 7.5V20a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1z" />,
  reporting: <path d="M4 20V10M10 20V4M16 20v-7M22 20H2" />,
  operations: <><rect x="3.5" y="5" width="17" height="15.5" rx="2.5" /><path d="M3.5 10h17M8 3v4M16 3v4" /></>,
  groupfit: <><circle cx="12" cy="5" r="2" /><path d="M5 9.5 12 9l7 .5M12 9v5.5M8.5 21l3.5-6.5 3.5 6.5" /></>,
  admin: <path d="M12 3 4 6v6c0 4.5 3.4 8 8 9 4.6-1 8-4.5 8-9V6z" />,
  soon: <path d="M12 7v5l3 2M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z" />,
};

function Icon({ name, size = 18 }: { name: string; size?: number }) {
  return (
    <svg className="ico" viewBox="0 0 24 24" width={size} height={size} fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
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

/** A highlight that glides to whichever menu row is current. Plain CSS transitions, so it works without GSAP. */
function useIndicator(nav: React.RefObject<HTMLElement | null>, deps: unknown[]) {
  const [box, setBox] = useState<{ y: number; h: number } | null>(null);
  const measure = useCallback(() => {
    const root = nav.current;
    if (!root) return;
    const sub = root.querySelector<HTMLElement>(".side-group.open .side-sub a.on");
    const el = sub ?? root.querySelector<HTMLElement>(".side-link.on, .side-group.has-active > .side-link");
    setBox(el ? { y: el.offsetTop, h: el.offsetHeight } : null);
  }, [nav]);
  // eslint-disable-next-line react-hooks/exhaustive-deps
  useLayoutEffect(measure, deps);
  useEffect(() => {
    const root = nav.current;
    if (!root || typeof ResizeObserver === "undefined") return;
    const ro = new ResizeObserver(measure);
    root.querySelectorAll(".side-sub").forEach((s) => ro.observe(s));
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
  const [open, setOpen] = useState<Record<string, boolean>>({});
  const [menu, setMenu] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);
  const navRef = useRef<HTMLElement>(null);

  useEffect(() => { setMenu(false); }, [path]);
  // Phone: like iOS, the page's big title scrolls away and the bar picks it up.
  const [scrolled, setScrolled] = useState(false);
  useEffect(() => {
    const on = () => setScrolled(window.scrollY > 56);
    on();
    window.addEventListener("scroll", on, { passive: true });
    return () => window.removeEventListener("scroll", on);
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

  const isOpen = (g: ShellGroup) => open[g.key] ?? g.key === activeGroup?.key;
  const ind = useIndicator(navRef, [path, open]);
  const initial = user.name.slice(0, 1).toUpperCase();
  const title = activeItem?.label ?? (path === "/coming-soon" ? "Coming soon" : "");
  // Phone: a tab bar when there's somewhere else to go, and the section's pages as a strip under the title.
  const tabs = groups.length > 1;
  const subnav = activeGroup && activeGroup.items.length > 1 ? activeGroup : null;

  return (
    <div className={`app${tabs ? " has-tabs" : ""}${scrolled ? " scrolled" : ""}`}>
      <aside className="side" aria-label="Main">
        <Link className="side-brand" href={home}>
          <img src="/sfLogo-dark.png" alt="" />
          <span>Signature<br />Fitness</span>
        </Link>

        <nav className="side-nav" ref={navRef}>
          <span className="side-ind" aria-hidden style={ind ? { transform: `translateY(${ind.y}px)`, height: ind.h, opacity: 1 } : { opacity: 0 }} />
          {groups.map((g) => {
            const single = g.items.length === 1 ? g.items[0] : null;
            const active = activeGroup?.key === g.key;
            if (single) {
              return (
                <Link key={g.key} href={single.href} className={`side-link${active ? " on" : ""}`} aria-current={active ? "page" : undefined}>
                  <Icon name={g.key} /><span>{single.label}</span>
                </Link>
              );
            }
            const expanded = isOpen(g);
            return (
              <div key={g.key} className={`side-group${expanded ? " open" : ""}${active ? " has-active" : ""}`}>
                <button type="button" className="side-link" aria-expanded={expanded} onClick={() => setOpen((o) => ({ ...o, [g.key]: !expanded }))}>
                  <Icon name={g.key} /><span>{g.label}</span>
                  <svg className="chev" viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden><path d="m9 6 6 6-6 6" /></svg>
                </button>
                <div className="side-sub">
                  <div>
                    {g.items.map((i) => (
                      <Link key={i.key} href={i.href} tabIndex={expanded ? undefined : -1} className={activeItem?.key === i.key ? "on" : ""} aria-current={activeItem?.key === i.key ? "page" : undefined}>{i.label}</Link>
                    ))}
                  </div>
                </div>
              </div>
            );
          })}
        </nav>

        {soonCount > 0 && (
          <Link href="/coming-soon" className={`side-soon${path === "/coming-soon" ? " on" : ""}`}>
            <Icon name="soon" /><span>Coming soon</span><b>{soonCount}</b>
          </Link>
        )}
      </aside>

      <div className="frame">
        <header className="top">
          <Link className="top-mark" href={home} aria-label="Home"><img src="/sfLogo.png" alt="" /></Link>
          <div className="crumbs">
            {activeGroup && activeGroup.items.length > 1 && <><span>{activeGroup.label}</span><i>/</i></>}
            <b>{title}</b>
          </div>
          {dev && <span className="env-pill" title="Test copy. Changes here never touch the live app.">Dev</span>}
          <div className="user" ref={menuRef}>
            <button type="button" className="user-btn" aria-expanded={menu} aria-haspopup="menu" onClick={() => setMenu((m) => !m)}>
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
          {subnav && (
            <nav className="subnav" aria-label={subnav.label}>
              {subnav.items.map((i) => (
                <Link key={i.key} href={i.href} className={activeItem?.key === i.key ? "on" : ""} aria-current={activeItem?.key === i.key ? "page" : undefined}>{i.label}</Link>
              ))}
            </nav>
          )}
        </header>
        <main className="main">{children}</main>
      </div>

      {tabs && (
        <nav className="tabbar" aria-label="Sections">
          {groups.map((g) => {
            const active = activeGroup?.key === g.key;
            const target = g.items.find((i) => i.key === activeItem?.key) ?? g.items[0];
            return (
              <Link key={g.key} href={active ? target.href : g.items[0].href} className={active ? "on" : ""} aria-current={active ? "page" : undefined}>
                <Icon name={g.key} size={22} />
                <span>{g.items.length === 1 ? g.items[0].label : g.label}</span>
              </Link>
            );
          })}
        </nav>
      )}
    </div>
  );
}
