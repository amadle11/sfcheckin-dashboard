"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useRef, useState } from "react";

export interface ShellItem { key: string; href: string; label: string; match?: string[] }
export interface ShellGroup { key: string; label: string; items: ShellItem[] }

const GROUP_ICONS: Record<string, React.ReactNode> = {
  dashboard: <path d="M3.5 11 12 4l8.5 7M6 9.5V20h12V9.5M10 20v-5.5h4V20" />,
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

interface ShellUser { name: string; email: string; role: string }

/** The account button and its menu: at the foot of the side menu on a computer, top right on a phone. */
function Account({ user, path, soonCount, signOut }: { user: ShellUser; path: string; soonCount: number; signOut?: () => Promise<void> }) {
  const [menu, setMenu] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);
  useEffect(() => { setMenu(false); }, [path]);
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
  const initial = user.name.slice(0, 1).toUpperCase();
  return (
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
  );
}

export default function AppShell({ groups, user, home, soonCount, signOut, dev, children }: {
  groups: ShellGroup[];
  user: ShellUser;
  home: string;
  soonCount: number;
  signOut?: () => Promise<void>;
  /** The dev copy: shows a "Dev" pill so it's never mistaken for the live app. */
  dev?: boolean;
  children: React.ReactNode;
}) {
  const { path, group: activeGroup, item: activeItem } = useActive(groups);
  const subRef = useRef<HTMLElement>(null);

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

  const title = activeItem?.label ?? (path === "/coming-soon" ? "Coming soon" : "");
  const tabs = groups.length > 1;
  const subnav = activeGroup && activeGroup.items.length > 1 ? activeGroup : null;

  // Phone: a section opens on its first page; its other pages sit in the strip under the bar.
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

          {dev && <span className="env-pill" title="Test copy. Changes here never touch the live app.">Dev</span>}
          <Account user={user} path={path} soonCount={soonCount} signOut={signOut} />
        </div>
        {subnav && (
          <nav className="subnav" ref={subRef} aria-label={subnav.label}>
            {subnav.items.map((i) => (
              <Link key={i.key} href={i.href} className={activeItem?.key === i.key ? "on" : ""} aria-current={activeItem?.key === i.key ? "page" : undefined}>{i.label}</Link>
            ))}
          </nav>
        )}
      </header>

      {/* Computer: every page in one menu that stays put, so nothing is more than one press away. */}
      <aside className="side">
        <Link className="brand" href={home} aria-label="Signature Fitness home">
          <img src="/sfLogo-dark.png" alt="" />
          <span>Signature Fitness</span>
        </Link>
        <nav className="side-nav" aria-label="Main">
          {groups.map((g) => {
            // A section named after its first page ("Home") is that page's own link, not a heading above it.
            const lead = g.items.length === 1 || g.items[0].label === g.label;
            return (
              <div key={g.key} className="side-group" role="group" aria-label={g.label}>
                {!lead && <span className="side-label"><Icon name={g.key} size={18} />{g.label}</span>}
                {g.items.map((i, n) => {
                  const on = activeItem?.key === i.key;
                  const first = lead && n === 0;
                  return (
                    <Link key={i.key} href={i.href} className={`${first ? "" : "sub"}${on ? " on" : ""}`} aria-current={on ? "page" : undefined}>
                      {first && <Icon name={g.key} size={18} />}{i.label}
                    </Link>
                  );
                })}
              </div>
            );
          })}
          {soonCount > 0 && <Link href="/coming-soon" className={path === "/coming-soon" ? "on" : ""}>Coming soon <i>{soonCount}</i></Link>}
        </nav>
        <div className="side-foot">
          <Account user={user} path={path} soonCount={soonCount} signOut={signOut} />
          {dev && <span className="env-pill" title="Test copy. Changes here never touch the live app.">Dev</span>}
        </div>
      </aside>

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
