"use client";
import Link from "next/link";
import { usePathname } from "next/navigation";
import { useEffect, useRef, useState } from "react";

export interface ShellItem { key: string; href: string; label: string; match?: string[] }
export interface ShellGroup { key: string; label: string; items: ShellItem[] }

const GROUP_ICONS: Record<string, React.ReactNode> = {
  dashboard: <path d="M3 10.5 12 3l9 7.5V20a1 1 0 0 1-1 1h-5v-6H9v6H4a1 1 0 0 1-1-1z" />,
  reporting: <path d="M4 20V10M10 20V4M16 20v-7M22 20H2" />,
  operations: <path d="M4 6h16v14H4zM4 10h16M8 3v5M16 3v5" />,
  admin: <path d="M12 3 4 6v6c0 4.5 3.4 8 8 9 4.6-1 8-4.5 8-9V6z" />,
  soon: <path d="M12 7v5l3 2M12 21a9 9 0 1 0 0-18 9 9 0 0 0 0 18z" />,
};

function Icon({ name }: { name: string }) {
  return (
    <svg className="ico" viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden>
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

export default function AppShell({ groups, user, home, soonCount, signOut, children }: {
  groups: ShellGroup[];
  user: { name: string; email: string; role: string };
  home: string;
  soonCount: number;
  signOut?: () => Promise<void>;
  children: React.ReactNode;
}) {
  const { path, group: activeGroup, item: activeItem } = useActive(groups);
  const [open, setOpen] = useState<Record<string, boolean>>({});
  const [drawer, setDrawer] = useState(false);
  const [menu, setMenu] = useState(false);
  const menuRef = useRef<HTMLDivElement>(null);

  useEffect(() => { setDrawer(false); setMenu(false); }, [path]);
  useEffect(() => {
    if (!menu) return;
    const close = (e: MouseEvent) => { if (!menuRef.current?.contains(e.target as Node)) setMenu(false); };
    document.addEventListener("mousedown", close);
    return () => document.removeEventListener("mousedown", close);
  }, [menu]);

  const isOpen = (g: ShellGroup) => open[g.key] ?? g.key === activeGroup?.key;
  const initial = user.name.slice(0, 1).toUpperCase();

  return (
    <div className={`app${drawer ? " drawer-open" : ""}`}>
      <aside className="side" aria-label="Main">
        <Link className="side-brand" href={home}>
          <img src="/sfLogo-dark.png" alt="" />
          <span>Signature Fitness</span>
        </Link>

        <nav className="side-nav">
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
                  {g.items.map((i) => (
                    <Link key={i.key} href={i.href} className={activeItem?.key === i.key ? "on" : ""} aria-current={activeItem?.key === i.key ? "page" : undefined}>{i.label}</Link>
                  ))}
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
      <button className="scrim" aria-label="Close menu" tabIndex={-1} onClick={() => setDrawer(false)} />

      <div className="frame">
        <header className="top">
          <button className="burger" type="button" aria-label="Open menu" onClick={() => setDrawer(true)}>
            <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="2" strokeLinecap="round" aria-hidden><path d="M4 7h16M4 12h16M4 17h16" /></svg>
          </button>
          <div className="crumbs">
            {activeGroup && activeGroup.items.length > 1 && <><span>{activeGroup.label}</span><i>/</i></>}
            <b>{activeItem?.label ?? (path === "/coming-soon" ? "Coming soon" : "")}</b>
          </div>
          <div className="user" ref={menuRef}>
            <button type="button" className="user-btn" aria-expanded={menu} aria-haspopup="menu" onClick={() => setMenu((m) => !m)}>
              <span className="avatar-sm">{initial}</span>
              <span className="user-name">{user.name}</span>
              <svg viewBox="0 0 24 24" width="14" height="14" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden><path d="m6 9 6 6 6-6" /></svg>
            </button>
            {menu && (
              <div className="user-menu" role="menu">
                <div className="um-head"><b>{user.name}</b><span>{user.email}</span><em>{user.role}</em></div>
                {signOut && (
                  <form action={signOut}>
                    <button type="submit" role="menuitem">Sign out</button>
                  </form>
                )}
              </div>
            )}
          </div>
        </header>
        <main className="main">{children}</main>
      </div>
    </div>
  );
}
