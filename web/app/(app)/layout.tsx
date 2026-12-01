import Link from "next/link";
import { redirect } from "next/navigation";
import Nav, { type NavItem } from "@/components/Nav";
import { getAccess, homeFor } from "@/lib/access";
import { SECTIONS } from "@/lib/pages";
import { ROLE_LABEL } from "@/lib/pages";

export const dynamic = "force-dynamic";

// Menu paths that light up a page besides its own.
const ALSO: Record<string, string[]> = {
  projects: ["/completed"],
  "time-off-manage": ["/time-off"],
};

export default async function AppLayout({ children }: { children: React.ReactNode }) {
  const access = await getAccess();
  if (!access) redirect("/signin");
  const { user, pages, can } = access;
  const items: NavItem[] = [];
  for (const sec of SECTIONS) {
    for (const p of pages) {
      if (p.section !== sec.key || p.noMenu) continue;
      // Managers get one Time Off item with an Internal / External switch on the page.
      if (p.key === "time-off" && can("time-off-manage")) continue;
      items.push({ key: p.key, href: p.href, label: p.label, section: sec.label, child: !!p.parent && can(p.parent), match: ALSO[p.key] });
    }
  }
  const devMode = process.env.NODE_ENV !== "production" && !!process.env.DEV_LOGIN_EMAIL;
  return (
    <div className="shell">
      <aside className="sidebar">
        <Link className="brand" href={homeFor(access)}>
          <img src="/sfLogo-dark.png" alt="" />
          <span>Signature<br />Fitness</span>
        </Link>
        <Nav items={items} />
        <div className="me">
          <div className="me-avatar" aria-hidden>{user.name.slice(0, 1).toUpperCase()}</div>
          <div className="me-who">
            <b>{user.name}</b>
            <span>{ROLE_LABEL[user.role] ?? user.role}</span>
          </div>
          {!devMode && (
            <form
              action={async () => {
                "use server";
                const { signOut } = await import("@/auth");
                await signOut({ redirectTo: "/signin" });
              }}
            >
              <button type="submit" title="Sign out" aria-label="Sign out">
                <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="1.8" strokeLinecap="round" strokeLinejoin="round" aria-hidden><path d="M15 4h4v16h-4M10 8l-4 4 4 4M6 12h10" /></svg>
              </button>
            </form>
          )}
        </div>
      </aside>
      <main className="main">{children}</main>
    </div>
  );
}
