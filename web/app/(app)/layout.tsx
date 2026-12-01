import { redirect } from "next/navigation";
import AppShell, { type ShellGroup } from "@/components/AppShell";
import { getAccess, homeFor, isEnabled } from "@/lib/access";
import { COMING_SOON, SECTIONS, ROLE_LABEL, pageByKey } from "@/lib/pages";

export const dynamic = "force-dynamic";

// Menu paths that light up a page besides its own.
const ALSO: Record<string, string[]> = {
  projects: ["/completed"],
  "time-off-manage": ["/time-off"],
};

export default async function AppLayout({ children }: { children: React.ReactNode }) {
  const access = await getAccess();
  if (!access) redirect("/signin");
  const { user, pages, can, settings } = access;

  const groups: ShellGroup[] = SECTIONS.map((sec) => ({
    key: sec.key,
    label: sec.label,
    items: pages
      .filter((p) => p.section === sec.key && !p.noMenu)
      // Managers get one Time Off item with an Internal / External switch on the page.
      .filter((p) => !(p.key === "time-off" && can("time-off-manage")))
      .map((p) => ({ key: p.key, href: p.href, label: p.label, match: ALSO[p.key] })),
  })).filter((g) => g.items.length > 0);

  // Everyone with the Overview sees what's planned; staff with only Time Off don't.
  const soon = can("dashboard")
    ? COMING_SOON.filter((c) => { const p = pageByKey(c.key); return !p || !isEnabled(p, settings); }).length
    : 0;

  const devMode = process.env.NODE_ENV !== "production" && !!process.env.DEV_LOGIN_EMAIL;
  async function signOut() {
    "use server";
    const { signOut } = await import("@/auth");
    await signOut({ redirectTo: "/signin" });
  }

  return (
    <AppShell
      groups={groups}
      user={{ name: user.name, email: user.email, role: ROLE_LABEL[user.role] ?? user.role }}
      home={homeFor(access)}
      soonCount={soon}
      signOut={devMode ? undefined : signOut}
    >
      {children}
    </AppShell>
  );
}
