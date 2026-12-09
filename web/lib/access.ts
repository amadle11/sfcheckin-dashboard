import "server-only";
import { cache } from "react";
import { notFound, redirect } from "next/navigation";
import { store } from "./store";
import { getSettings } from "./settings";
import { isDev } from "./env";
import { GRANTABLE, MODULES_REV, PAGES, pageByKey, type Page, type PageKey } from "./pages";
import type { AppSettings, AppUser } from "./types";

// Who can open what. Every page, server action and API route checks here on the server;
// the menu only mirrors it. `npm run check:access` fails the build if a page or action
// forgets to.

const adminEmails = () =>
  (process.env.ADMIN_EMAILS || "")
    .split(",")
    .map((e) => e.trim().toLowerCase())
    .filter(Boolean);

export async function isAllowedEmail(email: string): Promise<boolean> {
  if (adminEmails().includes(email)) return true;
  const user = await (await store()).getUser(email);
  // The dev copy holds a snapshot of live people, so it only lets admins in: someone removed
  // on the live app must not keep a way in through dev.
  if (isDev()) return !!user?.active && user.role === "admin";
  return !!user?.active;
}

function devEmail(): string | null {
  if (process.env.NODE_ENV === "production") return null;
  return process.env.DEV_LOGIN_EMAIL?.toLowerCase() || null;
}

/** The signed-in person, or null. Paused or removed people get null even with a live session. */
export const getCurrentUser = cache(async (): Promise<AppUser | null> => {
  let email = devEmail();
  let name: string | undefined;
  if (!email) {
    const { auth } = await import("@/auth");
    const session = await auth();
    email = session?.user?.email?.toLowerCase() ?? null;
    name = session?.user?.name ?? undefined;
  }
  if (!email) return null;

  const s = await store();
  const existing = await s.getUser(email);
  if (adminEmails().includes(email)) {
    // Admins from ADMIN_EMAILS get a record on first sign-in so they show on the People page.
    if (!existing || existing.role !== "admin" || !existing.active) {
      const user: AppUser = {
        email,
        name: existing?.name || name?.split(" ")[0] || email.split("@")[0],
        role: "admin",
        pages: existing?.pages,
        menus: existing?.menus ?? [],
        active: true,
        createdAt: existing?.createdAt ?? new Date().toISOString(),
      };
      await s.saveUser(user);
      return user;
    }
    return existing;
  }
  if (isDev() && existing?.role !== "admin") return null;
  return existing?.active ? existing : null;
});

// ------------------------------------------------------------------ modules

export function isEnabled(page: Page, settings: Pick<AppSettings, "modules" | "modulesRev">): boolean {
  if (page.key === "admin" || page.key === "settings") return true;
  const v = settings.modulesRev === MODULES_REV ? settings.modules?.[page.key] : undefined;
  return v === undefined ? !page.hiddenByDefault : v;
}

// ------------------------------------------------------------------ per person

// What older records (saved before per-page access) could open, so nobody gains or loses
// access when this ships. The next save on the People page replaces it with a page list.
const LEGACY_MENU: Record<string, PageKey | undefined> = {
  executive: "dashboard", completed: "projects",
  checkin: "checkin", members: "members", "group-fitness": "group-fitness", "personal-training": "personal-training",
  sales: "sales", billing: "billing", "juice-bar": "juice-bar", "time-off": "time-off", "time-off-manage": "time-off-manage",
  athletics: "athletics", sources: "sources",
};

/** The pages a person was granted (before modules are applied). */
export function grantedPages(user: AppUser): Set<PageKey> {
  if (user.role === "admin") return new Set(PAGES.map((p) => p.key));
  const valid = new Set<string>(GRANTABLE.map((p) => p.key));
  let keys: PageKey[];
  if (user.pages) {
    keys = user.pages.filter((k) => valid.has(k)) as PageKey[];
  } else if (user.role === "floor") {
    keys = ["time-off"];
  } else if (user.role === "executive") {
    keys = GRANTABLE.map((p) => p.key);
  } else {
    keys = ["dashboard", "projects", "time-off", ...user.menus.map((m) => LEGACY_MENU[m]).filter((k): k is PageKey => !!k)];
  }
  const set = new Set(keys);
  // Whoever manages time off can also see what staff see.
  if (set.has("time-off-manage")) set.add("time-off");
  return set;
}

export function canSee(user: AppUser, key: PageKey, settings: Pick<AppSettings, "modules" | "modulesRev">): boolean {
  const page = pageByKey(key);
  if (!page || !isEnabled(page, settings)) return false;
  if (page.adminOnly) return user.role === "admin";
  return grantedPages(user).has(key);
}

export interface Access {
  user: AppUser;
  settings: AppSettings;
  can: (key: PageKey) => boolean;
  pages: Page[];
}

/** The signed-in person with everything they can open. Cached per request. */
export const getAccess = cache(async (): Promise<Access | null> => {
  const user = await getCurrentUser();
  if (!user) return null;
  const settings = await getSettings();
  const can = (key: PageKey) => canSee(user, key, settings);
  return { user, settings, can, pages: PAGES.filter((p) => can(p.key)) };
});

/** Where someone lands after sign-in: the first page they can open. */
export function homeFor(access: Access): string {
  if (access.can("dashboard")) return "/";
  return access.pages[0]?.href ?? "/no-access";
}

// ------------------------------------------------------------------ guards

/** Signed in, nothing more. Use only where the check that follows is stricter (e.g. "is it mine"). */
export async function requireUser(): Promise<AppUser> {
  const user = await getCurrentUser();
  if (!user) redirect("/signin");
  return user;
}

/**
 * Use at the top of every page and server action. Signed out → sign-in. Page switched off,
 * or not granted to this person → 404, so a hidden page doesn't even confirm it exists.
 */
export async function requirePage(key: PageKey): Promise<AppUser> {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can(key)) notFound();
  return access.user;
}
