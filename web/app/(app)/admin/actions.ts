"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requirePage } from "@/lib/access";
import { store } from "@/lib/store";
import { sendMail } from "@/lib/notify";
import { GRANTABLE, ROLES, type Role } from "@/lib/pages";
import type { AppUser } from "@/lib/types";

const back = (q: string) => redirect(`/admin?${q}`);
const appUrl = () => (process.env.APP_URL || process.env.AUTH_URL || "").replace(/\/$/, "");

export async function saveUser(form: FormData) {
  const admin = await requirePage("admin");
  const email = String(form.get("email") ?? "").trim().toLowerCase();
  if (!/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email) || email.length > 120) back("error=" + encodeURIComponent("Enter a valid email."));
  const s = await store();
  const existing = await s.getUser(email);
  const wanted = String(form.get("role") ?? "");
  const role: Role = ROLES.some((r) => r.key === wanted) ? (wanted as Role) : "staff";
  if (email === admin.email && role !== "admin") back("error=" + encodeURIComponent("You can't remove your own admin role."));

  const allowed = new Set<string>(GRANTABLE.map((p) => p.key));
  const pages = [...new Set(form.getAll("pages").map(String).filter((k) => allowed.has(k)))];
  // Managing time off includes seeing the staff calendar.
  if (pages.includes("time-off-manage") && !pages.includes("time-off")) pages.push("time-off");
  // A form without page boxes (the Settings page's "Add an admin") keeps what's there.
  const hasPageBoxes = form.get("pagesField") === "1";

  const user: AppUser = {
    email,
    name: String(form.get("name") ?? "").trim().slice(0, 60) || existing?.name || email.split("@")[0],
    role,
    pages: role === "admin" ? undefined : hasPageBoxes ? pages : existing?.pages ?? pages,
    menus: [],
    active: email === admin.email ? true : form.get("active") !== "off",
    createdAt: existing?.createdAt ?? new Date().toISOString(),
    invitedAt: existing?.invitedAt,
    invitedBy: existing?.invitedBy,
  };

  let note = existing ? "saved" : "added";
  if (form.get("invite") === "on" && user.active) {
    const link = appUrl() ? `${appUrl()}/signin` : "";
    const sent = await sendMail({
      to: [email],
      subject: "You have access to the Signature Fitness app",
      text: `Hi ${user.name},\n\n${admin.name} gave you access to the Signature Fitness app.\n\n${link ? `Sign in: ${link}\n\n` : ""}Use this email address (${email}) to sign in, with Google or a one-time email link.`,
    });
    if (sent) {
      user.invitedAt = new Date().toISOString();
      user.invitedBy = admin.email;
      note += "-invited";
    } else note += "-nomail";
  }
  await s.saveUser(user);
  revalidatePath("/admin");
  revalidatePath("/settings");
  back(`done=${note}&who=${encodeURIComponent(user.name)}`);
}

export async function removeUser(form: FormData) {
  const admin = await requirePage("admin");
  const email = String(form.get("email") ?? "").toLowerCase();
  if (email === admin.email) back("error=" + encodeURIComponent("You can't remove yourself."));
  const s = await store();
  const target = await s.getUser(email);
  if (target?.role === "admin") {
    const admins = (await s.listUsers()).filter((u) => u.role === "admin" && u.active);
    if (admins.length <= 1) back("error=" + encodeURIComponent("Keep at least one admin."));
  }
  await s.deleteUser(email);
  revalidatePath("/admin");
  back("done=removed");
}
