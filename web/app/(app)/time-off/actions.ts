"use server";

import { revalidatePath } from "next/cache";
import { roleOf } from "@/lib/pages";
import { redirect } from "next/navigation";
import { requirePage } from "@/lib/access";
import { newId, store } from "@/lib/store";
import { addDays, dayCount, isMine, isYmd, notifyManagers, notifyRequester, today } from "@/lib/timeOff";
import { getSettings, patchTimeOffSettings } from "@/lib/settings";
import { sendInvite } from "@/lib/signInEmail";
import { stopSheetSync } from "@/lib/timeOffSheetSync";
import type { AppUser, StaffMember, TimeOffRequest, TimeOffType } from "@/lib/types";

const clean = (v: FormDataEntryValue | null, max = 300) => String(v ?? "").trim().slice(0, max);

function refresh() {
  revalidatePath("/time-off");
  revalidatePath("/time-off/manage");
}

async function readDates(form: FormData, staffLimits: boolean): Promise<{ start: string; end: string; type: TimeOffType }> {
  const { timeOff } = await getSettings();
  const start = clean(form.get("start"), 10);
  const end = clean(form.get("end"), 10) || start;
  const type = clean(form.get("type"), 20) as TimeOffType;
  if (!isYmd(start) || !isYmd(end)) throw new Error("Pick a start and end date.");
  if (end < start) throw new Error("The end date is before the start date.");
  if (dayCount(start, end) > timeOff.maxDays) throw new Error(`Ask for ${timeOff.maxDays} days or fewer at a time.`);
  if (staffLimits && start < addDays(today(), -timeOff.backdateDays)) throw new Error(`Days more than ${timeOff.backdateDays} days ago can't be requested. Ask a manager to log them.`);
  if (!timeOff.types.includes(type)) throw new Error(`Pick one of: ${timeOff.types.join(", ")}.`);
  return { start, end, type };
}

/** The roster name for a signed-in person, so their requests line up with the imported history. */
async function rosterName(user: AppUser): Promise<string> {
  const staff = await (await store()).listStaff();
  return staff.find((m) => m.email === user.email)?.name ?? user.name;
}

// ------------------------------------------------------------------ staff

/** Validation problems go back to the page as a message instead of an error screen. */
async function datesOrBack(form: FormData, back: string, staffLimits: boolean) {
  try {
    return await readDates(form, staffLimits);
  } catch (err) {
    redirect(`${back}${back.includes("?") ? "&" : "?"}error=${encodeURIComponent((err as Error).message)}`);
  }
}

export async function requestTimeOff(form: FormData) {
  const user = await requirePage("time-off");
  const { start, end, type } = await datesOrBack(form, "/time-off", true);
  const now = new Date().toISOString();
  const req: TimeOffRequest = {
    id: newId(),
    staffName: await rosterName(user),
    staffEmail: user.email,
    type,
    start,
    end,
    days: dayCount(start, end),
    note: clean(form.get("note")) || undefined,
    status: "pending",
    submittedAt: now,
    submittedBy: user.email,
    source: "app",
  };
  await (await store()).saveTimeOff(req);
  await stopSheetSync(`${req.staffName} sent the first request in the app`);
  await notifyManagers(req);
  refresh();
  redirect(`/time-off?month=${start.slice(0, 7)}&sent=${req.id}`);
}

export async function cancelRequest(form: FormData) {
  const user = await requirePage("time-off");
  const s = await store();
  const req = await s.getTimeOff(clean(form.get("id"), 80));
  if (!req || !isMine(user, req)) throw new Error("That request isn't yours.");
  if (req.status !== "pending") throw new Error("Only requests still waiting can be cancelled. Ask a manager to change an approved one.");
  await s.saveTimeOff({ ...req, status: "cancelled", decidedAt: new Date().toISOString(), decidedBy: user.name });
  refresh();
}

// ------------------------------------------------------------------ managers

/**
 * One action per button. A button's name/value isn't always sent with a server-action form
 * (that dropped "approved" and broke Approve), so each button names its decision itself.
 */
export async function approveRequest(form: FormData) {
  await requirePage("time-off-manage");
  form.set("decision", "approved");
  return decideRequest(form);
}

export async function rejectRequest(form: FormData) {
  await requirePage("time-off-manage");
  form.set("decision", "rejected");
  return decideRequest(form);
}

export async function decideRequest(form: FormData) {
  const user = await requirePage("time-off-manage");
  const decision = clean(form.get("decision"), 20);
  const id = clean(form.get("id"), 80);
  const fail = (msg: string): never => redirect(`/time-off/manage?error=${encodeURIComponent(msg)}`);
  if (!["approved", "rejected", "pending", "cancelled"].includes(decision)) fail("Unknown decision. Reload the page and try again.");
  const s = await store();
  let req: TimeOffRequest | null = null;
  try {
    req = await s.getTimeOff(id);
  } catch (err) {
    console.error(`[time-off] decide: couldn't read request ${id}`, err);
  }
  // The page can be out of date (e.g. the request changed since it loaded). Say so instead of crashing.
  if (!req) return fail("That request changed or was removed since the page loaded. The page is refreshed, so please try again.");
  const next: TimeOffRequest = {
    ...req,
    status: decision as TimeOffRequest["status"],
    decidedAt: new Date().toISOString(),
    decidedBy: user.name || user.email,
    decisionNote: clean(form.get("decisionNote")) || undefined,
  };
  try {
    await s.saveTimeOff(next);
  } catch (err) {
    console.error(`[time-off] decide: couldn't save request ${id}`, err);
    fail("Couldn't save that decision. Please try again.");
  }
  refresh();
  // The decision is saved first, so a problem with email never undoes or blocks it.
  if (decision === "approved" || decision === "rejected") {
    try {
      if (await notifyRequester(next)) await s.saveTimeOff({ ...next, notifiedAt: new Date().toISOString() });
    } catch (err) {
      console.error(`[time-off] decide: saved ${id} but the email failed`, err);
      fail(`Saved as ${decision}, but the email to ${next.staffName.split(" ")[0]} didn't go out.`);
    }
  }
  // Back to the page with a plain confirmation of what was saved.
  const back = clean(form.get("back"), 20) === "upcoming" ? "tab=upcoming&" : "";
  redirect(`/time-off/manage?${back}decided=${encodeURIComponent(id)}`);
}

/** A manager logs time off for someone (approved straight away, like typing it in the sheet). */
export async function addForStaff(form: FormData) {
  const user = await requirePage("time-off-manage");
  const { start, end, type } = await datesOrBack(form, "/time-off/manage", false);
  const name = clean(form.get("staffName"), 80);
  if (!name) redirect(`/time-off/manage?error=${encodeURIComponent("Pick who it's for.")}`);
  const s = await store();
  const member = (await s.listStaff()).find((m) => m.name === name);
  const now = new Date().toISOString();
  await s.saveTimeOff({
    id: newId(),
    staffName: name,
    staffEmail: member?.email,
    type,
    start,
    end,
    days: dayCount(start, end),
    note: clean(form.get("note")) || undefined,
    status: "approved",
    submittedAt: now,
    submittedBy: user.email,
    decidedAt: now,
    decidedBy: user.name,
    source: "app",
  });
  await stopSheetSync(`${user.name} logged time off in the app`);
  refresh();
  redirect(`/time-off/manage?month=${start.slice(0, 7)}`);
}

export async function saveStaffMember(form: FormData) {
  await requirePage("time-off-manage");
  const name = clean(form.get("name"), 80);
  if (!name) throw new Error("Enter a name.");
  const email = clean(form.get("email"), 120).toLowerCase();
  if (email && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) throw new Error("That email doesn't look right.");
  const s = await store();
  const id = clean(form.get("id"), 80);
  const existing = id ? (await s.listStaff()).find((m) => m.id === id) : undefined;
  const member: StaffMember = {
    id: existing?.id ?? newId(),
    name,
    email: email || undefined,
    phone: clean(form.get("phone"), 30) || undefined,
    active: form.get("active") ? form.get("active") !== "off" : existing?.active ?? true,
  };
  await s.saveStaff(member);
  // Adding someone back undoes an earlier Remove.
  const removed = (await getSettings()).timeOff.removedStaff ?? [];
  if (removed.includes(name.toLowerCase())) await patchTimeOffSettings({ removedStaff: removed.filter((n) => n !== name.toLowerCase()) });
  refresh();
  redirect(`/time-off/manage?tab=staff`);
}

/** Moves a roster person between active and inactive. */
export async function setStaffActive(form: FormData) {
  await requirePage("time-off-manage");
  const s = await store();
  const member = (await s.listStaff()).find((m) => m.id === clean(form.get("id"), 80));
  if (!member) return;
  const active = form.get("active") === "on";
  await s.saveStaff({ ...member, active });
  // Inactive on the roster also pauses their Floor staff sign-in, effective on their next click.
  if (member.email) {
    const login = await s.getUser(member.email);
    if (login && roleOf(login) === "floor" && login.active !== active) await s.saveUser({ ...login, active });
  }
  refresh();
  redirect(`/time-off/manage?tab=staff`);
}

/**
 * Takes a person off the roster for good, and their Floor staff sign-in with it. Their past
 * requests stay so the totals still add up. The sheet copy won't bring them back.
 */
export async function removeStaffMember(form: FormData) {
  await requirePage("time-off-manage");
  const s = await store();
  const member = (await s.listStaff()).find((m) => m.id === clean(form.get("id"), 80));
  if (!member) return;
  await s.deleteStaff(member.id);
  if (member.email) {
    const login = await s.getUser(member.email);
    if (login && roleOf(login) === "floor") await s.deleteUser(login.email);
  }
  const settings = await getSettings();
  const removed = new Set(settings.timeOff.removedStaff ?? []);
  removed.add(member.name.trim().toLowerCase());
  await patchTimeOffSettings({ removedStaff: [...removed] });
  refresh();
  redirect(`/time-off/manage?tab=staff&removed=${encodeURIComponent(member.name)}`);
}

/** Admins only: let a roster person sign in as Staff (sees only the external Time Off calendar). */
export async function allowSignIn(form: FormData) {
  await requirePage("admin");
  const s = await store();
  const member = (await s.listStaff()).find((m) => m.id === clean(form.get("id"), 80));
  if (!member?.email) throw new Error("Add an email for this person first.");
  const existing = await s.getUser(member.email);
  if (existing) {
    if (!existing.active) await s.saveUser({ ...existing, active: true });
  } else {
    await s.saveUser({
      email: member.email,
      name: member.name.split(" ")[0],
      role: "floor",
      pages: ["time-off"],
      menus: [],
      active: true,
      createdAt: new Date().toISOString(),
    });
  }
  refresh();
  revalidatePath("/admin");
}

/**
 * Admins only: emails the welcome invite. With an id, just that person (sent again if asked);
 * without one, every active roster person with an email who hasn't been invited yet.
 * People without a login get one as Staff (external Time Off only).
 */
export async function inviteStaff(form: FormData) {
  const admin = await requirePage("admin");
  const s = await store();
  const id = clean(form.get("id"), 80);
  const roster = (await s.listStaff()).filter((m) => m.email && (id ? m.id === id : m.active));
  let sent = 0;
  let failed = 0;
  for (const m of roster) {
    const email = m.email!;
    const existing = await s.getUser(email);
    if (!id && existing?.invitedAt) continue;
    if (existing && !existing.active && !id) continue; // paused on purpose
    const user: AppUser = existing
      ? { ...existing, active: true }
      : { email, name: m.name.split(" ")[0], role: "floor", pages: ["time-off"], menus: [], active: true, createdAt: new Date().toISOString() };
    const pages = user.role === "admin" ? [] : user.pages ?? [];
    const ok = await sendInvite({
      email,
      firstName: m.name.split(" ")[0],
      invitedBy: admin.name,
      timeOffOnly: user.role !== "admin" && pages.length > 0 && pages.every((p) => p === "time-off"),
    });
    if (ok) {
      user.invitedAt = new Date().toISOString();
      user.invitedBy = admin.email;
      sent++;
    } else failed++;
    await s.saveUser(user);
  }
  refresh();
  revalidatePath("/admin");
  const msg = failed
    ? `${failed} invite${failed === 1 ? "" : "s"} didn't send. Check the sending email on Settings.`
    : "";
  redirect(`/time-off/manage?tab=staff&invited=${sent}${msg ? `&error=${encodeURIComponent(msg)}` : ""}`);
}

// ------------------------------------------------------------------ one-time import

interface ImportFile {
  requests?: { name: string; email?: string; type: string; start: string; end: string; status: string; submittedAt?: string; notifiedAt?: string }[];
  holidays?: { date: string; name: string }[];
  staff?: { name: string; email?: string; phone?: string }[];
}

/**
 * Admins only: loads the export of the old sheets (a JSON file kept out of the repo).
 * Safe to run again: it replaces earlier imported requests and never touches ones made in the app.
 */
export async function importFromSheets(form: FormData) {
  await requirePage("admin");
  const file = form.get("file");
  if (!(file instanceof File) || file.size === 0) throw new Error("Choose the export file.");
  if (file.size > 2_000_000) throw new Error("That file is too big to be the time-off export.");
  let data: ImportFile;
  try {
    data = JSON.parse(await file.text());
  } catch {
    throw new Error("That file isn't the time-off export (it isn't JSON).");
  }
  const s = await store();

  for (const old of (await s.listTimeOff()).filter((r) => r.source === "sheet")) await s.deleteTimeOff(old.id);

  const roster = await s.listStaff();
  let staff = 0;
  for (const m of data.staff ?? []) {
    if (!m.name?.trim()) continue;
    const name = m.name.trim();
    const existing = roster.find((r) => r.name.toLowerCase() === name.toLowerCase());
    await s.saveStaff({
      id: existing?.id ?? newId(),
      name,
      email: m.email?.trim().toLowerCase() || existing?.email,
      phone: m.phone?.trim() || existing?.phone,
      active: existing?.active ?? true,
    });
    staff++;
  }

  // Some old form rows have no email; fill it from the roster so people see their own history.
  const emailByName = new Map((await s.listStaff()).filter((m) => m.email).map((m) => [m.name.toLowerCase(), m.email!]));

  const statusOf = (v: string): TimeOffRequest["status"] =>
    /^approve/i.test(v) ? "approved" : /^reject|^den/i.test(v) ? "rejected" : "pending";
  let requests = 0;
  for (const r of data.requests ?? []) {
    if (!r.name || !isYmd(r.start) || !isYmd(r.end) || r.end < r.start) continue;
    const status = statusOf(r.status ?? "");
    await s.saveTimeOff({
      id: newId(),
      staffName: r.name.trim(),
      staffEmail: r.email?.trim().toLowerCase() || emailByName.get(r.name.trim().toLowerCase()),
      type: r.type?.trim() || "PTO",
      start: r.start,
      end: r.end,
      days: dayCount(r.start, r.end),
      status,
      submittedAt: r.submittedAt || new Date().toISOString(),
      submittedBy: "sheet",
      decidedBy: status === "pending" ? undefined : "Sheet",
      notifiedAt: r.notifiedAt || undefined,
      source: "sheet",
    });
    requests++;
  }

  const holidays = 0; // holidays are worked out automatically now

  refresh();
  redirect(`/time-off/manage?tab=import&imported=${requests}-${holidays}-${staff}&month=${today().slice(0, 7)}`);
}
