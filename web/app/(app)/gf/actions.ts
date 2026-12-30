"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requirePage } from "@/lib/access";
import { newId, store } from "@/lib/store";
import { patchGfSettings } from "@/lib/settings";
import { canScheduleArea, carryOver, classesBetween, lastCounted, loadGf, parseTime, withOpen, type GfClass } from "@/lib/gf";
import { importFromSheets, importLog } from "@/lib/gfImport";
import { addDays, fmtDay, isYmd, today } from "@/lib/timeOff";
import type { AppUser, GfArea, GfAttendance, GfClassChange, GfClassType, GfInstructor, GfPerson, GfSlot } from "@/lib/types";

const str = (f: FormData, k: string, max = 120) => String(f.get(k) ?? "").trim().slice(0, max);
const go = (path: string, q: Record<string, string | undefined>) => {
  const p = new URLSearchParams(Object.entries(q).filter((e): e is [string, string] => !!e[1]));
  redirect(`${path}${p.size ? `?${p}` : ""}`);
};
/** Where a form came from, so it lands back on the same week, tab and filter. Only our own pages. */
const backTo = (f: FormData, fallback: string) => {
  const v = str(f, "back", 300);
  return v.startsWith("/gf") ? v : fallback;
};
const withMsg = (url: string, key: string, value: string) => `${url}${url.includes("?") ? "&" : "?"}${key}=${encodeURIComponent(value)}`;
/** Blank means nobody has said how long the class is. */
const minutesFrom = (f: FormData) => {
  const n = Math.round(Number(str(f, "minutes")));
  return n > 0 ? Math.min(240, Math.max(15, n)) : undefined;
};
const refresh = () => {
  revalidatePath("/gf", "layout");
};

// ------------------------------------------------------------------ setup (admins)

export async function saveArea(form: FormData) {
  await requirePage("gf-setup");
  const name = str(form, "name", 40);
  if (!name) go("/gf/setup", { tab: "areas", error: "Give the area a name." });
  const s = await store();
  const { areas } = await loadGf();
  const id = str(form, "id") || newId();
  const old = areas.find((a) => a.id === id);
  const area: GfArea = { id, name, order: old?.order ?? areas.length, active: form.get("active") !== "off", signIn: form.get("signIn") === "on" };
  await s.gfSave("gfAreas", id, area);
  refresh();
  go("/gf/setup", { tab: "areas", done: `${name} saved.` });
}

export async function saveClassType(form: FormData) {
  await requirePage("gf-setup");
  const name = str(form, "name", 60);
  const areaId = str(form, "areaId");
  const { areas, types } = await loadGf();
  if (!name || !areas.some((a) => a.id === areaId)) go("/gf/setup", { tab: "classes", error: "A class needs a name and an area." });
  const id = str(form, "id") || newId();
  if (types.some((t) => t.id !== id && t.areaId === areaId && t.name.toLowerCase() === name.toLowerCase())) {
    go("/gf/setup", { tab: "classes", error: `${name} is already in that area.` });
  }
  const firstDate = str(form, "firstDate");
  const type: GfClassType = {
    id, name, areaId,
    reportGroup: str(form, "reportGroup", 40) || undefined,
    firstDate: isYmd(firstDate) ? firstDate : undefined,
    active: form.get("active") !== "off",
  };
  await (await store()).gfSave("gfClassTypes", id, type);
  refresh();
  go("/gf/setup", { tab: "classes", done: `${name} saved.` });
}

export async function saveInstructor(form: FormData) {
  await requirePage("gf-setup");
  const name = str(form, "name", 60);
  if (!name) go("/gf/setup", { tab: "instructors", error: "Give the instructor a name." });
  const email = str(form, "email").toLowerCase();
  if (email && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(email)) go("/gf/setup", { tab: "instructors", error: "That email doesn't look right." });
  const { areas, instructors } = await loadGf();
  const id = str(form, "id") || newId();
  if (email && instructors.some((i) => i.id !== id && i.email === email)) go("/gf/setup", { tab: "instructors", error: `${email} is already on another instructor.` });
  const old = instructors.find((i) => i.id === id);
  const areaIds = form.getAll("areaIds").map(String).filter((a) => areas.some((x) => x.id === a));

  // A new rate gets its own start date, so classes before it are paid at the old one.
  let rates = old?.rates ?? [];
  const perClass = Number(str(form, "perClass"));
  const perHead = Number(str(form, "perHead")) || undefined;
  const rateFrom = str(form, "rateFrom");
  const current = rates[0];
  if (perClass > 0 && (!current || current.perClass !== perClass || current.perHead !== perHead)) {
    const from = isYmd(rateFrom) ? rateFrom : today();
    rates = [{ from, perClass, perHead }, ...rates.filter((r) => r.from < from)];
  }

  const inst: GfInstructor = {
    id, name,
    payrollName: str(form, "payrollName", 80) || undefined,
    email: email || undefined,
    areaIds, rates,
    active: form.get("active") !== "off",
  };
  await (await store()).gfSave("gfInstructors", id, inst);
  refresh();
  go("/gf/setup", { tab: "instructors", done: `${name} saved.` });
}

export async function saveGfSettings(form: FormData) {
  await requirePage("gf-setup");
  const sheet = (v: string) => /^[A-Za-z0-9_-]{20,}$/.test(v) ? v : (/\/d\/([A-Za-z0-9_-]{20,})/.exec(v)?.[1] ?? null);
  const sheetId = sheet(str(form, "sheetId", 300));
  const summarySheetId = sheet(str(form, "summarySheetId", 300));
  const weeksAhead = Math.min(26, Math.max(1, Math.round(Number(str(form, "weeksAhead")) || 8)));
  if (!sheetId || !summarySheetId) go("/gf/setup", { tab: "import", error: "Paste the sheet's link or its ID." });
  await patchGfSettings({ sheetId: sheetId!, summarySheetId: summarySheetId!, weeksAhead });
  refresh();
  go("/gf/setup", { tab: "import", done: "Saved." });
}

export async function runImport() {
  const user = await requirePage("gf-setup");
  let result: string;
  try {
    result = await importFromSheets(user.name);
  } catch (err) {
    console.error("[gf] import failed", err);
    go("/gf/setup", { tab: "import", error: err instanceof Error ? err.message : "The import didn't work." });
    return;
  }
  refresh();
  go("/gf/setup", { tab: "import", done: `Imported: ${result}` });
}

export async function runLogImport() {
  const user = await requirePage("gf-setup");
  let result: string;
  try {
    result = await importLog(user.name);
  } catch (err) {
    console.error("[gf] log import failed", err);
    go("/gf/setup", { tab: "import", error: err instanceof Error ? err.message : "The copy didn't work." });
    return;
  }
  refresh();
  go("/gf/setup", { tab: "import", done: `Copied: ${result}` });
}

// ------------------------------------------------------------------ the weekly template

/** Adds a weekly class, or changes one from a date on. Earlier weeks keep what they had. */
export async function saveSlot(form: FormData) {
  const user = await requirePage("gf-schedule");
  const back = backTo(form, "/gf/schedule?view=template");
  const { slots, types, instructors, changes } = await loadGf();
  const id = str(form, "id");
  const old = id ? slots.find((s) => s.id === id) : undefined;
  if (id && !old) go("/gf/schedule", { view: "template", error: "That class is gone. Refresh and try again." });

  const classTypeId = str(form, "classTypeId");
  const type = types.find((t) => t.id === classTypeId);
  const weekday = Number(str(form, "weekday"));
  const time = parseTime(str(form, "time"));
  const minutes = minutesFrom(form);
  const instructorId = str(form, "instructorId") || undefined;
  const from = str(form, "from");
  if (!type || !(weekday >= 0 && weekday <= 6) || !time || !isYmd(from)) redirect(withMsg(back, "error", "Pick a class, a day, a time and a start date."));
  if (!canScheduleArea(user, type!.areaId) || (old && !canScheduleArea(user, old.areaId))) redirect(withMsg(back, "error", "That area isn't yours to schedule."));
  if (instructorId && !instructors.some((i) => i.id === instructorId)) redirect(withMsg(back, "error", "Pick an instructor from the list."));

  const s = await store();
  const next: GfSlot = { id: newId(), areaId: type!.areaId, weekday, time: time!, minutes, classTypeId: type!.id, instructorId, from, to: old?.to };
  const inPlace = !!old && from <= old.from; // not started yet
  if (inPlace) next.id = old!.id;
  if (old && old.weekday !== weekday) {
    const counted = await lastCounted(old, from);
    if (counted) redirect(withMsg(back, "error", `People were counted at this class on ${fmtDay(counted)}. Start the new day after that.`));
  }
  if (old && !inPlace) await s.gfSave("gfSlots", old.id, { ...old, to: addDays(from, -1) });
  await s.gfSave("gfSlots", next.id, next);
  // Subs, cancellations and counts already on those days stay with the class.
  if (old && old.weekday === weekday) await carryOver(old, next, from);
  else if (old) for (const c of changes) if (c.slotId === old.id && c.date >= from) await s.gfDelete("gfChanges", c.id);
  refresh();
  redirect(withMsg(back, "done", old ? "Template changed." : "Class added to the template."));
}

/** Takes a weekly class off the template from a date on. */
export async function endSlot(form: FormData) {
  const user = await requirePage("gf-schedule");
  const back = backTo(form, "/gf/schedule?view=template");
  const { slots } = await loadGf();
  const slot = slots.find((s) => s.id === str(form, "id"));
  const from = str(form, "from");
  if (!slot || !isYmd(from)) redirect(withMsg(back, "error", "Pick the first week it stops."));
  if (!canScheduleArea(user, slot!.areaId)) redirect(withMsg(back, "error", "That area isn't yours to schedule."));
  const s = await store();
  const counted = await lastCounted(slot!, from);
  if (counted) redirect(withMsg(back, "error", `People were counted at this class on ${fmtDay(counted)}. Stop it after that.`));
  if (from <= slot!.from) await s.gfDelete("gfSlots", slot!.id);
  else await s.gfSave("gfSlots", slot!.id, { ...slot!, to: addDays(from, -1) });
  refresh();
  redirect(withMsg(back, "done", "Taken off the template."));
}

// ------------------------------------------------------------------ one class on one day

/** A sub, a cancellation, a different class, a new time or a note for one class on one date. */
export async function changeClass(form: FormData) {
  const user = await requirePage("gf-schedule");
  const back = backTo(form, "/gf/schedule");
  const { slots, changes, instructors, types } = await loadGf();
  const date = str(form, "date");
  const slotId = str(form, "slotId");
  const changeId = str(form, "changeId");
  const slot = slotId ? slots.find((s) => s.id === slotId) : undefined;
  const existing = changes.find((c) => c.id === (changeId || `${date}_${slotId}`));
  if (!isYmd(date) || (!slot && !existing)) redirect(withMsg(back, "error", "That class is gone. Refresh and try again."));
  const areaId = existing?.areaId ?? slot!.areaId;
  if (!canScheduleArea(user, areaId)) redirect(withMsg(back, "error", "That area isn't yours to schedule."));

  const s = await store();
  const what = str(form, "do");
  if (what === "reset" && existing) {
    // Back to what the template says (or, for an extra class, gone).
    if (!existing.slotId) {
      const counted = (await s.gfRange<GfAttendance>("gfAttendance", date, date)).some((a) => a.id === existing.id && (a.count || a.people.length));
      if (counted) redirect(withMsg(back, "error", "People were counted at this class, so it stays. Clear its headcount first, or cancel it."));
    }
    await s.gfDelete("gfChanges", existing.id);
    refresh();
    redirect(withMsg(back, "done", existing.slotId ? "Back to the regular class." : "Extra class removed."));
  }

  const instructorId = str(form, "instructorId") || undefined;
  if (instructorId && !instructors.some((i) => i.id === instructorId)) redirect(withMsg(back, "error", "Pick an instructor from the list."));
  const picked = str(form, "classTypeId");
  if (picked && !types.some((t) => t.id === picked && t.areaId === areaId)) redirect(withMsg(back, "error", "Pick a class from the list."));
  const time = parseTime(str(form, "time")) ?? existing?.time ?? slot!.time;
  const change: GfClassChange = {
    id: existing?.id ?? `${date}_${slot!.id}`,
    date,
    slotId: existing ? existing.slotId : slot!.id,
    areaId,
    classTypeId: picked || (existing?.classTypeId ?? slot!.classTypeId),
    time,
    minutes: existing?.minutes ?? slot!.minutes,
    instructorId: form.has("instructorId") ? instructorId : existing?.instructorId ?? slot?.instructorId,
    regularId: existing?.regularId,
    cancelled: what === "cancel" ? true : what === "restore" ? false : existing?.cancelled ?? false,
    note: form.has("note") ? str(form, "note", 200) || undefined : existing?.note,
    updatedBy: user.name,
    updatedAt: new Date().toISOString(),
  };
  // Nothing different from the template any more: drop the record.
  const same = slot && !change.cancelled && !change.note && change.time === slot.time && change.instructorId === slot.instructorId
    && change.classTypeId === slot.classTypeId && (!change.regularId || change.regularId === slot.instructorId);
  if (same) await s.gfDelete("gfChanges", change.id);
  else await s.gfSave("gfChanges", change.id, change);
  refresh();
  redirect(withMsg(back, "done", what === "cancel" ? "Class cancelled." : what === "restore" ? "Class is back on." : "Class updated."));
}

/** A class that isn't on the template: a workshop, a pop-up, a makeup. */
export async function addExtraClass(form: FormData) {
  const user = await requirePage("gf-schedule");
  const back = backTo(form, "/gf/schedule");
  const { types, instructors } = await loadGf();
  const type = types.find((t) => t.id === str(form, "classTypeId"));
  const date = str(form, "date");
  const time = parseTime(str(form, "time"));
  const instructorId = str(form, "instructorId") || undefined;
  if (!type || !isYmd(date) || !time) redirect(withMsg(back, "error", "Pick a class, a date and a time."));
  if (!canScheduleArea(user, type!.areaId)) redirect(withMsg(back, "error", "That area isn't yours to schedule."));
  if (instructorId && !instructors.some((i) => i.id === instructorId)) redirect(withMsg(back, "error", "Pick an instructor from the list."));
  const change: GfClassChange = {
    id: newId(), date, areaId: type!.areaId, classTypeId: type!.id, time: time!,
    minutes: minutesFrom(form),
    instructorId, cancelled: false, note: str(form, "note", 200) || undefined,
    updatedBy: user.name, updatedAt: new Date().toISOString(),
  };
  await (await store()).gfSave("gfChanges", change.id, change);
  refresh();
  redirect(withMsg(back, "done", "Extra class added."));
}

// ------------------------------------------------------------------ who came

/** The class a sign-in or headcount is for, if this person may enter it. It has to have happened, or be today. */
async function classFor(user: AppUser, key: string, date: string): Promise<GfClass | undefined> {
  if (!isYmd(date) || date > today()) return undefined;
  const c = classesBetween(await loadGf(), date, date).find((x) => x.key === key);
  return c && canScheduleArea(user, c.areaId) ? c : undefined;
}

/** Changes one class's record. Leaves out empty fields, and drops the record when nothing is left on it. */
async function patchAttendance(user: AppUser, c: GfClass, change: (old: Pick<GfAttendance, "count" | "people" | "closed">) => Pick<GfAttendance, "count" | "people" | "closed">) {
  await (await store()).gfUpdate<GfAttendance>("gfAttendance", c.key, (old) => {
    const { count, people, closed } = change({ count: old?.count, people: old?.people ?? [], closed: old?.closed });
    if (count === undefined && !people.length) return null;
    return withOpen({
      id: c.key, date: c.date, areaId: c.areaId, classTypeId: c.classTypeId, time: c.time, people,
      ...(count === undefined ? {} : { count }), ...(closed ? { closed } : {}),
      updatedBy: user.name, updatedAt: new Date().toISOString(),
    });
  });
}

/** The headcounts on the page. Only the ones that were changed are saved, so two people can fill in the same day. */
export async function saveCounts(form: FormData) {
  const user = await requirePage("gf-attendance");
  const back = backTo(form, "/gf/attendance");
  const edits: { c: GfClass; count?: number }[] = [];
  for (const [name, value] of form.entries()) {
    if (!name.startsWith("n_")) continue;
    const key = name.slice(2);
    const typed = String(value).trim();
    if (typed === str(form, `o_${key}`)) continue;
    const count = typed === "" ? undefined : Number(typed);
    if (count !== undefined && !(Number.isInteger(count) && count >= 0 && count <= 500)) redirect(withMsg(back, "error", "A headcount is a whole number."));
    const c = await classFor(user, key, str(form, `d_${key}`));
    if (!c || c.cancelled) redirect(withMsg(back, "error", "One of those classes was changed or cancelled. Check the list and try again."));
    edits.push({ c: c!, count });
  }
  for (const { c, count } of edits) await patchAttendance(user, c, (old) => ({ ...old, count }));
  refresh();
  redirect(withMsg(back, "done", edits.length ? `${edits.length} ${edits.length === 1 ? "headcount" : "headcounts"} saved.` : "Nothing changed."));
}

const FLAGS = ["charge", "paid", "prospect", "check"] as const;

/** Signs one person in to a class. */
export async function addPerson(form: FormData) {
  const user = await requirePage("gf-attendance");
  const back = backTo(form, "/gf/attendance");
  const name = `${str(form, "first", 40)} ${str(form, "last", 40)}`.replace(/\s+/g, " ").trim();
  const c = await classFor(user, str(form, "key", 200), str(form, "date"));
  if (!c || c.cancelled) redirect(withMsg(back, "error", "That class isn't open for sign-in."));
  if (!name) redirect(withMsg(back, "error", "Type a name."));
  const flag = FLAGS.find((f) => f === str(form, "flag"));
  const note = str(form, "note", 120);
  const person: GfPerson = { id: newId(), name, ...(flag ? { flag } : {}), ...(note ? { note } : {}) };
  let twice = false;
  await patchAttendance(user, c!, (old) => {
    twice = old.people.some((p) => p.name.toLowerCase() === name.toLowerCase());
    if (twice) return old;
    // Once the sign-in is closed its count follows the names, unless someone typed a different one.
    return { ...old, people: [...old.people, person], count: old.count === old.people.length && old.closed ? old.count + 1 : old.count };
  });
  refresh();
  redirect(twice ? withMsg(back, "error", `${name} is already signed in.`) : back);
}

export async function removePerson(form: FormData) {
  const user = await requirePage("gf-attendance");
  const back = backTo(form, "/gf/attendance");
  const c = await classFor(user, str(form, "key", 200), str(form, "date"));
  if (!c) redirect(withMsg(back, "error", "That class is gone. Refresh and try again."));
  const id = str(form, "person");
  await patchAttendance(user, c!, (old) => {
    const people = old.people.filter((p) => p.id !== id);
    return { ...old, people, count: old.closed && old.count === old.people.length ? people.length : old.count };
  });
  refresh();
  redirect(back);
}

/** Ends the sign-in: the headcount becomes the number of names. */
export async function closeSignIn(form: FormData) {
  const user = await requirePage("gf-attendance");
  const back = backTo(form, "/gf/attendance");
  const c = await classFor(user, str(form, "key", 200), str(form, "date"));
  if (!c || c.cancelled) redirect(withMsg(back, "error", "That class is gone. Refresh and try again."));
  let count = 0;
  await patchAttendance(user, c!, (old) => { count = old.people.length; return { ...old, count, closed: true }; });
  refresh();
  redirect(withMsg(back, "done", `Headcount set to ${count}.`));
}

/** Charged or sorted out, or put back on the list. */
export async function settlePerson(form: FormData) {
  const user = await requirePage("gf-attendance");
  const back = backTo(form, "/gf/attendance?view=charge");
  const c = await classFor(user, str(form, "key", 200), str(form, "date"));
  if (!c) redirect(withMsg(back, "error", "That class is gone. Refresh and try again."));
  const undo = form.get("undo") === "1";
  const id = str(form, "person");
  await patchAttendance(user, c!, (old) => ({
    ...old,
    people: old.people.map((p) => {
      if (p.id !== id) return p;
      const { settled: _, ...rest } = p;
      return undo ? rest : { ...rest, settled: { by: user.name, at: new Date().toISOString() } };
    }),
  }));
  refresh();
  redirect(back);
}
