import "server-only";
import { cache } from "react";
import { store } from "./store";
import { addDays, today } from "./timeOff";
import type { AppUser, GfArea, GfAttendance, GfClassChange, GfClassType, GfInstructor, GfPerson, GfSlot } from "./types";

// Group Fitness scheduling. Replaces the template tabs of "Group Fitness Numbers" and the
// emails instructors send when a class changes:
//  - the weekly template (one GfSlot per class per week, each with a start date)
//  - one-day changes on top of it (GfClassChange: a sub, a cancellation, an extra class)
// The classes on any day are worked out from those two, so nothing has to be generated ahead.

export const WEEKDAYS = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];
/** Monday first, like the sheets. */
export const WEEK_ORDER = [1, 2, 3, 4, 5, 6, 0];

export interface GfData {
  areas: GfArea[];
  types: GfClassType[];
  instructors: GfInstructor[];
  slots: GfSlot[];
  changes: GfClassChange[];
}

/** Reads everything again, for code that has just changed it. Pages use loadGf. */
export async function readGf(): Promise<GfData> {
  const s = await store();
  const [areas, types, instructors, slots, changes] = await Promise.all([
    s.gfList<GfArea>("gfAreas"),
    s.gfList<GfClassType>("gfClassTypes"),
    s.gfList<GfInstructor>("gfInstructors"),
    s.gfList<GfSlot>("gfSlots"),
    s.gfList<GfClassChange>("gfChanges"),
  ]);
  areas.sort((a, b) => a.order - b.order || a.name.localeCompare(b.name));
  types.sort((a, b) => a.name.localeCompare(b.name));
  instructors.sort((a, b) => a.name.localeCompare(b.name));
  return { areas, types, instructors, slots, changes };
}
export const loadGf = cache(readGf);

// ---------------------------------------------------------------- dates, times

const toDate = (ymd: string) => new Date(`${ymd}T12:00:00Z`);
export const weekdayOf = (ymd: string) => toDate(ymd).getUTCDay();

/** The gym's date for a saved moment. */
export const dayOf = (iso: string) => new Date(iso).toLocaleDateString("en-CA", { timeZone: "America/New_York" });

/** The Monday of the week holding `ymd`. */
export function weekStart(ymd: string): string {
  return addDays(ymd, -((weekdayOf(ymd) + 6) % 7));
}

export function parseWeek(v: string | undefined): string {
  return v && /^\d{4}-\d{2}-\d{2}$/.test(v) ? weekStart(v) : weekStart(today());
}

/** "06:15" → "6:15 AM". */
export function fmtTime(hhmm: string): string {
  const [h, m] = hhmm.split(":").map(Number);
  return `${((h + 11) % 12) + 1}:${String(m).padStart(2, "0")} ${h < 12 ? "AM" : "PM"}`;
}

/** "6:15 AM", "6:15am", "18:15" → "18:15". Null when it isn't a time. */
export function parseTime(v: string): string | null {
  const m = /^(\d{1,2}):(\d{2})\s*([ap])?\.?m?\.?$/i.exec(v.trim());
  if (!m) return null;
  let h = Number(m[1]);
  const min = Number(m[2]);
  if (m[3]) {
    if (h < 1 || h > 12) return null;
    h = (h % 12) + (m[3].toLowerCase() === "p" ? 12 : 0);
  }
  if (h > 23 || min > 59) return null;
  return `${String(h).padStart(2, "0")}:${String(min).padStart(2, "0")}`;
}

// ---------------------------------------------------------------- who sees what

/** Areas this person schedules and sees. Admins, and anyone with none picked, get every area. */
export function areasFor(user: AppUser, areas: GfArea[]): GfArea[] {
  if (user.role === "admin" || !user.gfAreas?.length) return areas;
  const mine = new Set(user.gfAreas);
  return areas.filter((a) => mine.has(a.id));
}

export function canScheduleArea(user: AppUser, areaId: string): boolean {
  return user.role === "admin" || !user.gfAreas?.length || user.gfAreas.includes(areaId);
}

/** The instructor record this sign-in belongs to, matched by email. */
export function instructorFor(user: AppUser, instructors: GfInstructor[]): GfInstructor | undefined {
  return instructors.find((i) => i.email && i.email === user.email);
}

// ---------------------------------------------------------------- classes on a day

export interface GfClass {
  key: string; // `${date}_${slotId}` or the change id for an extra class
  date: string;
  time: string;
  minutes?: number;
  areaId: string;
  classTypeId: string;
  slotId?: string;
  /** Who teaches it on this day. */
  instructorId?: string;
  /** Who the template has, when someone else is covering. */
  regularId?: string;
  cancelled: boolean;
  extra: boolean;
  note?: string;
  change?: GfClassChange;
}

export const slotRuns = (s: GfSlot, date: string) => s.weekday === weekdayOf(date) && s.from <= date && (!s.to || date <= s.to);

/** Every class from `start` to `end` (inclusive), sorted by date then time. */
export function classesBetween(data: Pick<GfData, "slots" | "changes">, start: string, end: string): GfClass[] {
  const changes = new Map(data.changes.filter((c) => c.date >= start && c.date <= end).map((c) => [c.id, c]));
  const out: GfClass[] = [];
  for (let d = start; d <= end; d = addDays(d, 1)) {
    for (const s of data.slots) {
      if (!slotRuns(s, d)) continue;
      const key = `${d}_${s.id}`;
      const c = changes.get(key);
      const instructorId = c ? c.instructorId : s.instructorId;
      const regularId = c?.regularId ?? s.instructorId;
      out.push({
        key, date: d, time: c?.time ?? s.time, minutes: c?.minutes ?? s.minutes, areaId: s.areaId, classTypeId: c?.classTypeId ?? s.classTypeId,
        slotId: s.id, instructorId, regularId: instructorId !== regularId ? regularId : undefined,
        cancelled: !!c?.cancelled, extra: false, note: c?.note, change: c,
      });
    }
  }
  for (const c of changes.values()) {
    if (c.slotId) continue;
    out.push({
      key: c.id, date: c.date, time: c.time, minutes: c.minutes, areaId: c.areaId, classTypeId: c.classTypeId,
      instructorId: c.instructorId, regularId: c.regularId !== c.instructorId ? c.regularId : undefined, cancelled: c.cancelled, extra: true, note: c.note, change: c,
    });
  }
  return out.sort((a, b) => a.date.localeCompare(b.date) || a.time.localeCompare(b.time));
}

// ---------------------------------------------------------------- a template change and what hangs on it

/**
 * A class changed on the template gets a new slot from that day on. The subs, cancellations and
 * counts already on those days are filed under the old slot, so they move with it.
 */
export async function carryOver(old: GfSlot, next: GfSlot, from: string) {
  const s = await store();
  const until = next.to ?? "9999-12-31";
  const prefix = (id: string) => id.endsWith(`_${old.id}`);
  const [changes, counts] = await Promise.all([
    s.gfRange<GfClassChange>("gfChanges", from, until),
    s.gfRange<GfAttendance>("gfAttendance", from, until),
  ]);
  for (const c of changes.filter((x) => prefix(x.id))) {
    // Only what was really different that day stays different.
    const moved: GfClassChange = {
      ...c, id: `${c.date}_${next.id}`, slotId: next.id, areaId: next.areaId,
      instructorId: c.instructorId === old.instructorId ? next.instructorId : c.instructorId,
      time: c.time === old.time ? next.time : c.time,
      minutes: c.minutes === old.minutes ? next.minutes : c.minutes,
      classTypeId: c.classTypeId === old.classTypeId ? next.classTypeId : c.classTypeId,
    };
    await s.gfSave("gfChanges", moved.id, moved);
    if (moved.id !== c.id) await s.gfDelete("gfChanges", c.id);
  }
  for (const a of counts.filter((x) => prefix(x.id))) {
    const moved: GfAttendance = {
      ...a, id: `${a.date}_${next.id}`, areaId: next.areaId,
      classTypeId: a.classTypeId === old.classTypeId ? next.classTypeId : a.classTypeId,
      time: a.time === old.time ? next.time : a.time,
    };
    await s.gfSave("gfAttendance", moved.id, moved);
    if (moved.id !== a.id) await s.gfDelete("gfAttendance", a.id);
  }
}

// ---------------------------------------------------------------- attendance

/** Still has to be charged, or looked into. */
export const isOpen = (p: GfPerson) => (p.flag === "charge" || p.flag === "check") && !p.settled;
/** Marks a record that still has someone to charge or check, so those can be found whatever their date. */
export const withOpen = (a: GfAttendance): GfAttendance => ({ ...a, open: a.people.some(isOpen) });

/** The last day with a count for this slot, on or after `from`. Those days can't be taken off the schedule. */
export async function lastCounted(slot: GfSlot, from: string): Promise<string | undefined> {
  const counts = await (await store()).gfRange<GfAttendance>("gfAttendance", from, "9999-12-31");
  return counts.filter((a) => a.id.endsWith(`_${slot.id}`)).map((a) => a.date).sort().pop();
}
