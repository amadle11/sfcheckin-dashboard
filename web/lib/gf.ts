import "server-only";
import { cache } from "react";
import { GoogleAuth } from "google-auth-library";
import { newId, store } from "./store";
import { getSettings, patchGfSettings } from "./settings";
import { addDays, today } from "./timeOff";
import type { AppUser, GfArea, GfClassChange, GfClassType, GfInstructor, GfSlot } from "./types";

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

export const loadGf = cache(async (): Promise<GfData> => {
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
});

// ---------------------------------------------------------------- dates, times

const toDate = (ymd: string) => new Date(`${ymd}T12:00:00Z`);
export const weekdayOf = (ymd: string) => toDate(ymd).getUTCDay();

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
  minutes: number;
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
      out.push({
        key, date: d, time: c?.time ?? s.time, minutes: c?.minutes ?? s.minutes, areaId: s.areaId, classTypeId: c?.classTypeId ?? s.classTypeId,
        slotId: s.id, instructorId, regularId: instructorId !== s.instructorId ? s.instructorId : undefined,
        cancelled: !!c?.cancelled, extra: false, note: c?.note, change: c,
      });
    }
  }
  for (const c of changes.values()) {
    if (c.slotId) continue;
    out.push({
      key: c.id, date: c.date, time: c.time, minutes: c.minutes, areaId: c.areaId, classTypeId: c.classTypeId,
      instructorId: c.instructorId, cancelled: c.cancelled, extra: true, note: c.note, change: c,
    });
  }
  return out.sort((a, b) => a.date.localeCompare(b.date) || a.time.localeCompare(b.time));
}

// ---------------------------------------------------------------- import from the sheets

/** Studio / Crossfit / Yoga template tabs: DAY, TIME, CLASS, NAME, PAYROLL NAME. */
const TEMPLATE_TABS = [
  { tab: "Template - Studio", area: "Studio" },
  { tab: "Template - Crossfit", area: "CrossFit" },
  { tab: "Template - Yoga", area: "Yoga" },
];

async function readRanges(id: string, ranges: string[]): Promise<string[][][]> {
  const auth = new GoogleAuth({ scopes: ["https://www.googleapis.com/auth/spreadsheets.readonly"] });
  const client = await auth.getClient();
  const params = new URLSearchParams({ valueRenderOption: "FORMATTED_VALUE" });
  for (const r of ranges) params.append("ranges", r);
  try {
    const res = await client.request<{ valueRanges?: { values?: string[][] }[] }>({
      url: `https://sheets.googleapis.com/v4/spreadsheets/${encodeURIComponent(id)}/values:batchGet?${params}`,
    });
    return (res.data.valueRanges ?? []).map((v) => v.values ?? []);
  } catch (err) {
    const status = (err as { response?: { status?: number } }).response?.status;
    if (status === 403 || status === 404) {
      const email = (await auth.getCredentials().catch(() => null))?.client_email;
      throw new Error(`Can't open the sheet. Share it (Viewer) with ${email ?? "the app's service account"}.`);
    }
    throw err;
  }
}

const KEEP_UPPER = new Set(["HIIT", "HYROX", "BLT", "LLC", "EOTO", "ABS", "TRX", "II", "III"]);
const SPELLED: Record<string, string> = { CROSSFIT: "CrossFit" };
/** "YOGA FLOW (OPEN LEVEL)" → "Yoga Flow (Open Level)"; keeps HIIT, HYROX and the like. */
export function titleCase(v: string): string {
  return v.trim().replace(/\s+/g, " ").toLowerCase().replace(/[a-z0-9]+/g, (w) => {
    const up = w.toUpperCase();
    if (KEEP_UPPER.has(up)) return up;
    if (SPELLED[up]) return SPELLED[up];
    return w[0].toUpperCase() + w.slice(1);
  });
}

const dayIndex = (v: string) => WEEKDAYS.findIndex((d) => d.toLowerCase() === v.trim().toLowerCase());
const norm = (v: string) => v.trim().replace(/\s+/g, " ").toLowerCase();

/**
 * Copies the template tabs and the pay rates into the app. Areas, class types and instructors
 * are matched by name, so running it again adds what's new without making doubles. The weekly
 * template is replaced: the app's current template ends yesterday and the sheet's starts today.
 */
export async function importFromSheets(by: string): Promise<string> {
  const settings = (await getSettings()).groupFitness!;
  const [templates, [rates]] = await Promise.all([
    readRanges(settings.sheetId, TEMPLATE_TABS.map((t) => `'${t.tab}'!A:E`)),
    readRanges(settings.summarySheetId, ["'Rates'!A:C"]).catch(() => [[] as string[][]]),
  ]);
  const s = await store();
  const data = await loadGf();
  const now = new Date().toISOString();
  // The first copy fills the whole current week; later copies change things from today on.
  const start = data.slots.length ? today() : weekStart(today());

  const areaByName = new Map(data.areas.map((a) => [norm(a.name), a]));
  const typeByKey = new Map(data.types.map((t) => [`${t.areaId}|${norm(t.name)}`, t]));
  const instByName = new Map<string, GfInstructor>();
  for (const i of data.instructors) {
    instByName.set(norm(i.name), i);
    if (i.payrollName) instByName.set(norm(i.payrollName), i);
  }
  const rateFor = new Map(
    rates.filter((r) => r[0] && Number(r[1]) > 0).map((r) => [norm(r[0]), { perClass: Number(r[1]), perHead: Number(String(r[2] ?? "").replace(/[^0-9.]/g, "")) || undefined }]),
  );

  const touched = { areas: new Set<string>(), types: new Set<string>(), instructors: new Set<string>() };
  const newSlots: GfSlot[] = [];
  let skipped = 0;

  for (const [i, t] of TEMPLATE_TABS.entries()) {
    let area = areaByName.get(norm(t.area));
    if (!area) {
      area = { id: newId(), name: t.area, order: data.areas.length + i, active: true };
      areaByName.set(norm(area.name), area);
      await s.gfSave("gfAreas", area.id, area);
      touched.areas.add(area.id);
    }
    for (const row of templates[i] ?? []) {
      const [day = "", time = "", cls = "", shown = "", payroll = ""] = row.map((c) => String(c ?? ""));
      const weekday = dayIndex(day);
      const hhmm = parseTime(time);
      if (weekday < 0) continue; // header or blank row
      if (!hhmm || !cls.trim()) { skipped++; continue; }

      const typeName = titleCase(cls);
      let type = typeByKey.get(`${area.id}|${norm(typeName)}`);
      if (type && type.name !== typeName && type.name.toLowerCase() === typeName.toLowerCase() && !touched.types.has(type.id)) {
        // Same class, better spelling (e.g. Crossfit → CrossFit).
        type = { ...type, name: typeName };
        typeByKey.set(`${area.id}|${norm(typeName)}`, type);
        await s.gfSave("gfClassTypes", type.id, type);
        touched.types.add(type.id);
      }
      if (!type) {
        type = { id: newId(), name: typeName, areaId: area.id, active: true };
        typeByKey.set(`${area.id}|${norm(typeName)}`, type);
        await s.gfSave("gfClassTypes", type.id, type);
        touched.types.add(type.id);
      }

      let instructorId: string | undefined;
      const who = (shown.trim() || payroll.trim());
      if (who) {
        let inst = instByName.get(norm(payroll)) ?? instByName.get(norm(shown));
        if (!inst) {
          const rate = rateFor.get(norm(payroll)) ?? rateFor.get(norm(shown));
          inst = {
            id: newId(), name: titleCase(shown.trim() || payroll.trim()), payrollName: payroll.trim() || undefined,
            areaIds: [], rates: rate ? [{ from: "2025-01-01", ...rate }] : [], active: true,
          };
          instByName.set(norm(inst.name), inst);
          if (inst.payrollName) instByName.set(norm(inst.payrollName), inst);
        }
        if (!inst.areaIds.includes(area.id)) inst.areaIds = [...inst.areaIds, area.id];
        touched.instructors.add(inst.id);
        instructorId = inst.id;
      }
      newSlots.push({ id: newId(), areaId: area.id, weekday, time: hhmm, minutes: 60, classTypeId: type.id, instructorId, from: start });
    }
  }

  if (newSlots.length === 0) throw new Error("The template tabs came back empty, so nothing was changed.");

  const savedInst = new Set<string>();
  for (const inst of instByName.values()) {
    if (savedInst.has(inst.id) || !touched.instructors.has(inst.id)) continue;
    savedInst.add(inst.id);
    await s.gfSave("gfInstructors", inst.id, inst);
  }
  // The sheet's template starts today and the old one stops yesterday (or goes, if it never
  // ran). New first, so a copy cut short leaves doubles to re-run, never an empty week.
  for (const slot of newSlots) await s.gfSave("gfSlots", slot.id, slot);
  const yesterday = addDays(start, -1);
  for (const old of data.slots) {
    if (old.to && old.to < start) continue;
    if (old.from >= start) await s.gfDelete("gfSlots", old.id);
    else await s.gfSave("gfSlots", old.id, { ...old, to: yesterday });
  }

  const added = [...savedInst].filter((id) => !data.instructors.some((i) => i.id === id)).length;
  const result = `${newSlots.length} weekly classes, ${savedInst.size} instructors (${added} new), ${touched.types.size} new class types${skipped ? `, ${skipped} rows skipped` : ""}.`;
  await patchGfSettings({ importedAt: now, importResult: `${result} By ${by}.` });
  return result;
}
