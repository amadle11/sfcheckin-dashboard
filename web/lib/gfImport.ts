import "server-only";
import { GoogleAuth } from "google-auth-library";
import { WEEKDAYS, carryOver, classesBetween, lastCounted, parseTime, readGf, weekStart, withOpen, type GfClass } from "./gf";
import { getSettings, patchGfSettings } from "./settings";
import { newId, store } from "./store";
import { addDays, fmtDay, today } from "./timeOff";
import type { GfArea, GfAttendance, GfClassChange, GfClassType, GfInstructor, GfPerson, GfSlot } from "./types";

// Copies what the Group Fitness sheets hold into the app, until the app replaces them:
//  - importFromSheets: the weekly templates, the people who teach, the pay rates
//  - importLog: what happened each day (subs, cancellations, extra classes, headcounts, sign-ins)

/**
 * Template tabs: DAY, TIME, CLASS, NAME, PAYROLL NAME. Rows without a day are people who can
 * sub. The INPUT tab of the same room is its daily log.
 */
const TABS = [
  { tab: "Template - Studio", log: "STUDIO INPUT", area: "Studio" },
  { tab: "Template - Crossfit", log: "CROSSFIT INPUT", area: "CrossFit" },
  { tab: "Template - Yoga", log: "YOGA INPUT", area: "Yoga" },
];
/** The sheet keeps boxing on the Studio tabs and splits it out by class name (STUDIO INPUT, column N). */
const BOXING = "Boxing";
const roomOf = (tabArea: string, cls: string) => (tabArea === "Studio" && /boxing/i.test(cls) ? BOXING : tabArea);

async function readRanges(id: string, ranges: string[], raw = false): Promise<unknown[][][]> {
  const auth = new GoogleAuth({ scopes: ["https://www.googleapis.com/auth/spreadsheets.readonly"] });
  const client = await auth.getClient();
  const params = new URLSearchParams(raw
    ? { valueRenderOption: "UNFORMATTED_VALUE", dateTimeRenderOption: "SERIAL_NUMBER" }
    : { valueRenderOption: "FORMATTED_VALUE" });
  for (const r of ranges) params.append("ranges", r);
  try {
    const res = await client.request<{ valueRanges?: { values?: unknown[][] }[] }>({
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

const text = (v: unknown) => String(v ?? "").trim();
const dayIndex = (v: string) => WEEKDAYS.findIndex((d) => d.toLowerCase() === v.trim().toLowerCase());
const norm = (v: string) => v.trim().replace(/\s+/g, " ").toLowerCase();
/** "SPIN - 45" is a 45 minute class. The sheets give no length for the others. */
const minutesOf = (cls: string) => { const m = /-\s*(\d{2,3})$/.exec(cls.trim()); return m ? Number(m[1]) : undefined; };

/** Sheet dates and times come as numbers: days since Dec 30, 1899, and the part of a day. Times are sometimes text. */
const sheetDate = (v: unknown) => (typeof v === "number" ? new Date(Date.UTC(1899, 11, 30) + Math.floor(v) * 86_400_000).toISOString().slice(0, 10) : null);
function sheetTime(v: unknown): string | null {
  if (typeof v !== "number") return parseTime(text(v));
  const min = Math.round((v % 1) * 1440);
  return `${String(Math.floor(min / 60)).padStart(2, "0")}:${String(min % 60).padStart(2, "0")}`;
}

/** Looks up classes and instructors by name, and adds the ones the app doesn't have yet. */
async function directory() {
  const s = await store();
  const data = await readGf();
  const areaByName = new Map(data.areas.map((a) => [norm(a.name), a]));
  const typeByKey = new Map(data.types.map((t) => [`${t.areaId}|${norm(t.name)}`, t]));
  const instByName = new Map<string, GfInstructor>();
  for (const i of data.instructors) {
    instByName.set(norm(i.name), i);
    if (i.payrollName) instByName.set(norm(i.payrollName), i);
  }
  const newTypes = new Map<string, GfClassType>();
  const newAreas = new Map<string, GfArea>();
  const instructors = new Map<string, GfInstructor>(); // new or changed

  return {
    data, newTypes, newAreas, instructors,
    area(name: string): GfArea {
      let area = areaByName.get(norm(name));
      if (!area) {
        area = { id: newId(), name, order: areaByName.size, active: true, ...(name === "CrossFit" ? { signIn: true } : {}) };
        areaByName.set(norm(name), area);
        newAreas.set(area.id, area);
      }
      return area;
    },
    type(areaId: string, cls: string): GfClassType {
      const name = titleCase(cls);
      const key = `${areaId}|${norm(name)}`;
      let type = typeByKey.get(key);
      if (!type) {
        type = { id: newId(), name, areaId, active: true };
        typeByKey.set(key, type);
        newTypes.set(type.id, type);
      }
      return type;
    },
    instructor(shown: string, payroll: string, areaId: string, rate?: { perClass: number; perHead?: number }, active = true): GfInstructor | undefined {
      if (!shown.trim() && !payroll.trim()) return undefined;
      let inst = (payroll.trim() ? instByName.get(norm(payroll)) : undefined) ?? instByName.get(norm(shown));
      if (!inst) {
        inst = { id: newId(), name: titleCase(shown.trim() || payroll.trim()), payrollName: payroll.trim() || undefined, areaIds: [], rates: [], active };
        instructors.set(inst.id, inst);
      }
      const next: GfInstructor = {
        ...inst,
        areaIds: inst.areaIds.includes(areaId) ? inst.areaIds : [...inst.areaIds, areaId],
        // A rate set in the app wins; the sheet only fills in a missing one.
        rates: inst.rates.length || !rate ? inst.rates : [{ from: "2025-01-01", ...rate }],
      };
      if (next.areaIds !== inst.areaIds || next.rates !== inst.rates) instructors.set(next.id, next);
      for (const n of [next.name, next.payrollName, shown, payroll]) if (n?.trim()) instByName.set(norm(n), next);
      return next;
    },
    async save() {
      await s.gfSaveMany("gfAreas", [...newAreas.values()]);
      await s.gfSaveMany("gfClassTypes", [...newTypes.values()]);
      await s.gfSaveMany("gfInstructors", [...instructors.values()]);
    },
  };
}

/** Boxing used to sit under Studio in the app. Moves those classes to their own room, past days included. */
async function splitBoxing() {
  const s = await store();
  const data = await readGf();
  const studio = data.areas.find((a) => norm(a.name) === "studio");
  if (!studio || data.areas.some((a) => norm(a.name) === norm(BOXING))) return false;
  const types = data.types.filter((t) => t.areaId === studio.id && /boxing/i.test(t.name));
  if (!types.length) return false;
  const boxing: GfArea = { id: newId(), name: BOXING, order: data.areas.length, active: true };
  const moved = new Set(types.map((t) => t.id));
  const move = <T extends { classTypeId: string }>(list: T[]) => list.filter((x) => moved.has(x.classTypeId)).map((x) => ({ ...x, areaId: boxing.id }));
  const counts = await s.gfRange<GfAttendance>("gfAttendance", "2000-01-01", "9999-12-31");
  await s.gfSave("gfAreas", boxing.id, boxing);
  await s.gfSaveMany("gfSlots", move(data.slots));
  await s.gfSaveMany("gfChanges", move(data.changes));
  await s.gfSaveMany("gfAttendance", move(counts));
  await s.gfSaveMany("gfClassTypes", types.map((t) => ({ ...t, areaId: boxing.id })));
  const teaches = new Set(move(data.slots).map((x) => x.instructorId));
  await s.gfSaveMany("gfInstructors", data.instructors.filter((i) => teaches.has(i.id)).map((i) => ({ ...i, areaIds: [...i.areaIds, boxing.id] })));
  // Whoever schedules Studio was scheduling boxing too.
  for (const u of await s.listUsers()) if (u.gfAreas?.includes(studio.id)) await s.saveUser({ ...u, gfAreas: [...u.gfAreas, boxing.id] });
  return true;
}

/**
 * Copies the template tabs and the pay rates into the app. Rooms, classes and instructors are
 * matched by name, so running it again adds what's new without making doubles. Weekly classes
 * that didn't change are left alone, and the ones that did change from today on.
 */
export async function importFromSheets(by: string): Promise<string> {
  const settings = (await getSettings()).groupFitness!;
  const [templates, [rates]] = await Promise.all([
    readRanges(settings.sheetId, TABS.map((t) => `'${t.tab}'!A:E`)),
    readRanges(settings.summarySheetId, ["'Rates'!A:C"]),
  ]);
  const rows = TABS.flatMap((t, i) => (templates[i] ?? []).map((r) => ({ tab: t, day: text(r[0]), time: text(r[1]), cls: text(r[2]), shown: text(r[3]), payroll: text(r[4]) })));
  if (!rows.some((r) => dayIndex(r.day) >= 0)) throw new Error("The template tabs came back empty, so nothing was changed.");

  const split = await splitBoxing();
  const s = await store();
  const dir = await directory();
  const slots = split ? await s.gfList<GfSlot>("gfSlots") : dir.data.slots;
  const areas = split ? await s.gfList<GfArea>("gfAreas") : dir.data.areas;
  // CrossFit is the room with a sign-in sheet in daily use.
  const crossfit = areas.find((a) => norm(a.name) === "crossfit" && a.signIn === undefined);
  if (crossfit) await s.gfSave("gfAreas", crossfit.id, { ...crossfit, signIn: true });
  // The first copy fills the whole current week; later copies change things from today on.
  const start = slots.length ? today() : weekStart(today());
  const rateFor = new Map(rates.filter((r) => text(r[0]) && Number(r[1]) > 0).map((r) => [norm(text(r[0])), {
    perClass: Number(r[1]), perHead: Number(text(r[2]).replace(/[^0-9.]/g, "")) || undefined,
  }]));

  const wanted: Omit<GfSlot, "id" | "from">[] = [];
  let skipped = 0;
  for (const r of rows) {
    const rate = rateFor.get(norm(r.payroll)) ?? rateFor.get(norm(r.shown));
    const weekday = dayIndex(r.day);
    if (weekday < 0) {
      // Under the week, each tab lists the people who can be picked as a sub.
      if (!r.day && !r.cls && r.shown && r.payroll) dir.instructor(r.shown, r.payroll, dir.area(r.tab.area).id, rate);
      continue;
    }
    const time = parseTime(r.time);
    if (!time || !r.cls) { skipped++; continue; }
    const area = dir.area(roomOf(r.tab.area, r.cls));
    const type = dir.type(area.id, r.cls);
    wanted.push({ areaId: area.id, weekday, time, minutes: minutesOf(r.cls), classTypeId: type.id, instructorId: dir.instructor(r.shown, r.payroll, area.id, rate)?.id });
  }
  await dir.save();

  // Pair the sheet's week with the app's: the same class first, then the same spot with a new instructor.
  const live = slots.filter((x) => !x.to || x.to >= start);
  const take = (match: (x: GfSlot) => boolean) => { const i = live.findIndex(match); return i < 0 ? undefined : live.splice(i, 1)[0]; };
  const spot = (a: GfSlot, b: (typeof wanted)[number]) => a.weekday === b.weekday && a.time === b.time && a.classTypeId === b.classTypeId;
  const keptFix: GfSlot[] = [];
  const rest = wanted.filter((w) => {
    const same = take((x) => spot(x, w) && x.instructorId === w.instructorId && x.from <= start && !x.to);
    if (!same) return true;
    // Every class was copied as 60 minutes at first, a length the sheet never gave.
    if (same.minutes === 60 && w.minutes !== 60) keptFix.push({ ...same, minutes: w.minutes });
    return false;
  });
  const swaps: { old: GfSlot; next: GfSlot }[] = [];
  const fresh: GfSlot[] = [];
  for (const w of rest) {
    const next: GfSlot = { ...w, id: newId(), from: start };
    const old = take((x) => spot(x, w));
    if (old) swaps.push({ old, next });
    fresh.push(next);
  }
  // New first, so a copy cut short leaves doubles to re-run, never an empty week.
  await s.gfSaveMany("gfSlots", [...fresh, ...keptFix]);
  for (const { old, next } of swaps) await carryOver(old, next, start);
  // Same class and day at another time, e.g. a time change planned here: its subs go to the sheet's time.
  for (const old of live) {
    const next = fresh.find((w) => w.weekday === old.weekday && w.classTypeId === old.classTypeId);
    if (next) await carryOver(old, next, start);
  }
  for (const old of [...swaps.map((x) => x.old), ...live]) {
    // A class already counted today happened, so it goes from tomorrow.
    const counted = swaps.some((x) => x.old === old) ? undefined : await lastCounted(old, start);
    const last = counted ?? addDays(start, -1);
    if (old.from > last) await s.gfDelete("gfSlots", old.id);
    else await s.gfSave("gfSlots", old.id, { ...old, to: last });
  }

  const added = [...dir.instructors.keys()].filter((id) => !dir.data.instructors.some((i) => i.id === id)).length;
  const result = `${wanted.length} weekly classes (${fresh.length} new or changed, ${live.length} taken off), ${added} new instructors, ${dir.newTypes.size} new classes${split ? ", Boxing split from Studio" : ""}${skipped ? `, ${skipped} rows skipped` : ""}.`;
  await patchGfSettings({ importedAt: new Date().toISOString(), importResult: `${result} By ${by}.` });
  return result;
}

// ---------------------------------------------------------------- the daily log

/** What staff type in the sign-in sheet's barcode column for people who aren't regular members. */
export function readFlag(v: unknown): Pick<GfPerson, "flag" | "note"> {
  const note = text(v);
  if (!note) return {};
  if (/^\d+$/.test(note)) return { note: `Member ${note}` };
  const flag = /^paid/i.test(note) ? "paid" : /pro?s?pect/i.test(note) ? "prospect" : /ch?ah?r?ge|owe|needs to pay/i.test(note) ? "charge" : "check";
  return /^(paid|prospects?|charge)$/i.test(note) ? { flag } : { flag, note: note.slice(0, 120) };
}

/**
 * Copies each day's subs, cancellations, extra classes and headcounts from the INPUT tabs, and the
 * CrossFit sign-ins, from the first week on the app's schedule. Anything entered or changed in the
 * app is kept.
 */
export async function importLog(by: string): Promise<string> {
  const settings = (await getSettings()).groupFitness!;
  const [logs, [signIns, owing]] = await Promise.all([
    readRanges(settings.sheetId, TABS.map((t) => `'${t.log}'!A3:I`), true),
    readRanges(settings.summarySheetId, ["'Crossfit Sign-In Master'!A2:L", "'TO BE CHARGED'!A:I"], true),
  ]);
  const s = await store();
  const dir = await directory();
  const { data } = dir;
  if (!data.slots.length) throw new Error("Copy the weekly template first.");
  if (!data.areas.some((a) => norm(a.name) === norm(BOXING))) throw new Error("Copy the weekly template again first, so Boxing gets its own room.");
  const start = data.slots.map((x) => x.from).sort()[0];
  const end = today();
  const now = new Date().toISOString();
  const stamp = { updatedBy: "the sheet", updatedAt: now, source: "sheet" as const };

  // The plain template for those days; the log says what was different.
  const planned = classesBetween({ slots: data.slots, changes: [] }, start, end);
  const byDay = new Map<string, GfClass[]>();
  for (const c of planned) byDay.set(`${c.date}|${c.time}`, [...(byDay.get(`${c.date}|${c.time}`) ?? []), c]);
  const tabRooms = (tabArea: string) => new Set([dir.area(tabArea).id, ...(tabArea === "Studio" ? [dir.area(BOXING).id] : [])]);

  interface Row { tabArea: string; date: string; time: string; cls: string; regular: string; cancelled: boolean; sub: string; count?: number }
  const rows: Row[] = [];
  let unreadable = 0;
  TABS.forEach((t, i) => {
    for (const r of logs[i] ?? []) {
      const date = sheetDate(r[1]);
      if (!date || date < start || date > end) continue;
      const time = sheetTime(r[2]);
      const cls = text(r[3]);
      if (!time || !cls) { unreadable++; continue; }
      const n = r[8];
      rows.push({ tabArea: t.area, date, time, cls, regular: text(r[4]), cancelled: r[6] === true, sub: text(r[7]), count: typeof n === "number" ? n : undefined });
    }
  });
  if (!rows.length) throw new Error("The class log came back empty, so nothing was changed.");

  // Pair log rows with scheduled classes: same class first, then a different class in the same spot.
  const paired = new Map<Row, GfClass>();
  const claim = (row: Row, same: boolean) => {
    const rooms = tabRooms(row.tabArea);
    const list = byDay.get(`${row.date}|${row.time}`) ?? [];
    const name = norm(titleCase(row.cls));
    const i = list.findIndex((c) => rooms.has(c.areaId) && (!same || norm(data.types.find((t) => t.id === c.classTypeId)?.name ?? "") === name));
    if (i >= 0) paired.set(row, list.splice(i, 1)[0]);
  };
  for (const r of rows) claim(r, true);
  for (const r of rows) if (!paired.has(r)) claim(r, false);

  const changes: GfClassChange[] = [];
  const counts = new Map<string, GfAttendance>();
  const crossfitAt = new Map<string, string[]>(); // date|time → class keys
  let extras = 0;
  for (const r of rows) {
    const c = paired.get(r);
    const area = dir.area(roomOf(r.tabArea, r.cls));
    const type = dir.type(area.id, r.cls);
    const regular = dir.instructor(r.regular, "", area.id, undefined, false);
    const sub = dir.instructor(r.sub, "", area.id, undefined, false);
    const teaching = sub ?? regular;
    const id = c?.key ?? `x_${r.date}_${r.time.replace(":", "")}_${type.id}`;
    if (!c) extras++;
    if (!c || r.cancelled || type.id !== c.classTypeId || teaching?.id !== c.instructorId || regular?.id !== c.instructorId) {
      changes.push({
        id, date: r.date, slotId: c?.slotId, areaId: area.id, classTypeId: type.id, time: r.time, minutes: c ? c.minutes : minutesOf(r.cls),
        instructorId: teaching?.id, regularId: regular?.id, cancelled: r.cancelled, ...stamp,
      });
    }
    if (r.tabArea === "CrossFit") crossfitAt.set(`${r.date}|${r.time}`, [...(crossfitAt.get(`${r.date}|${r.time}`) ?? []), id]);
    // The sheet's reports leave cancelled classes out, whatever was typed next to them.
    if (r.count !== undefined && !r.cancelled) {
      counts.set(id, { id, date: r.date, areaId: area.id, classTypeId: type.id, time: r.time, count: r.count, people: [], ...stamp });
    }
  }

  // Sign-ins. A class closed twice lists its people twice, so each name counts once per class.
  const who = (date: unknown, time: unknown, first: unknown, last: unknown) => `${sheetDate(date)}|${sheetTime(time)}|${norm(`${text(first)} ${text(last)}`)}`;
  const owes = new Set((owing ?? []).map((r) => who(r[1], r[3], r[7], r[8])));
  const seen = new Set<string>();
  let names = 0, lost = 0, open = 0;
  for (const r of signIns ?? []) {
    const date = sheetDate(r[1]);
    const time = sheetTime(r[3]);
    const name = `${text(r[7])} ${text(r[8])}`.replace(/\s+/g, " ").trim().slice(0, 80);
    if (!date || !time || date < start || date > end || !name) continue;
    const key = who(r[1], r[3], r[7], r[8]);
    if (seen.has(key)) continue;
    seen.add(key);
    const id = crossfitAt.get(`${date}|${time}`)?.[0];
    if (!id) { lost++; continue; }
    const row = rows.find((x) => x.date === date && x.time === time && x.tabArea === "CrossFit")!;
    const type = dir.type(dir.area("CrossFit").id, row.cls);
    const rec = counts.get(id) ?? { id, date, areaId: type.areaId, classTypeId: type.id, time, people: [], ...stamp };
    const flag = readFlag(r[6]);
    const todo = flag.flag === "charge" || flag.flag === "check";
    if (todo && owes.has(key)) open++;
    // Off the sheet's TO BE CHARGED list means someone dealt with it.
    rec.people.push({ id: `s${rec.people.length}`, name, ...flag, ...(todo && !owes.has(key) ? { settled: { by: "the sheet", at: now } } : {}) });
    rec.closed = true;
    counts.set(id, rec);
    names++;
  }

  // Keep whatever people changed here; refresh the rest.
  const [oldChanges, oldCounts] = await Promise.all([
    s.gfRange<GfClassChange>("gfChanges", start, end), s.gfRange<GfAttendance>("gfAttendance", start, end),
  ]);
  const mineC = new Set(oldChanges.filter((c) => c.source !== "sheet").map((c) => c.id));
  const mineA = new Set(oldCounts.filter((a) => a.source !== "sheet").map((a) => a.id));
  await dir.save();
  await s.gfSaveMany("gfChanges", changes.filter((c) => !mineC.has(c.id)).map(clean));
  await s.gfSaveMany("gfAttendance", [...counts.values()].filter((a) => !mineA.has(a.id)).map((a) => clean(withOpen(a))));
  const nowC = new Set(changes.map((c) => c.id));
  for (const c of oldChanges) if (c.source === "sheet" && !nowC.has(c.id)) await s.gfDelete("gfChanges", c.id);
  for (const a of oldCounts) if (a.source === "sheet" && !counts.has(a.id)) await s.gfDelete("gfAttendance", a.id);

  const people = [...counts.values()].reduce((n, a) => n + (a.count ?? 0), 0);
  const counted = [...counts.values()].filter((a) => a.count !== undefined).length;
  const off = [...byDay.values()].flat().filter((c) => c.date < end).length;
  const kept = mineC.size + mineA.size;
  const result = [
    `${rows.length} classes since ${fmtDay(start, { month: "short", day: "numeric" })}: ${rows.filter((r) => r.sub && norm(r.sub) !== norm(r.regular) && !r.cancelled).length} subs, ${rows.filter((r) => r.cancelled).length} cancelled, ${extras} extra`,
    `${counted} counted, ${people} people`,
    `${names} CrossFit sign-ins, ${open} to charge or check`,
    ...(kept ? [`${kept} entered here and kept`] : []),
    ...(off ? [`${off} on the template but not on the sheet`] : []),
    ...(lost ? [`${lost} sign-ins with no matching class`] : []),
    ...(unreadable ? [`${unreadable} rows skipped`] : []),
  ].join(". ") + ".";
  await patchGfSettings({ logImportedAt: now, logResult: `${result} By ${by}.` });
  return result;
}

/** Leaves out empty fields, so both stores hold the same thing. */
const clean = <T extends object>(o: T) => Object.fromEntries(Object.entries(o).filter(([, v]) => v !== undefined)) as T;
