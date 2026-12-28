import "server-only";
import { query, num, PROJECT } from "./bigquery";

// Group fitness reporting. The attendance sheet (group_fitness_classes) is the source of
// truth; ABC calendar events (abc_class_events) are shown beside it for comparison.

const G = `\`${PROJECT}.checkInData.group_fitness_classes\``;
const E = `\`${PROJECT}.checkInData.abc_class_events\``;
const TODAY = `CURRENT_DATE('America/New_York')`;

export const AREAS = ["STUDIO", "BOXING", "CROSSFIT", "YOGA"] as const;

function filter(area: string | null) {
  return `class_date BETWEEN DATE(@start) AND DATE(@end) AND class_date < ${TODAY}${area ? " AND area = @area" : ""}`;
}
const params = (start: string, end: string, area: string | null) => ({ start, end, ...(area ? { area } : {}) });

/** The attendance sheet's first day. A class already running then has no known first date. */
export const SHEET_START = "2025-05-29";

/** The first day each class ran, by lowercase class name, from the attendance sheet. */
export async function gfFirstDates(): Promise<Record<string, string>> {
  const rows = await query(`
    SELECT LOWER(TRIM(REGEXP_REPLACE(class_name, r'\\s+', ' '))) AS name, FORMAT_DATE('%Y-%m-%d', MIN(class_date)) AS first_date
    FROM ${G} WHERE NOT IFNULL(cancelled, FALSE) AND class_date < ${TODAY} AND class_name IS NOT NULL GROUP BY name`);
  return Object.fromEntries(rows.map((r) => [String(r.name), String(r.first_date)]));
}

export interface GfSummary {
  scheduled: number;
  held: number;
  cancelled: number;
  entered: number;
  attendees: number;
  subs: number;
  zeroClasses: number;
}

export async function gfSummary(start: string, end: string, area: string | null): Promise<GfSummary> {
  const [r] = await query(`
    SELECT COUNT(*) AS scheduled, COUNTIF(NOT cancelled) AS held, COUNTIF(cancelled) AS cancelled,
           COUNTIF(NOT cancelled AND attendees IS NOT NULL) AS entered, IFNULL(SUM(IF(cancelled, 0, attendees)), 0) AS attendees,
           COUNTIF(was_sub AND NOT cancelled) AS subs, COUNTIF(NOT cancelled AND attendees = 0) AS zero_classes
    FROM ${G} WHERE ${filter(area)}`, params(start, end, area));
  return {
    scheduled: num(r?.scheduled), held: num(r?.held), cancelled: num(r?.cancelled), entered: num(r?.entered),
    attendees: num(r?.attendees), subs: num(r?.subs), zeroClasses: num(r?.zero_classes),
  };
}

export async function gfWeekly(start: string, end: string, area: string | null): Promise<Record<string, string | number>[]> {
  const rows = await query(`
    SELECT FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(class_date, WEEK(MONDAY))) AS week, area, IFNULL(SUM(attendees), 0) AS attendees
    FROM ${G} WHERE ${filter(area)} AND NOT cancelled GROUP BY week, area ORDER BY week`, params(start, end, area));
  const weeks = new Map<string, Record<string, string | number>>();
  for (const r of rows) {
    const w = String(r.week);
    const row = weeks.get(w) ?? { week: w };
    row[String(r.area ?? "OTHER")] = num(r.attendees);
    weeks.set(w, row);
  }
  return [...weeks.values()];
}

export interface ClassStat { name: string; area: string; classes: number; attendees: number; avg: number | null; zeros: number }

export async function gfByClass(start: string, end: string, area: string | null): Promise<ClassStat[]> {
  const rows = await query(`
    SELECT class_name AS name, ANY_VALUE(area) AS area, COUNTIF(attendees IS NOT NULL) AS classes,
           IFNULL(SUM(attendees), 0) AS attendees, AVG(attendees) AS avg, COUNTIF(attendees = 0) AS zeros
    FROM ${G} WHERE ${filter(area)} AND NOT cancelled GROUP BY name HAVING classes > 0 ORDER BY avg DESC`, params(start, end, area));
  return rows.map((r) => ({
    name: String(r.name), area: String(r.area ?? ""), classes: num(r.classes), attendees: num(r.attendees),
    avg: r.avg == null ? null : num(r.avg), zeros: num(r.zeros),
  }));
}

export interface InstructorStat { name: string; classes: number; subs: number; attendees: number; avg: number | null }

export async function gfByInstructor(start: string, end: string, area: string | null): Promise<InstructorStat[]> {
  const rows = await query(`
    SELECT instructor AS name, COUNTIF(attendees IS NOT NULL) AS classes, COUNTIF(was_sub) AS subs,
           IFNULL(SUM(attendees), 0) AS attendees, AVG(attendees) AS avg
    FROM ${G} WHERE ${filter(area)} AND NOT cancelled AND instructor IS NOT NULL
    GROUP BY name HAVING classes > 0 ORDER BY attendees DESC`, params(start, end, area));
  return rows.map((r) => ({
    name: String(r.name), classes: num(r.classes), subs: num(r.subs), attendees: num(r.attendees),
    avg: r.avg == null ? null : num(r.avg),
  }));
}

export interface SlotStat { day: string; time: string; name: string; instructor: string; classes: number; avg: number }

/** Each recurring slot (day + time + class), so the schedule's strongest and weakest slots stand out. */
export async function gfSlots(start: string, end: string, area: string | null): Promise<SlotStat[]> {
  const rows = await query(`
    SELECT FORMAT_DATE('%A', class_date) AS day, EXTRACT(DAYOFWEEK FROM class_date) AS dow, class_time AS time,
           class_name AS name, APPROX_TOP_COUNT(instructor, 1)[OFFSET(0)].value AS instructor,
           COUNT(*) AS classes, AVG(attendees) AS avg
    FROM ${G} WHERE ${filter(area)} AND NOT cancelled AND attendees IS NOT NULL AND class_time IS NOT NULL
    GROUP BY day, dow, time, name HAVING classes >= 2 ORDER BY avg DESC`, params(start, end, area));
  return rows.map((r) => ({
    day: String(r.day), time: String(r.time), name: String(r.name), instructor: String(r.instructor ?? ""),
    classes: num(r.classes), avg: num(r.avg),
  }));
}

export interface AbcCompare { matched: number; sheetAttendees: number; abcBooked: number; abcAttended: number; abcClasses: number }

/** Classes found in both the sheet and ABC (same date, start time and first letters of the name). */
export async function gfAbcCompare(start: string, end: string, area: string | null): Promise<AbcCompare> {
  const key = (name: string) => `LEFT(REGEXP_REPLACE(UPPER(${name}), r'[^A-Z0-9]', ''), 4)`;
  const [r] = await query(`
    WITH s AS (SELECT class_date, class_time, ${key("class_name")} AS k, attendees FROM ${G}
               WHERE ${filter(area)} AND NOT cancelled AND attendees IS NOT NULL),
         e AS (SELECT event_date, event_time, ${key("event_name")} AS k, SUM(booked) AS booked, SUM(attended) AS attended
               FROM ${E} WHERE event_date BETWEEN DATE(@start) AND DATE(@end) AND event_date < ${TODAY}
                 AND IFNULL(LOWER(category), '') != 'appointment'
               GROUP BY event_date, event_time, k)
    SELECT COUNT(*) AS matched, IFNULL(SUM(s.attendees), 0) AS sheet_attendees,
           IFNULL(SUM(e.booked), 0) AS abc_booked, IFNULL(SUM(e.attended), 0) AS abc_attended,
           (SELECT COUNT(*) FROM e) AS abc_classes
    FROM s JOIN e ON s.class_date = e.event_date AND s.class_time = e.event_time AND s.k = e.k`, params(start, end, area));
  return {
    matched: num(r?.matched), sheetAttendees: num(r?.sheet_attendees), abcBooked: num(r?.abc_booked),
    abcAttended: num(r?.abc_attended), abcClasses: num(r?.abc_classes),
  };
}

export async function gfLastLoaded(): Promise<string | null> {
  const [r] = await query(`SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(loaded_at)) AS t FROM ${G}`);
  return (r?.t as string) ?? null;
}

// ---- Mirrors of the Group Fitness Summary sheet's Weekly Report and Commission Report ----

const R = `\`${PROJECT}.checkInData.gf_instructor_rates\``;
const DAY = 86_400_000;
const iso = (d: Date) => d.toISOString().slice(0, 10);
const addDays = (s: string, days: number) => iso(new Date(Date.parse(s + "T00:00:00Z") + days * DAY));

/** Sunday that starts the week containing `date` (YYYY-MM-DD). Weeks run Sunday to Saturday, like the sheet. */
export function weekStart(date: string): string {
  const d = new Date(date + "T00:00:00Z");
  return addDays(date, -d.getUTCDay());
}
export function lastWeekStart(today = iso(new Date(Date.now() - 5 * 3_600_000))): string {
  return addDays(weekStart(today), -7);
}

/** Two-week pay periods, anchored on the Commission Report's Sunday 2026-11-08 period. */
const PAY_ANCHOR = "2026-11-08";
export function payPeriodStart(date: string): string {
  const diff = Math.floor((Date.parse(weekStart(date)) - Date.parse(PAY_ANCHOR)) / DAY);
  return addDays(PAY_ANCHOR, Math.floor(diff / 14) * 14);
}
export function lastPayPeriodStart(today = iso(new Date(Date.now() - 5 * 3_600_000))): string {
  return addDays(payPeriodStart(today), -14);
}
export { addDays };

export interface WeekClass { date: string; day: string; time: string; name: string; area: string; instructor: string; wasSub: boolean; cancelled: boolean; attendees: number | null }

export async function gfWeekClasses(start: string, area: string | null): Promise<WeekClass[]> {
  const end = addDays(start, 6);
  const rows = await query(`
    SELECT FORMAT_DATE('%Y-%m-%d', class_date) AS date, FORMAT_DATE('%A', class_date) AS day, class_time AS time,
           class_name AS name, area, instructor, was_sub, cancelled, attendees
    FROM ${G} WHERE class_date BETWEEN DATE(@start) AND DATE(@end)${area ? " AND area = @area" : ""}
    ORDER BY class_date, class_time, name`, params(start, end, area));
  return rows.map((r) => ({
    date: String(r.date), day: String(r.day), time: String(r.time ?? ""), name: String(r.name), area: String(r.area ?? ""),
    instructor: String(r.instructor ?? ""), wasSub: Boolean(r.was_sub), cancelled: Boolean(r.cancelled),
    attendees: r.attendees == null ? null : num(r.attendees),
  }));
}

export interface PayRow { instructor: string; classes: number; rate: number | null; attendees: number; bonusRate: number | null; base: number; bonus: number; total: number }

/** Commission Report: classes with attendance entered (not cancelled) x rate, plus attendees x per-head bonus. */
export async function gfPay(start: string): Promise<PayRow[]> {
  const end = addDays(start, 13);
  const rows = await query(`
    WITH c AS (SELECT instructor_formal AS f, ANY_VALUE(instructor) AS name, COUNT(*) AS classes, SUM(attendees) AS attendees
               FROM ${G} WHERE class_date BETWEEN DATE(@start) AND DATE(@end) AND NOT cancelled AND attendees IS NOT NULL
               GROUP BY f)
    SELECT IFNULL(c.f, c.name) AS instructor, c.classes, c.attendees,
           CAST(r.rate_per_class AS FLOAT64) AS rate, CAST(r.bonus_per_attendee AS FLOAT64) AS bonus_rate
    FROM c LEFT JOIN ${R} r ON LOWER(TRIM(r.instructor_formal)) = LOWER(TRIM(c.f))
    ORDER BY instructor`, { start, end });
  return rows.map((r) => {
    const classes = num(r.classes), attendees = num(r.attendees);
    const rate = r.rate == null ? null : num(r.rate), bonusRate = r.bonus_rate == null ? null : num(r.bonus_rate);
    const base = classes * (rate ?? 0), bonus = attendees * (bonusRate ?? 0);
    return { instructor: String(r.instructor ?? "Unknown"), classes, rate, attendees, bonusRate, base, bonus, total: base + bonus };
  });
}
