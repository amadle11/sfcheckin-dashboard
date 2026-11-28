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
