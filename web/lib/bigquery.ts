import "server-only";

// Read-only queries against the check-in data the hourly ABC job loads.
// On Cloud Run the service's own account is used; locally set
// GOOGLE_APPLICATION_CREDENTIALS or GCP_SERVICE_ACCOUNT_JSON.

export const PROJECT = process.env.BQ_PROJECT || "sigfit";
const CLEAN = `\`${PROJECT}.checkInData.checkin_clean\``;
const RAW = `\`${PROJECT}.checkInData.checkins_raw\``;
// Results are fresh for 10 minutes. After that a page still gets the last result right away
// while a new one loads in the background, for up to 6 hours (the data changes hourly at most).
const FRESH_MS = 10 * 60 * 1000;
const STALE_MS = 6 * 60 * 60 * 1000;

export type Params = Record<string, string | number | string[]>;
export type Row = Record<string, unknown>;

const g = globalThis as unknown as {
  __bq?: Promise<import("@google-cloud/bigquery").BigQuery>;
  __bqCache?: Map<string, { at: number; rows: Row[] }>;
  __bqInflight?: Map<string, Promise<Row[]>>;
};

export function bigQueryClient() {
  g.__bq ??= import("@google-cloud/bigquery").then(({ BigQuery }) => {
    const json = process.env.GCP_SERVICE_ACCOUNT_JSON;
    return new BigQuery({ projectId: PROJECT, ...(json ? { credentials: JSON.parse(json) } : {}) });
  });
  return g.__bq;
}

async function run(sql: string, params: Params): Promise<Row[]> {
  const [rows] = await (await bigQueryClient()).query({ query: sql, params });
  // BigQuery returns DATE/DATETIME/TIMESTAMP as objects with a .value string.
  return (rows as Row[]).map((r) =>
    Object.fromEntries(
      Object.entries(r).map(([k, v]) => [k, v && typeof v === "object" && "value" in v ? (v as { value: unknown }).value : v]),
    ),
  );
}

/** Runs a query once even when several pages ask for it at the same moment, and remembers the result. */
function load(key: string, sql: string, params: Params): Promise<Row[]> {
  const inflight = (g.__bqInflight ??= new Map());
  let p = inflight.get(key);
  if (!p) {
    p = run(sql, params)
      .then((rows) => {
        g.__bqCache!.set(key, { at: Date.now(), rows });
        return rows;
      })
      .finally(() => inflight.delete(key));
    inflight.set(key, p);
  }
  return p;
}

export async function query<T extends Row>(sql: string, params: Params = {}, opts: { fresh?: boolean } = {}): Promise<T[]> {
  const cache = (g.__bqCache ??= new Map());
  const key = sql + JSON.stringify(params);
  if (opts.fresh) return (await run(sql, params)) as T[];
  const hit = cache.get(key);
  const age = hit ? Date.now() - hit.at : Infinity;
  if (hit && age < FRESH_MS) return hit.rows as T[];
  if (hit && age < STALE_MS) {
    load(key, sql, params).catch((err) => console.error("[bigquery] background refresh", err));
    return hit.rows as T[];
  }
  return (await load(key, sql, params)) as T[];
}

/** Drops remembered results so pages show newly loaded data right away. */
export function clearQueryCache() {
  g.__bqCache?.clear();
}

export const num = (v: unknown) => Number(v ?? 0);

export interface YearToDate {
  year: number;
  checkins: number;
  uniqueMembers: number;
  days: number;
}

/** Each year from Jan 1 through today's month/day, so years compare like for like. */
export async function yearToDate(): Promise<{ cutoff: string; years: YearToDate[] }> {
  const rows = await query(
    `SELECT EXTRACT(YEAR FROM checkin_datetime) AS year, COUNT(*) AS checkins,
            COUNT(DISTINCT agreement_number) AS members, COUNT(DISTINCT DATE(checkin_datetime)) AS days
     FROM ${CLEAN}
     WHERE FORMAT_DATETIME('%m%d', checkin_datetime) <= FORMAT_DATE('%m%d', CURRENT_DATE('America/New_York'))
     GROUP BY year ORDER BY year`,
  );
  return {
    cutoff: new Date().toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "America/New_York" }),
    years: rows.map((r) => ({ year: num(r.year), checkins: num(r.checkins), uniqueMembers: num(r.members), days: num(r.days) })),
  };
}

export interface RecentCounts {
  today: number;
  last7: number;
  prior7: number;
  lastLoaded: string | null;
}

export async function recentCounts(): Promise<RecentCounts> {
  const [[r], [l]] = await Promise.all([query(
    `SELECT
       COUNTIF(DATE(checkin_datetime) = CURRENT_DATE('America/New_York')) AS today,
       COUNTIF(DATE(checkin_datetime) BETWEEN DATE_SUB(CURRENT_DATE('America/New_York'), INTERVAL 6 DAY) AND CURRENT_DATE('America/New_York')) AS last7,
       COUNTIF(DATE(checkin_datetime) BETWEEN DATE_SUB(CURRENT_DATE('America/New_York'), INTERVAL 13 DAY) AND DATE_SUB(CURRENT_DATE('America/New_York'), INTERVAL 7 DAY)) AS prior7
     FROM ${CLEAN}
     WHERE DATE(checkin_datetime) >= DATE_SUB(CURRENT_DATE('America/New_York'), INTERVAL 13 DAY)`,
  ), query(`SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(loaded_at)) AS last_loaded FROM ${RAW}`)]);
  return { today: num(r?.today), last7: num(r?.last7), prior7: num(r?.prior7), lastLoaded: (l?.last_loaded as string) ?? null };
}

export interface MonthRow {
  year: number;
  month: number;
  checkins: number;
  uniqueMembers: number;
  days: number;
}

export async function monthlyByYear(): Promise<MonthRow[]> {
  const rows = await query(
    `SELECT EXTRACT(YEAR FROM checkin_datetime) AS year, EXTRACT(MONTH FROM checkin_datetime) AS month,
            COUNT(*) AS checkins, COUNT(DISTINCT agreement_number) AS members, COUNT(DISTINCT DATE(checkin_datetime)) AS days
     FROM ${CLEAN} GROUP BY year, month ORDER BY year, month`,
  );
  return rows.map((r) => ({
    year: num(r.year), month: num(r.month), checkins: num(r.checkins), uniqueMembers: num(r.members), days: num(r.days),
  }));
}

export interface RangeReport {
  checkins: number;
  uniqueMembers: number;
  days: number;
  byWeekday: { day: string; checkins: number }[];
  byHour: { hour: number; checkins: number }[];
  topMembers: { name: string; visits: number }[];
}

export async function rangeReport(start: string, end: string): Promise<RangeReport> {
  const p = { start, end };
  const where = `WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)`;
  const [[k], wd, hr, top] = await Promise.all([
    query(
      `SELECT COUNT(*) AS checkins, COUNT(DISTINCT agreement_number) AS members, COUNT(DISTINCT DATE(checkin_datetime)) AS days
       FROM ${CLEAN} ${where}`, p),
    query(`SELECT EXTRACT(DAYOFWEEK FROM checkin_datetime) AS d, COUNT(*) AS checkins FROM ${CLEAN} ${where} GROUP BY d ORDER BY d`, p),
    query(`SELECT EXTRACT(HOUR FROM checkin_datetime) AS h, COUNT(*) AS checkins FROM ${CLEAN} ${where} GROUP BY h ORDER BY h`, p),
    query(
      `SELECT ANY_VALUE(member_name) AS name, COUNT(*) AS visits FROM ${CLEAN} ${where}
       GROUP BY agreement_number ORDER BY visits DESC LIMIT 10`, p),
  ]);
  const names = ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"];
  // Monday first, like the Streamlit dashboard.
  const byWeekday = [2, 3, 4, 5, 6, 7, 1].map((d) => ({
    day: names[d - 1],
    checkins: num(wd.find((r) => num(r.d) === d)?.checkins),
  }));
  return {
    checkins: num(k?.checkins),
    uniqueMembers: num(k?.members),
    days: num(k?.days),
    byWeekday,
    byHour: hr.map((r) => ({ hour: num(r.h), checkins: num(r.checkins) })),
    topMembers: top.map((r) => ({ name: String(r.name || "Unknown"), visits: num(r.visits) })),
  };
}

// ------------------------------------------------------------------ deeper check-in reporting

/** Check-ins per day, with every day in the range present (zero when the club was closed). */
export async function dailyCounts(start: string, end: string): Promise<{ date: string; checkins: number; members: number }[]> {
  const rows = await query(
    `SELECT FORMAT_DATE('%Y-%m-%d', d) AS date, COUNT(c.checkin_datetime) AS checkins, COUNT(DISTINCT c.agreement_number) AS members
     FROM UNNEST(GENERATE_DATE_ARRAY(DATE(@start), DATE(@end))) d
     LEFT JOIN ${CLEAN} c ON DATE(c.checkin_datetime) = d
     GROUP BY d ORDER BY d`, { start, end });
  return rows.map((r) => ({ date: String(r.date), checkins: num(r.checkins), members: num(r.members) }));
}

/** Average check-ins for each weekday and hour across the range (Mon = 0). */
export async function weekHourHeat(start: string, end: string): Promise<{ dow: number; hour: number; avg: number }[]> {
  const rows = await query(
    `WITH days AS (
       SELECT MOD(EXTRACT(DAYOFWEEK FROM d) + 5, 7) AS dow, COUNT(*) AS n
       FROM UNNEST(GENERATE_DATE_ARRAY(DATE(@start), DATE(@end))) d GROUP BY dow
     )
     SELECT MOD(EXTRACT(DAYOFWEEK FROM checkin_datetime) + 5, 7) AS dow, EXTRACT(HOUR FROM checkin_datetime) AS hour,
            COUNT(*) / ANY_VALUE(days.n) AS avg
     FROM ${CLEAN} JOIN days ON days.dow = MOD(EXTRACT(DAYOFWEEK FROM checkin_datetime) + 5, 7)
     WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)
     GROUP BY dow, hour`, { start, end });
  return rows.map((r) => ({ dow: num(r.dow), hour: num(r.hour), avg: num(r.avg) }));
}

/** How many members came 1 time, 2–3 times, … in the range. */
export async function visitFrequency(start: string, end: string): Promise<{ band: string; members: number; checkins: number }[]> {
  const rows = await query(
    `WITH m AS (
       SELECT agreement_number, COUNT(*) AS v FROM ${CLEAN}
       WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end) GROUP BY agreement_number
     )
     SELECT CASE WHEN v = 1 THEN 1 WHEN v <= 3 THEN 2 WHEN v <= 7 THEN 3 WHEN v <= 15 THEN 4 WHEN v <= 30 THEN 5 ELSE 6 END AS b,
            COUNT(*) AS members, SUM(v) AS checkins
     FROM m GROUP BY b ORDER BY b`, { start, end });
  const LABEL = ["", "1 visit", "2–3", "4–7", "8–15", "16–30", "31+"];
  return [1, 2, 3, 4, 5, 6].map((b) => {
    const r = rows.find((x) => num(x.b) === b);
    return { band: LABEL[b], members: num(r?.members), checkins: num(r?.checkins) };
  });
}

/** The members who came most in the range, with their last visit. */
export async function topMembers(start: string, end: string, limit = 25): Promise<{ name: string; visits: number; last: string }[]> {
  const rows = await query(
    `SELECT ANY_VALUE(member_name) AS name, COUNT(*) AS visits, FORMAT_DATE('%Y-%m-%d', MAX(DATE(checkin_datetime))) AS last
     FROM ${CLEAN} WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)
     GROUP BY agreement_number ORDER BY visits DESC LIMIT ${Math.max(1, Math.min(100, Math.round(limit)))}`, { start, end });
  return rows.map((r) => ({ name: String(r.name || "Unknown"), visits: num(r.visits), last: String(r.last ?? "") }));
}
