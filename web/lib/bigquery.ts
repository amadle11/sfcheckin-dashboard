import "server-only";

// Read-only queries against the check-in data the hourly ABC job loads.
// On Cloud Run the service's own account is used; locally set
// GOOGLE_APPLICATION_CREDENTIALS or GCP_SERVICE_ACCOUNT_JSON.

export const PROJECT = process.env.BQ_PROJECT || "sigfit";
const CLEAN = `\`${PROJECT}.checkInData.checkin_clean\``;
const RAW = `\`${PROJECT}.checkInData.checkins_raw\``;
const LAST_LOADED = `SELECT FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(loaded_at)) AS last_loaded FROM ${RAW}`;
// Results are remembered for 10 minutes, all of them together: when the time is up every query
// asks again, so the numbers on one page always come from the same moment. If BigQuery takes
// longer than a few seconds to answer, the last result (up to 6 hours old) is shown instead.
const FRESH_MS = 10 * 60 * 1000;
const STALE_MS = 6 * 60 * 60 * 1000;
const WAIT_MS = 4000;

export type Params = Record<string, string | number | string[]>;
export type Row = Record<string, unknown>;

const g = globalThis as unknown as {
  __bq?: Promise<import("@google-cloud/bigquery").BigQuery>;
  __bqCache?: Map<string, { at: number; round: number; rows: Row[] }>;
  __bqRound?: { n: number; at: number };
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

const nextRound = () => (g.__bqRound = { n: (g.__bqRound?.n ?? 0) + 1, at: Date.now() });

function currentRound(): number {
  const r = g.__bqRound;
  return (r && Date.now() - r.at < FRESH_MS ? r : nextRound()).n;
}

/** Runs a query once even when several pages ask for it at the same moment, and remembers the result. */
function load(key: string, round: number, sql: string, params: Params): Promise<Row[]> {
  const inflight = (g.__bqInflight ??= new Map());
  const id = `${round} ${key}`;
  let p = inflight.get(id);
  if (!p) {
    p = run(sql, params)
      .then((rows) => {
        // A slow answer from an earlier round never replaces a newer one.
        if ((g.__bqCache!.get(key)?.round ?? 0) <= round) g.__bqCache!.set(key, { at: Date.now(), round, rows });
        return rows;
      })
      .finally(() => inflight.delete(id));
    inflight.set(id, p);
  }
  return p;
}

export async function query<T extends Row>(sql: string, params: Params = {}, opts: { fresh?: boolean } = {}): Promise<T[]> {
  const cache = (g.__bqCache ??= new Map());
  const key = sql + JSON.stringify(params);
  if (opts.fresh) return (await run(sql, params)) as T[];
  const round = currentRound();
  const hit = cache.get(key);
  if (hit?.round === round) return hit.rows as T[];
  const loading = load(key, round, sql, params);
  if (!hit || Date.now() - hit.at > STALE_MS) return (await loading) as T[];
  let timer: ReturnType<typeof setTimeout> | undefined;
  const last = new Promise<Row[]>((resolve) => { timer = setTimeout(() => resolve(hit.rows), WAIT_MS); });
  const answer = loading.catch((err) => {
    console.error("[bigquery] refresh", err);
    return hit.rows;
  });
  return (await Promise.race([answer, last]).finally(() => clearTimeout(timer))) as T[];
}

/** Drops remembered results so pages show newly loaded data right away. */
export function clearQueryCache() {
  g.__bqCache?.clear();
  nextRound();
}

export const num = (v: unknown) => Number(v ?? 0);

export interface YearToDate {
  year: number;
  checkins: number;
  uniqueMembers: number;
  days: number;
}

const AT = "'%Y-%m-%dT%H:%M:%S'";

export interface Coverage {
  /** First and last day with check-ins, YYYY-MM-DD. */
  min: string;
  max: string;
  /** Newest check-in, club time. */
  latest: string;
  first: string;
  /** When ABC data was last loaded, UTC. */
  lastLoaded: string | null;
}

/** How far the check-in data reaches, or null when there is none yet. */
export async function coverage(): Promise<Coverage | null> {
  const [[r], [l]] = await Promise.all([
    query(`SELECT FORMAT_DATETIME(${AT}, MIN(checkin_datetime)) AS first, FORMAT_DATETIME(${AT}, MAX(checkin_datetime)) AS latest FROM ${CLEAN}`),
    query(LAST_LOADED),
  ]);
  if (!r?.first || !r?.latest) return null;
  const first = String(r.first), latest = String(r.latest);
  return { min: first.slice(0, 10), max: latest.slice(0, 10), first, latest, lastLoaded: (l?.last_loaded as string) ?? null };
}

/**
 * Each year from Jan 1 through the last full day of data, so years compare like for like and
 * today's half-finished day isn't set against a whole one. On Jan 1 that last full day is
 * Dec 31, so the two finished years are compared until the new one has a full day.
 */
export async function yearToDate(): Promise<{ cutoff: string; years: YearToDate[] }> {
  const c = await coverage();
  if (!c) return { cutoff: "", years: [] };
  const last = new Date(c.max + "T12:00:00Z");
  last.setUTCDate(last.getUTCDate() - 1);
  const through = last.toISOString().slice(0, 10);
  const rows = await query(
    `SELECT EXTRACT(YEAR FROM checkin_datetime) AS year, COUNT(*) AS checkins,
            COUNT(DISTINCT agreement_number) AS members, COUNT(DISTINCT DATE(checkin_datetime)) AS days
     FROM ${CLEAN}
     WHERE DATE(checkin_datetime) <= DATE(@through)
       AND FORMAT_DATETIME('%m%d', checkin_datetime) <= FORMAT_DATE('%m%d', DATE(@through))
     GROUP BY year ORDER BY year`, { through });
  return {
    cutoff: last.toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" }),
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
  ), query(LAST_LOADED)]);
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
  /** First and last check-in in the range, club time. */
  first: string | null;
  last: string | null;
}

export async function rangeReport(start: string, end: string): Promise<RangeReport> {
  const p = { start, end };
  const where = `WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)`;
  const [[k], wd, hr] = await Promise.all([
    query(
      `SELECT COUNT(*) AS checkins, COUNT(DISTINCT agreement_number) AS members, COUNT(DISTINCT DATE(checkin_datetime)) AS days,
              FORMAT_DATETIME(${AT}, MIN(checkin_datetime)) AS first, FORMAT_DATETIME(${AT}, MAX(checkin_datetime)) AS last
       FROM ${CLEAN} ${where}`, p),
    query(`SELECT EXTRACT(DAYOFWEEK FROM checkin_datetime) AS d, COUNT(*) AS checkins FROM ${CLEAN} ${where} GROUP BY d ORDER BY d`, p),
    query(`SELECT EXTRACT(HOUR FROM checkin_datetime) AS h, COUNT(*) AS checkins FROM ${CLEAN} ${where} GROUP BY h ORDER BY h`, p),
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
    first: (k?.first as string) ?? null,
    last: (k?.last as string) ?? null,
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

/** Check-ins per month in the range. A range can start or end part-way through a month. */
export async function monthlyCounts(start: string, end: string): Promise<{ month: string; checkins: number }[]> {
  const rows = await query(
    `SELECT FORMAT_DATETIME('%Y-%m', checkin_datetime) AS month, COUNT(*) AS checkins
     FROM ${CLEAN} WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)
     GROUP BY month ORDER BY month`, { start, end });
  return rows.map((r) => ({ month: String(r.month), checkins: num(r.checkins) }));
}

/** Check-ins for each weekday and hour across the range (Mon = 0): the total, and the average per such weekday. */
export async function weekHourHeat(start: string, end: string): Promise<{ dow: number; hour: number; avg: number; total: number }[]> {
  const rows = await query(
    `WITH days AS (
       SELECT MOD(EXTRACT(DAYOFWEEK FROM d) + 5, 7) AS dow, COUNT(*) AS n
       FROM UNNEST(GENERATE_DATE_ARRAY(DATE(@start), DATE(@end))) d GROUP BY dow
     )
     SELECT days.dow AS dow, EXTRACT(HOUR FROM checkin_datetime) AS hour,
            COUNT(*) AS total, COUNT(*) / ANY_VALUE(days.n) AS avg
     FROM ${CLEAN} JOIN days ON days.dow = MOD(EXTRACT(DAYOFWEEK FROM checkin_datetime) + 5, 7)
     WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)
     GROUP BY days.dow, hour`, { start, end });
  return rows.map((r) => ({ dow: num(r.dow), hour: num(r.hour), avg: num(r.avg), total: num(r.total) }));
}

/** How many members came once, 2 to 4 times, … in the range. */
export async function visitFrequency(start: string, end: string): Promise<{ band: string; members: number }[]> {
  const rows = await query(
    `WITH m AS (
       SELECT agreement_number, COUNT(*) AS v FROM ${CLEAN}
       WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end) GROUP BY agreement_number
     )
     SELECT CASE WHEN v = 1 THEN 1 WHEN v <= 4 THEN 2 WHEN v <= 9 THEN 3 WHEN v <= 19 THEN 4 ELSE 5 END AS b, COUNT(*) AS members
     FROM m GROUP BY b ORDER BY b`, { start, end });
  return ["1 visit", "2–4", "5–9", "10–19", "20+"].map((band, i) => ({ band, members: num(rows.find((x) => num(x.b) === i + 1)?.members) }));
}

export interface TopMember { agreement: string; name: string; visits: number; first: string; last: string }

/** The members who came most in the range, with their first and last visit in it. */
export async function topMembers(start: string, end: string, limit = 25): Promise<TopMember[]> {
  const rows = await query(
    `SELECT agreement_number AS agreement, ANY_VALUE(member_name) AS name, COUNT(*) AS visits,
            FORMAT_DATETIME(${AT}, MIN(checkin_datetime)) AS first, FORMAT_DATETIME(${AT}, MAX(checkin_datetime)) AS last
     FROM ${CLEAN} WHERE DATE(checkin_datetime) BETWEEN DATE(@start) AND DATE(@end)
     GROUP BY agreement_number ORDER BY visits DESC, last DESC LIMIT ${Math.max(1, Math.min(100, Math.round(limit)))}`, { start, end });
  return rows.map((r) => ({
    agreement: String(r.agreement ?? ""), name: String(r.name || "Unknown"), visits: num(r.visits),
    first: String(r.first ?? ""), last: String(r.last ?? ""),
  }));
}
