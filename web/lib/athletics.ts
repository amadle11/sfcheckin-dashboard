import "server-only";
import { query, num, PROJECT, type Row } from "./bigquery";
import type { AthleticsSettings } from "./types";

// Athletics members: the ABC members whose membership type an admin marked as Athletics on
// Settings, with their check-ins. Read-only; notes about each person live in the app's store.

const M = `\`${PROJECT}.checkInData.members\``;
const RAW = `\`${PROJECT}.checkInData.checkins_raw\``;
const TODAY = `CURRENT_DATE('America/New_York')`;
const ACTIVE = `COALESCE(m.is_active, LOWER(m.member_status) = 'active')`;
const NAME = `TRIM(CONCAT(IFNULL(m.first_name, ''), ' ', IFNULL(m.last_name, '')))`;
// BigQuery can't take an empty array parameter without a type, so an empty list becomes one
// value no membership type will ever equal or contain.
const NONE = "~no-match~";

const MATCH = `(m.membership_type IN UNNEST(@types)
  OR EXISTS (SELECT 1 FROM UNNEST(@words) w WHERE STRPOS(LOWER(IFNULL(m.membership_type, '')), LOWER(w)) > 0))`;

/** One row per Athletics member (the newest agreement if ABC lists someone twice). */
const ATH = `ath AS (
  SELECT m.*, ${NAME} AS name, ${ACTIVE} AS active FROM ${M} m
  WHERE ${MATCH}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY m.member_id ORDER BY m.sign_date DESC) = 1
)`;
/** Check-ins without the duplicates a re-pulled day can leave. */
const CHECKINS = (since: string) => `(
  SELECT * FROM ${RAW} WHERE checkin_date >= ${since}
  QUALIFY ROW_NUMBER() OVER (PARTITION BY checkin_id ORDER BY loaded_at DESC) = 1
)`;

export function matchParams(a: AthleticsSettings) {
  const types = a.membershipTypes.filter(Boolean);
  const words = a.nameContains.map((w) => w.trim()).filter(Boolean);
  return { types: types.length ? types : [NONE], words: words.length ? words : [NONE] };
}

export const isConfigured = (a: AthleticsSettings) =>
  a.membershipTypes.some(Boolean) || a.nameContains.some((w) => w.trim());

const day = (v: unknown) => (v == null ? null : String(v));

// ------------------------------------------------------------------ overview

export interface AthleticsSummary {
  active: number;
  total: number;
  joinsMonth: number;
  joins30: number;
  in7: number;
  loadedAt: string | null;
}

export async function athleticsSummary(a: AthleticsSettings): Promise<AthleticsSummary> {
  const [r] = await query(`
    WITH ${ATH},
    recent AS (SELECT DISTINCT member_id FROM ${RAW} WHERE checkin_date >= DATE_SUB(${TODAY}, INTERVAL 6 DAY))
    SELECT COUNTIF(active) AS active, COUNT(*) AS total,
      COUNTIF(sign_date >= DATE_TRUNC(${TODAY}, MONTH)) AS joins_month,
      COUNTIF(sign_date > DATE_SUB(${TODAY}, INTERVAL 30 DAY)) AS joins30,
      COUNTIF(active AND r.member_id IS NOT NULL) AS in7,
      FORMAT_TIMESTAMP('%Y-%m-%dT%H:%M:%SZ', MAX(loaded_at)) AS loaded_at
    FROM ath LEFT JOIN recent r ON r.member_id = ath.member_id`, matchParams(a));
  return {
    active: num(r?.active), total: num(r?.total), joinsMonth: num(r?.joins_month), joins30: num(r?.joins30),
    in7: num(r?.in7), loadedAt: (r?.loaded_at as string) ?? null,
  };
}

export interface AthleticsMemberRow {
  memberId: string;
  name: string;
  status: string;
  type: string;
  active: boolean;
  signDate: string | null;
  lastCheckin: string | null; // YYYY-MM-DD
  visits30: number;
  totalCheckins: number;
}

/** Newest first. `q` narrows by name or barcode. */
export async function athleticsMembers(a: AthleticsSettings, q = "", limit = 60): Promise<AthleticsMemberRow[]> {
  const rows = await query(`
    WITH ${ATH},
    v AS (
      SELECT member_id, COUNT(*) AS n30, MAX(checkin_date) AS last
      FROM ${CHECKINS(`DATE_SUB(${TODAY}, INTERVAL 29 DAY)`)} GROUP BY member_id
    )
    SELECT ath.member_id, name, IFNULL(member_status, '') AS status, IFNULL(membership_type, '') AS type, active,
      FORMAT_DATE('%Y-%m-%d', sign_date) AS sign_date,
      FORMAT_DATE('%Y-%m-%d', GREATEST(IFNULL(v.last, DATE '1900-01-01'), IFNULL(last_checkin_date, DATE '1900-01-01'))) AS last_checkin,
      IFNULL(v.n30, 0) AS n30, IFNULL(total_checkins, 0) AS total_checkins
    FROM ath LEFT JOIN v USING (member_id)
    WHERE @q = '' OR LOWER(name) LIKE CONCAT('%', LOWER(@q), '%') OR barcode = @q
    ORDER BY sign_date DESC NULLS LAST, name
    LIMIT ${Math.max(1, Math.min(500, Math.round(limit)))}`, { ...matchParams(a), q });
  return rows.map(toRow);
}

const toRow = (r: Row): AthleticsMemberRow => ({
  memberId: String(r.member_id), name: String(r.name || "Unknown"), status: String(r.status), type: String(r.type),
  active: !!r.active, signDate: day(r.sign_date),
  lastCheckin: r.last_checkin && r.last_checkin !== "1900-01-01" ? String(r.last_checkin) : null,
  visits30: num(r.n30), totalCheckins: num(r.total_checkins),
});

export interface CheckinRow {
  memberId: string;
  name: string;
  at: string; // club local time, YYYY-MM-DDTHH:MM:SS
}

// AT is a reserved word in BigQuery, so the time comes back as checkin_at.
/** The latest check-ins by any Athletics member, last two weeks. */
export async function recentAthleticsCheckins(a: AthleticsSettings, limit = 40): Promise<CheckinRow[]> {
  const rows = await query(`
    WITH ${ATH}
    SELECT c.member_id, ath.name, FORMAT_DATETIME('%Y-%m-%dT%H:%M:%S', c.checkin_datetime) AS checkin_at
    FROM ${CHECKINS(`DATE_SUB(${TODAY}, INTERVAL 13 DAY)`)} c JOIN ath USING (member_id)
    ORDER BY c.checkin_datetime DESC LIMIT ${Math.max(1, Math.min(200, Math.round(limit)))}`, matchParams(a));
  return rows.map((r) => ({ memberId: String(r.member_id), name: String(r.name || "Unknown"), at: String(r.checkin_at) }));
}

/** Athletics check-ins per week for the last 12 weeks (Monday start), with distinct members. */
export async function athleticsWeekly(a: AthleticsSettings): Promise<{ week: string; checkins: number; members: number }[]> {
  const rows = await query(`
    WITH ${ATH},
    weeks AS (SELECT w FROM UNNEST(GENERATE_DATE_ARRAY(DATE_SUB(DATE_TRUNC(${TODAY}, WEEK(MONDAY)), INTERVAL 11 WEEK), DATE_TRUNC(${TODAY}, WEEK(MONDAY)), INTERVAL 1 WEEK)) w),
    c AS (
      SELECT DATE_TRUNC(c.checkin_date, WEEK(MONDAY)) AS w, c.member_id
      FROM ${CHECKINS(`DATE_SUB(DATE_TRUNC(${TODAY}, WEEK(MONDAY)), INTERVAL 11 WEEK)`)} c JOIN ath USING (member_id)
    )
    SELECT FORMAT_DATE('%Y-%m-%d', weeks.w) AS week, COUNT(c.member_id) AS checkins, COUNT(DISTINCT c.member_id) AS members
    FROM weeks LEFT JOIN c USING (w) GROUP BY week ORDER BY week`, matchParams(a));
  return rows.map((r) => ({ week: String(r.week), checkins: num(r.checkins), members: num(r.members) }));
}

// ------------------------------------------------------------------ one member

export interface AthleticsMember extends AthleticsMemberRow {
  agreementNumber: string | null;
  term: string | null;
  beginDate: string | null;
  sinceDate: string | null;
  expirationDate: string | null;
  firstCheckin: string | null;
  entrySource: string | null;
}

/** Null when there's no such member or they aren't on an Athletics membership. */
export async function athleticsMember(a: AthleticsSettings, memberId: string): Promise<AthleticsMember | null> {
  const [r] = await query(`
    WITH ${ATH},
    v AS (
      SELECT member_id, COUNT(*) AS n30, MAX(checkin_date) AS last
      FROM ${CHECKINS(`DATE_SUB(${TODAY}, INTERVAL 29 DAY)`)} WHERE member_id = @id GROUP BY member_id
    )
    SELECT ath.member_id, name, IFNULL(member_status, '') AS status, IFNULL(membership_type, '') AS type, active,
      agreement_number, term, entry_source,
      FORMAT_DATE('%Y-%m-%d', sign_date) AS sign_date, FORMAT_DATE('%Y-%m-%d', begin_date) AS begin_date,
      FORMAT_DATE('%Y-%m-%d', since_date) AS since_date, FORMAT_DATE('%Y-%m-%d', expiration_date) AS expiration_date,
      FORMAT_DATE('%Y-%m-%d', first_checkin_date) AS first_checkin,
      FORMAT_DATE('%Y-%m-%d', GREATEST(IFNULL(v.last, DATE '1900-01-01'), IFNULL(last_checkin_date, DATE '1900-01-01'))) AS last_checkin,
      IFNULL(v.n30, 0) AS n30, IFNULL(total_checkins, 0) AS total_checkins
    FROM ath LEFT JOIN v USING (member_id)
    WHERE ath.member_id = @id`, { ...matchParams(a), id: memberId });
  if (!r) return null;
  return {
    ...toRow(r),
    agreementNumber: (r.agreement_number as string) ?? null, term: (r.term as string) ?? null,
    beginDate: day(r.begin_date), sinceDate: day(r.since_date), expirationDate: day(r.expiration_date),
    firstCheckin: day(r.first_checkin), entrySource: (r.entry_source as string) ?? null,
  };
}

export interface MemberVisits {
  weeks: { week: string; visits: number }[]; // last 26 weeks, Monday start, oldest first
  recent: { at: string; station: string | null }[]; // last 12 months, newest first
}

export async function memberVisits(memberId: string): Promise<MemberVisits> {
  const since = `DATE_SUB(${TODAY}, INTERVAL 365 DAY)`;
  const [rows, wk] = await Promise.all([
    query(`
      SELECT FORMAT_DATETIME('%Y-%m-%dT%H:%M:%S', checkin_datetime) AS checkin_at, station
      FROM ${CHECKINS(since)} WHERE member_id = @id ORDER BY checkin_datetime DESC LIMIT 150`, { id: memberId }),
    query(`
      SELECT FORMAT_DATE('%Y-%m-%d', DATE_TRUNC(checkin_date, WEEK(MONDAY))) AS wk, COUNT(*) AS n
      FROM ${CHECKINS(`DATE_SUB(DATE_TRUNC(${TODAY}, WEEK(MONDAY)), INTERVAL 25 WEEK)`)}
      WHERE member_id = @id GROUP BY wk`, { id: memberId }),
  ]);
  const byWeek = new Map(wk.map((r) => [String(r.wk), num(r.n)]));
  // Fill in the weeks with no visits so the chart shows the gaps.
  const now = new Date(new Date().toLocaleString("en-US", { timeZone: "America/New_York" }));
  const monday = new Date(now.getFullYear(), now.getMonth(), now.getDate() - ((now.getDay() + 6) % 7));
  const weeks = Array.from({ length: 26 }, (_, i) => {
    const d = new Date(monday.getFullYear(), monday.getMonth(), monday.getDate() - 7 * (25 - i));
    const key = `${d.getFullYear()}-${String(d.getMonth() + 1).padStart(2, "0")}-${String(d.getDate()).padStart(2, "0")}`;
    return { week: key, visits: byWeek.get(key) ?? 0 };
  });
  return { weeks, recent: rows.map((r) => ({ at: String(r.checkin_at), station: (r.station as string) || null })) };
}

// ------------------------------------------------------------------ settings + alerts

/** Every membership type in ABC with its member counts, for the picker on Settings. */
export async function membershipTypes(): Promise<{ type: string; active: number; total: number }[]> {
  const rows = await query(`
    SELECT membership_type AS t, COUNTIF(${ACTIVE}) AS active, COUNT(*) AS total
    FROM ${M} m WHERE IFNULL(membership_type, '') != '' GROUP BY t ORDER BY t`);
  return rows.map((r) => ({ type: String(r.t), active: num(r.active), total: num(r.total) }));
}

export interface NewMember {
  memberId: string;
  name: string;
  type: string;
  signDate: string | null;
  sinceDate?: string | null; // ABC "member since"
  renewal?: boolean; // an existing member signed a new agreement (renewal or another prepaid block)
  email?: string; // from ABC at send time; never stored
  phone?: string;
}

/** ABC moves the sign date when an existing member renews; "member since" stays put. */
export const isRenewal = (signDate: string | null, sinceDate: string | null | undefined) =>
  !!signDate && !!sinceDate && sinceDate < signDate;

/**
 * Athletics agreements signed on or after `from` (YYYY-MM-DD), new members and renewals alike
 * (`renewal` tells them apart). Always skips the cache.
 */
export async function athleticsJoinedSince(a: AthleticsSettings, from: string): Promise<NewMember[]> {
  const rows = await query(`
    WITH ${ATH}
    SELECT member_id, name, IFNULL(membership_type, '') AS type, FORMAT_DATE('%Y-%m-%d', sign_date) AS sign_date,
      FORMAT_DATE('%Y-%m-%d', since_date) AS since_date
    FROM ath WHERE sign_date >= DATE(@from) ORDER BY sign_date, name`, { ...matchParams(a), from }, { fresh: true });
  return rows.map((r) => {
    const signDate = day(r.sign_date), sinceDate = day(r.since_date);
    return { memberId: String(r.member_id), name: String(r.name || "Unknown"), type: String(r.type), signDate, sinceDate, renewal: isRenewal(signDate, sinceDate) };
  });
}
