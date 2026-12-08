import "server-only";
import type { AthleticsSettings } from "./types";
import type { NewMember } from "./athletics";

// Reads straight from the ABC API, so new Athletics signups can be caught within the hour
// without waiting for the BigQuery import. Needs ABC_APP_ID and ABC_APP_KEY (Secret Manager,
// set up by cloud-setup.sh). Never logs member names.

const CLUB = process.env.ABC_CLUB || "8027";
const PAGE_SIZE = 500;
const MAX_PAGES = 4; // a filtered pull is small; more means ABC ignored the filter

export const abcConfigured = () => !!(process.env.ABC_APP_ID && process.env.ABC_APP_KEY);

const pad = (n: number, w = 2) => String(n).padStart(w, "0");
/** ABC wants club-local time as "YYYY-MM-DD hh:mm:ss.ffffff". */
function fmtET(d: Date) {
  const p = Object.fromEntries(
    new Intl.DateTimeFormat("en-US", {
      timeZone: "America/New_York", year: "numeric", month: "2-digit", day: "2-digit",
      hour: "2-digit", minute: "2-digit", second: "2-digit", hourCycle: "h23",
    }).formatToParts(d).map((x) => [x.type, x.value]),
  );
  return `${p.year}-${p.month}-${p.day} ${p.hour}:${p.minute}:${p.second}.000000`;
}

const dateOnly = (v: unknown) => (typeof v === "string" && /^\d{4}-\d{2}-\d{2}/.test(v) ? v.slice(0, 10) : null);

export function isAthleticsType(type: string, a: AthleticsSettings) {
  const t = type.trim();
  if (!t) return false;
  if (a.membershipTypes.includes(t)) return true;
  const low = t.toLowerCase();
  return a.nameContains.map((w) => w.trim().toLowerCase()).filter(Boolean).some((w) => low.includes(w));
}

function abcHeaders() {
  return {
    Accept: "application/json;charset=UTF-8",
    app_id: process.env.ABC_APP_ID!,
    app_key: process.env.ABC_APP_KEY!,
    clubNumber: CLUB,
  };
}

/** One page of an ABC list endpoint. Error text is status + short body only (no member data). */
async function abcPage<T>(path: string, listKey: string, params: Record<string, string>): Promise<{ items: T[]; more: boolean }> {
  const qs = new URLSearchParams(params);
  const res = await fetch(`https://api.abcfinancial.com/rest/${CLUB}${path}?${qs}`, { headers: abcHeaders(), cache: "no-store" });
  if (!res.ok) throw new Error(`ABC ${path} returned ${res.status}: ${(await res.text()).slice(0, 200)}`);
  const data = (await res.json()) as Record<string, unknown> & { status?: { nextPage?: unknown } };
  return { items: (Array.isArray(data[listKey]) ? data[listKey] : []) as T[], more: !!data.status?.nextPage };
}

export interface AbcCheckin {
  checkInId?: string;
  checkInTimestamp?: string;
  checkInStatus?: string;
  stationName?: string;
  member?: { memberId?: string; homeClub?: string };
}

/** Every check-in on one club-local day (YYYY-MM-DD), straight from ABC. */
export async function checkinsForDay(day: string, maxPages = 20): Promise<AbcCheckin[]> {
  const out: AbcCheckin[] = [];
  for (let page = 1; ; page++) {
    if (page > maxPages) throw new Error(`ABC returned more than ${maxPages} pages of check-ins for ${day}`);
    const { items, more } = await abcPage<AbcCheckin>("/clubs/checkins/details", "checkins", {
      checkInTimestampRange: `${day} 00:00:00.000000,${day} 23:59:59.999999`,
      page: String(page),
      size: String(PAGE_SIZE),
    });
    out.push(...items);
    if (!items.length || !more) break;
  }
  return out;
}

interface AbcMember {
  memberId?: string;
  personal?: Record<string, unknown> & { firstName?: string; lastName?: string };
  agreement?: { membershipType?: string; signDate?: string; sinceDate?: string };
}


function prettyPhone(raw: string) {
  const d = raw.replace(/\D/g, "").replace(/^1(?=\d{10}$)/, "");
  return d.length === 10 ? `(${d.slice(0, 3)}) ${d.slice(3, 6)}-${d.slice(6)}` : raw;
}

/**
 * Email and best phone number from an ABC member record. ABC's field names vary by account,
 * so this looks at every field whose name mentions email or phone (preferring mobile/cell).
 */
export function contactOf(m: AbcMember): { email?: string; phone?: string } {
  const p = { ...(m.personal ?? {}) } as Record<string, unknown>;
  const entries = Object.entries(p).filter(([, v]) => typeof v === "string" && v.trim());
  const email = entries.find(([k, v]) => /e-?mail/i.test(k) && /@/.test(String(v)))?.[1] as string | undefined;
  const phones = entries
    .filter(([k, v]) => /phone|mobile|cell/i.test(k) && !/ext|extension|type|opt|consent|carrier/i.test(k) && String(v).replace(/\D/g, "").length >= 7)
    .sort(([a], [b]) => rank(a) - rank(b));
  const raw = phones[0]?.[1] as string | undefined;
  return { email: email?.trim() || undefined, phone: raw ? prettyPhone(raw.trim()) : undefined };
}
const rank = (k: string) => (/mobile|cell/i.test(k) ? 0 : /primary/i.test(k) ? 1 : /home/i.test(k) ? 2 : 3);

/** Field names only (never values), to diagnose a member with no contact details found. */
export const contactFieldNames = (m: AbcMember) => Object.keys(m.personal ?? {}).filter((k) => /mail|phone|mobile|cell|contact/i.test(k));

/**
 * Email and phone for each member, looked up in ABC when the email goes out. Our ABC keys
 * can't read single members (GET /members/{id} is 401), so this reads the member list for
 * everyone added or changed since a day before the earliest sign date and picks ours out.
 * Contact details are never logged or saved. Missing keys or a failed lookup leaves them blank.
 */
export async function contactsFor(
  members: { memberId: string; signDate: string | null }[],
): Promise<Map<string, { email?: string; phone?: string }>> {
  const out = new Map<string, { email?: string; phone?: string }>();
  if (!abcConfigured() || !members.length) return out;
  const wanted = new Set(members.map((m) => m.memberId));
  const days = members.map((m) => m.signDate).filter((d): d is string => !!d).sort();
  const start = new Date(`${days[0] ?? new Date(Date.now() - 7 * 864e5).toISOString().slice(0, 10)}T00:00:00Z`);
  start.setUTCDate(start.getUTCDate() - 1);
  try {
    for (let page = 1; page <= 10 && out.size < wanted.size; page++) {
      const { items, more } = await abcPage<AbcMember>("/members", "members", {
        lastModifiedTimestampRange: `${fmtET(start)},${fmtET(new Date())}`,
        page: String(page),
        size: String(PAGE_SIZE),
      });
      for (const m of items) {
        if (!m.memberId || !wanted.has(m.memberId)) continue;
        const c = contactOf(m);
        if (!c.email && !c.phone) console.log(`[abc] no contact found; personal fields: ${contactFieldNames(m).join(",") || "(none)"}`);
        out.set(m.memberId, c);
      }
      if (!items.length || !more) break;
    }
  } catch (err) {
    console.error("[abc] contact lookup failed", (err as Error).message.slice(0, 160));
  }
  console.log(`[abc] contact lookup: ${out.size} of ${wanted.size} found`);
  return out;
}

/** Members ABC added or changed in the last `hours`, narrowed to Athletics ones who became members on or after `from`. */
export async function recentAthleticsSignups(a: AthleticsSettings, from: string, hours = 36): Promise<NewMember[]> {
  if (!abcConfigured()) return [];
  const end = new Date();
  const start = new Date(end.getTime() - hours * 3600e3);
  const members: AbcMember[] = [];
  for (let page = 1; ; page++) {
    if (page > MAX_PAGES) throw new Error(`ABC returned more than ${MAX_PAGES} pages of recent members; filter not applied?`);
    const { items: batch, more } = await abcPage<AbcMember>("/members", "members", {
      lastModifiedTimestampRange: `${fmtET(start)},${fmtET(end)}`,
      page: String(page),
      size: String(PAGE_SIZE),
    });
    members.push(...batch);
    if (!batch.length || !more) break;
  }
  const out = new Map<string, NewMember>();
  for (const m of members) {
    const type = m.agreement?.membershipType ?? "";
    const signDate = dateOnly(m.agreement?.signDate);
    // A renewal or a new prepaid block moves signDate too; only count people who became members since `from`.
    const since = dateOnly(m.agreement?.sinceDate) ?? signDate;
    if (!m.memberId || !signDate || signDate < from || (since && since < from) || !isAthleticsType(type, a)) continue;
    const name = `${m.personal?.firstName ?? ""} ${m.personal?.lastName ?? ""}`.trim() || "Unknown";
    out.set(m.memberId, { memberId: m.memberId, name, type, signDate, ...contactOf(m) });
  }
  console.log(`[abc] recent members: ${members.length} changed, ${out.size} new Athletics`);
  return [...out.values()];
}
