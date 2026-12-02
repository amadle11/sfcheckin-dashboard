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

interface AbcMember {
  memberId?: string;
  personal?: { firstName?: string; lastName?: string };
  agreement?: { membershipType?: string; signDate?: string };
}

/** Members ABC added or changed in the last `hours`, narrowed to Athletics ones who signed on or after `from`. */
export async function recentAthleticsSignups(a: AthleticsSettings, from: string, hours = 36): Promise<NewMember[]> {
  if (!abcConfigured()) return [];
  const end = new Date();
  const start = new Date(end.getTime() - hours * 3600e3);
  const headers = {
    Accept: "application/json;charset=UTF-8",
    app_id: process.env.ABC_APP_ID!,
    app_key: process.env.ABC_APP_KEY!,
    clubNumber: CLUB,
  };
  const members: AbcMember[] = [];
  for (let page = 1; ; page++) {
    if (page > MAX_PAGES) throw new Error(`ABC returned more than ${MAX_PAGES} pages of recent members; filter not applied?`);
    const qs = new URLSearchParams({
      lastModifiedTimestampRange: `${fmtET(start)},${fmtET(end)}`,
      page: String(page),
      size: String(PAGE_SIZE),
    });
    const res = await fetch(`https://api.abcfinancial.com/rest/${CLUB}/members?${qs}`, { headers, cache: "no-store" });
    if (!res.ok) throw new Error(`ABC /members returned ${res.status}: ${(await res.text()).slice(0, 200)}`);
    const data = (await res.json()) as { members?: AbcMember[]; status?: { nextPage?: unknown } };
    const batch = data.members ?? [];
    members.push(...batch);
    if (!batch.length || !data.status?.nextPage) break;
  }
  const out = new Map<string, NewMember>();
  for (const m of members) {
    const type = m.agreement?.membershipType ?? "";
    const signDate = dateOnly(m.agreement?.signDate);
    if (!m.memberId || !signDate || signDate < from || !isAthleticsType(type, a)) continue;
    const name = `${m.personal?.firstName ?? ""} ${m.personal?.lastName ?? ""}`.trim() || "Unknown";
    out.set(m.memberId, { memberId: m.memberId, name, type, signDate });
  }
  console.log(`[abc] recent members: ${members.length} changed, ${out.size} new Athletics`);
  return [...out.values()];
}
