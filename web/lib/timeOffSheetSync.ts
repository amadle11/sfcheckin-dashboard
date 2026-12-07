import "server-only";
import { GoogleAuth } from "google-auth-library";
import { newId, store } from "./store";
import { getSettings, patchTimeOffSettings } from "./settings";
import { dayCount, isYmd } from "./timeOff";
import type { AppSettings, TimeOffRequest } from "./types";

// Until the team switches over, the old "INTERNAL SF Floor Staff Time-Off" sheet is still
// where requests land. This copies it into the app (requests, holidays, roster) every time
// the hourly job runs. It never touches requests made in the app, and a sheet request that
// a manager already decided in the app keeps the app's decision. It turns itself off the
// first time someone enters time off in the app (see stopSheetSync).

const RANGES = ["'Form Responses 1'!A:J", "Holidays!A:B", "Resources!A:C"];

/** "12/3/2026" or "03/13/2026" → "2026-12-03". */
function ymd(v: string): string | null {
  const m = /^(\d{1,2})\/(\d{1,2})\/(\d{2}|\d{4})$/.exec(v.trim());
  if (!m) return null;
  const year = m[3].length === 2 ? `20${m[3]}` : m[3];
  const out = `${year}-${m[1].padStart(2, "0")}-${m[2].padStart(2, "0")}`;
  return isYmd(out) ? out : null;
}

/** "12/3/2026 7:08:50" → "2026-12-03T07:08:50" (gym time). */
function stamp(v: string): string | null {
  const [d, t] = v.trim().split(/\s+/);
  const day = d ? ymd(d) : null;
  if (!day) return null;
  const [h = "0", mi = "0", se = "0"] = (t ?? "").split(":");
  return `${day}T${h.padStart(2, "0")}:${mi.padStart(2, "0")}:${se.padStart(2, "0")}`;
}

const statusOf = (v: string): TimeOffRequest["status"] =>
  /^approve/i.test(v) ? "approved" : /^reject|^den/i.test(v) ? "rejected" : "pending";

const keyOf = (name: string, start: string, end: string) => `${name.trim().toLowerCase()}|${start}|${end}`;

/** True when a manager changed this request in the app, so the sheet no longer gets a say. */
const decidedInApp = (r: TimeOffRequest) => !!r.decidedBy && r.decidedBy !== "Sheet";

async function readSheet(id: string): Promise<string[][][]> {
  const auth = new GoogleAuth({ scopes: ["https://www.googleapis.com/auth/spreadsheets.readonly"] });
  const client = await auth.getClient();
  const params = new URLSearchParams({ valueRenderOption: "FORMATTED_VALUE" });
  for (const r of RANGES) params.append("ranges", r);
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

export interface SheetSyncResult {
  added: number;
  updated: number;
  removed: number;
  holidays: number;
  people: number;
}

/** Copies the sheet into the app once. Safe to run again and again. */
export async function syncFromSheet(settings?: AppSettings): Promise<SheetSyncResult> {
  const st = settings ?? (await getSettings());
  const id = st.timeOff.sheetSyncId?.trim();
  if (!id) throw new Error("No sheet is set on Settings › Time off.");
  const [responses, holidayRows, resourceRows] = await readSheet(id);
  const s = await store();

  // Roster first, so new requests can pick up emails. Only fills gaps; edits in the app win.
  const roster = await s.listStaff();
  const removedNames = new Set(st.timeOff.removedStaff ?? []);
  let people = 0;
  for (const row of resourceRows.slice(1)) {
    const name = (row[0] ?? "").trim();
    if (!name || removedNames.has(name.toLowerCase())) continue;
    const email = (row[2] ?? "").trim().toLowerCase() || undefined;
    const phone = (row[1] ?? "").trim() || undefined;
    const existing = roster.find((m) => m.name.toLowerCase() === name.toLowerCase());
    if (existing && (existing.email || !email) && (existing.phone || !phone)) continue;
    await s.saveStaff({ id: existing?.id ?? newId(), name: existing?.name ?? name, email: existing?.email ?? email, phone: existing?.phone ?? phone, active: existing?.active ?? true });
    people++;
  }
  const emailByName = new Map((await s.listStaff()).filter((m) => m.email).map((m) => [m.name.toLowerCase(), m.email!]));

  // Requests.
  const all = await s.listTimeOff();
  const fromSheet = new Map(all.filter((r) => r.source === "sheet").map((r) => [keyOf(r.staffName, r.start, r.end), r]));
  const inApp = new Set(all.filter((r) => r.source === "app").map((r) => keyOf(r.staffName, r.start, r.end)));
  const header = (responses[0] ?? []).map((h) => h.trim().toLowerCase());
  const col = (name: string, fallback: number) => (header.indexOf(name) >= 0 ? header.indexOf(name) : fallback);
  const c = { at: col("timestamp", 0), name: col("name", 1), type: col("request type", 2), start: col("start date", 3), end: col("end date", 4), status: col("status", 6), email: col("email", 7), sentAt: col("confirmation", 9) };

  const seen = new Set<string>();
  let added = 0;
  let updated = 0;
  for (const row of responses.slice(1)) {
    const name = (row[c.name] ?? "").trim();
    const start = ymd(row[c.start] ?? "");
    const end = ymd(row[c.end] ?? "") ?? start;
    if (!name || !start || !end || end < start) continue;
    const key = keyOf(name, start, end);
    if (seen.has(key)) continue;
    seen.add(key);
    if (inApp.has(key)) continue; // already entered in the app; don't double it
    const status = statusOf(row[c.status] ?? "");
    const type = (row[c.type] ?? "").trim() || "PTO";
    const email = (row[c.email] ?? "").trim().toLowerCase() || emailByName.get(name.toLowerCase());
    const notifiedAt = stamp(row[c.sentAt] ?? "") ?? undefined;
    const existing = fromSheet.get(key);
    if (existing) {
      if (decidedInApp(existing) || existing.status === "cancelled") continue;
      const notified = existing.notifiedAt ?? notifiedAt; // keep the first time we heard it was sent
      if (existing.status === status && existing.type === type && existing.staffEmail === email && existing.notifiedAt === notified) continue;
      await s.saveTimeOff({ ...existing, status, type, staffEmail: email, notifiedAt: notified, decidedBy: status === "pending" ? undefined : "Sheet" });
      updated++;
    } else {
      await s.saveTimeOff({
        id: newId(),
        staffName: name,
        staffEmail: email,
        type,
        start,
        end,
        days: dayCount(start, end),
        status,
        submittedAt: stamp(row[c.at] ?? "") ?? new Date().toISOString(),
        submittedBy: "sheet",
        decidedBy: status === "pending" ? undefined : "Sheet",
        notifiedAt,
        source: "sheet",
      });
      added++;
    }
  }

  // Rows deleted from the sheet go away here too, unless a manager already acted on them in the app.
  let removed = 0;
  for (const [key, r] of fromSheet) {
    if (seen.has(key) || decidedInApp(r)) continue;
    await s.deleteTimeOff(r.id);
    removed++;
  }

  // Holidays: add or rename; never deletes ones added in the app.
  const holidaysNow = new Map((await s.listHolidays()).map((h) => [h.date, h.name]));
  let holidays = 0;
  for (const row of holidayRows.slice(1)) {
    const date = ymd(row[0] ?? "");
    const name = (row[1] ?? "").replace(/^HOLIDAY:\s*/i, "").trim();
    if (!date || !name || holidaysNow.get(date) === name) continue;
    await s.saveHoliday({ date, name });
    holidays++;
  }

  return { added, updated, removed, holidays, people };
}

const describe = (r: SheetSyncResult) => {
  const parts = [
    r.added && `${r.added} new`,
    r.updated && `${r.updated} changed`,
    r.removed && `${r.removed} removed`,
    r.holidays && `${r.holidays} holiday${r.holidays === 1 ? "" : "s"}`,
    r.people && `${r.people} ${r.people === 1 ? "person" : "people"}`,
  ].filter(Boolean);
  return parts.length ? parts.join(", ") : "No changes";
};

/** Runs the sync if it's on, and notes the outcome on Settings. Never throws. */
export async function runSheetSyncIfOn(): Promise<string> {
  const settings = await getSettings();
  if (settings.timeOff.sheetSync === false) return "off";
  let line: string;
  try {
    line = describe(await syncFromSheet(settings));
  } catch (err) {
    line = `Failed: ${(err as Error).message}`.slice(0, 240);
    console.error("[time-off] sheet sync failed", err);
  }
  await patchTimeOffSettings({ sheetSyncedAt: new Date().toISOString(), sheetSyncResult: line });
  return line;
}

/** The team started using the app: stop copying from the sheet so the two never fight. */
export async function stopSheetSync(reason: string) {
  const saved = (await (await store()).getSettings())?.timeOff;
  if (saved?.sheetSync === false) return;
  await patchTimeOffSettings({ sheetSync: false, sheetSyncStopped: `${reason} (${new Date().toISOString().slice(0, 10)})` });
}
