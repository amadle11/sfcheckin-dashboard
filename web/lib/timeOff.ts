import "server-only";
import { store } from "./store";
import type { AppSettings, AppUser, Holiday, StaffMember, TimeOffRequest } from "./types";
import { canSee } from "./access";
import { sendMail } from "./notify";
import { getSettings } from "./settings";

// Time off for floor staff. This replaces the two sheets:
//  - "SF Time-Off Calendar" (what staff see: taken days without names)
//  - "INTERNAL SF Floor Staff Time-Off" (the manager view: names, approvals, totals)

const TZ = "America/New_York";

/** Today as YYYY-MM-DD in the gym's time zone. */
export function today(): string {
  return new Date().toLocaleDateString("en-CA", { timeZone: TZ });
}

const toDate = (ymd: string) => new Date(`${ymd}T12:00:00Z`);
const fromDate = (d: Date) => d.toISOString().slice(0, 10);

export function addDays(ymd: string, n: number): string {
  const d = toDate(ymd);
  d.setUTCDate(d.getUTCDate() + n);
  return fromDate(d);
}

/** Calendar days from start to end, inclusive (the sheet counts weekends too). */
export function dayCount(start: string, end: string): number {
  return Math.round((toDate(end).getTime() - toDate(start).getTime()) / 86_400_000) + 1;
}

export function isYmd(v: string): boolean {
  return /^\d{4}-\d{2}-\d{2}$/.test(v) && !Number.isNaN(toDate(v).getTime()) && fromDate(toDate(v)) === v;
}

export function covers(r: TimeOffRequest, day: string): boolean {
  return r.start <= day && day <= r.end;
}

export function overlaps(r: TimeOffRequest, start: string, end: string): boolean {
  return r.start <= end && start <= r.end;
}

export function fmtDay(ymd: string, opts: Intl.DateTimeFormatOptions = { weekday: "short", month: "short", day: "numeric" }) {
  return toDate(ymd).toLocaleDateString("en-US", { ...opts, timeZone: "UTC" });
}

export function fmtRange(start: string, end: string): string {
  if (start === end) return fmtDay(start);
  const sameYear = start.slice(0, 4) === end.slice(0, 4);
  return `${fmtDay(start, { month: "short", day: "numeric", ...(sameYear ? {} : { year: "numeric" }) })} – ${fmtDay(end, { month: "short", day: "numeric", year: "numeric" })}`;
}

/** "2026-12" → weeks (Monday first, like the sheet), each a list of 7 YYYY-MM-DD days. */
export function monthWeeks(month: string): string[][] {
  const first = `${month}-01`;
  const dow = (toDate(first).getUTCDay() + 6) % 7; // 0 = Monday
  let day = addDays(first, -dow);
  const weeks: string[][] = [];
  do {
    const week: string[] = [];
    for (let i = 0; i < 7; i++) {
      week.push(day);
      day = addDays(day, 1);
    }
    weeks.push(week);
  } while (day.slice(0, 7) === month);
  return weeks;
}

export function shiftMonth(month: string, n: number): string {
  const [y, m] = month.split("-").map(Number);
  const d = new Date(Date.UTC(y, m - 1 + n, 1));
  return d.toISOString().slice(0, 7);
}

export function monthLabel(month: string): string {
  return toDate(`${month}-01`).toLocaleDateString("en-US", { month: "long", year: "numeric", timeZone: "UTC" });
}

export function parseMonth(v: string | undefined): string {
  return v && /^\d{4}-(0[1-9]|1[0-2])$/.test(v) ? v : today().slice(0, 7);
}

// ------------------------------------------------------------------ loading

export interface TimeOffData {
  requests: TimeOffRequest[];
  holidays: Holiday[];
  staff: StaffMember[];
}

export async function loadTimeOff(): Promise<TimeOffData> {
  const s = await store();
  const [requests, staff] = await Promise.all([s.listTimeOff(), s.listStaff()]);
  // Holidays are worked out from the US federal calendar, so every year is always there with
  // nothing to keep up. Only the manager view shows them.
  const y = Number(today().slice(0, 4));
  const holidays = [y - 1, y, y + 1, y + 2].flatMap(usHolidays);
  return {
    requests: requests.sort((a, b) => a.start.localeCompare(b.start) || a.staffName.localeCompare(b.staffName)),
    holidays,
    staff: staff.sort((a, b) => a.name.localeCompare(b.name)),
  };
}

/** Requests that block the calendar: approved, plus pending ones so two people don't ask for the same day blind. */
/**
 * The year the team is planning for: the next one from December on, so 2027 is the
 * main year while 2026 stays one click away.
 */
export function planYear(now = today()): string {
  const y = Number(now.slice(0, 4));
  return String(now.slice(5, 7) === "12" ? y + 1 : y);
}

/** US federal holidays for a year, with the Friday/Monday observed day when one falls on a weekend. */
export function usHolidays(year: number): { date: string; name: string }[] {
  const ymd = (m: number, d: number) => `${year}-${String(m).padStart(2, "0")}-${String(d).padStart(2, "0")}`;
  const dow = (m: number, d: number) => new Date(Date.UTC(year, m - 1, d)).getUTCDay();
  const nth = (m: number, weekday: number, n: number) => 1 + ((weekday - dow(m, 1) + 7) % 7) + (n - 1) * 7;
  const last = (m: number, weekday: number) => {
    const days = new Date(Date.UTC(year, m, 0)).getUTCDate();
    return days - ((dow(m, days) - weekday + 7) % 7);
  };
  const out: { date: string; name: string }[] = [];
  const fixed = (m: number, d: number, name: string) => {
    const w = dow(m, d);
    if (w === 6) out.push({ date: addDays(ymd(m, d), -1), name: `${name} (Observed)` });
    if (w === 0) out.push({ date: addDays(ymd(m, d), 1), name: `${name} (Observed)` });
    out.push({ date: ymd(m, d), name });
  };
  fixed(1, 1, "New Year's Day");
  out.push({ date: ymd(1, nth(1, 1, 3)), name: "Martin Luther King Jr. Day" });
  out.push({ date: ymd(2, nth(2, 1, 3)), name: "Presidents' Day" });
  out.push({ date: ymd(5, last(5, 1)), name: "Memorial Day" });
  fixed(6, 19, "Juneteenth");
  fixed(7, 4, "Independence Day");
  out.push({ date: ymd(9, nth(9, 1, 1)), name: "Labor Day" });
  out.push({ date: ymd(10, nth(10, 1, 2)), name: "Columbus Day" });
  fixed(11, 11, "Veterans Day");
  out.push({ date: ymd(11, nth(11, 4, 4)), name: "Thanksgiving Day" });
  fixed(12, 25, "Christmas Day");
  return out.filter((h) => h.date.startsWith(String(year))).sort((a, b) => a.date.localeCompare(b.date));
}

export const blocking = (r: TimeOffRequest) => r.status === "approved" || r.status === "pending";

export function isMine(user: AppUser, r: TimeOffRequest): boolean {
  if (r.staffEmail && r.staffEmail === user.email) return true;
  return !r.staffEmail && r.staffName.toLowerCase() === user.name.toLowerCase();
}

export function canManageTimeOff(user: AppUser, settings: Pick<AppSettings, "modules">): boolean {
  return canSee(user, "time-off-manage", settings);
}

export interface PersonTotals {
  name: string;
  requests: number;
  days: number;
  byType: Record<string, number>; // approved days per kind of time off
  approved: number;
  rejected: number;
  pending: number;
}

/** The sheet's Summary tab, for one calendar year (by start date). */
export function totalsByPerson(requests: TimeOffRequest[], year: string): PersonTotals[] {
  const map = new Map<string, PersonTotals>();
  for (const r of requests) {
    if (r.status === "cancelled" || r.start.slice(0, 4) !== year) continue;
    const t = map.get(r.staffName) ?? { name: r.staffName, requests: 0, days: 0, byType: {}, approved: 0, rejected: 0, pending: 0 };
    t.requests++;
    if (r.status === "approved") {
      t.approved++;
      t.days += r.days;
      t.byType[r.type] = (t.byType[r.type] ?? 0) + r.days;
    } else if (r.status === "rejected") t.rejected++;
    else t.pending++;
    map.set(r.staffName, t);
  }
  return [...map.values()].sort((a, b) => b.days - a.days || a.name.localeCompare(b.name));
}

// ------------------------------------------------------------------ email

const appLink = (path: string) => (process.env.APP_URL ? `${process.env.APP_URL.replace(/\/$/, "")}${path}` : "");

/** Tells the managers a new request is waiting. */
export async function notifyManagers(r: TimeOffRequest) {
  const settings = await getSettings();
  if (!settings.timeOff.emailManagersOnRequest) return;
  const users = await (await store()).listUsers();
  const to = users.filter((u) => u.active && u.email !== r.submittedBy && canManageTimeOff(u, settings)).map((u) => u.email);
  if (!to.length) return;
  const link = appLink("/time-off/manage");
  await sendMail({
    bcc: to,
    subject: `Time-off request: ${r.staffName}, ${fmtRange(r.start, r.end)}`,
    text: `${r.staffName} asked for ${r.type} on ${fmtRange(r.start, r.end)} (${r.days} day${r.days === 1 ? "" : "s"}).${r.note ? `\n\nNote: ${r.note}` : ""}\n\n${link ? `Approve or reject it: ${link}` : "Approve or reject it in Floor Staff › Manage."}`,
  });
}

/** Everyone active who can manage time off (admins included). */
export async function timeOffManagerEmails(settings?: AppSettings): Promise<string[]> {
  const st = settings ?? (await getSettings());
  const users = await (await store()).listUsers();
  return users.filter((u) => u.active && canManageTimeOff(u, st)).map((u) => u.email);
}

/**
 * Tells the person their request was approved or not, copying the managers like the old
 * sheet's "Send Notifications" did. Returns true if an email went out.
 */
export async function notifyRequester(r: TimeOffRequest): Promise<boolean> {
  if (!r.staffEmail || (r.status !== "approved" && r.status !== "rejected")) return false;
  const settings = await getSettings();
  const t = settings.timeOff;
  if (!t.emailStaffOnDecision) return false;
  const cc = new Set<string>(t.decisionCc ?? []);
  if (t.ccManagersOnDecision !== false) for (const e of await timeOffManagerEmails(settings)) cc.add(e);
  cc.delete(r.staffEmail);
  const approved = r.status === "approved";
  const first = r.staffName.split(" ")[0];
  const signer = r.decidedBy?.split(" ")[0];
  const when = fmtRange(r.start, r.end);
  const link = appLink("/time-off");
  const lines = [
    `Hi ${first},`,
    `Your ${r.type} request for ${when} (${r.days} day${r.days === 1 ? "" : "s"}) has been ${approved ? "approved" : "rejected"}.`,
    ...(r.decisionNote ? [r.decisionNote] : []),
    ...(!approved ? [`If you have any questions, please reach out to ${signer ?? "your manager"}.`] : []),
    ...(link ? [`See the calendar: ${link}`] : []),
    `Thank you,${signer ? `\n${signer}` : ""}`,
  ];
  return sendMail({
    to: [r.staffEmail],
    cc: [...cc],
    subject: `Time off ${approved ? "approved" : "not approved"}: ${when}`,
    text: lines.join("\n\n"),
  });
}
