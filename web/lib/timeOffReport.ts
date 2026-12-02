import "server-only";
import { store } from "./store";
import { getSettings } from "./settings";
import { sendMail } from "./notify";
import { fmtRange, loadTimeOff, timeOffManagerEmails, today, totalsByPerson } from "./timeOff";
import type { AppSettings } from "./types";

// The weekly time-off email (was the sheet's "Weekly Time-Off Report" Apps Script):
// open requests, totals per person, approved/denied counts and upcoming approved time off.

const TZ = "America/New_York";
const esc = (s: string) => s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);
const appLink = (path: string) => (process.env.APP_URL ? `${process.env.APP_URL.replace(/\/$/, "")}${path}` : "");

export const DAY_NAMES = ["Sunday", "Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday"];

/** Day of week (0 = Sunday) and hour in the gym's time zone. */
function nowET(): { day: number; hour: number } {
  const parts = new Intl.DateTimeFormat("en-US", { timeZone: TZ, weekday: "short", hour: "numeric", hourCycle: "h23" }).formatToParts(new Date());
  const wd = parts.find((p) => p.type === "weekday")!.value;
  return { day: ["Sun", "Mon", "Tue", "Wed", "Thu", "Fri", "Sat"].indexOf(wd), hour: Number(parts.find((p) => p.type === "hour")!.value) };
}

export async function weeklyReportRecipients(settings: AppSettings): Promise<string[]> {
  const to = settings.timeOff.weeklyReportTo ?? [];
  return to.length ? to : timeOffManagerEmails(settings);
}

function table(title: string, head: string[], rows: (string | number)[][], empty: string) {
  const th = head.map((h, i) => `<th style="text-align:${i ? "right" : "left"};padding:6px 8px;border-bottom:2px solid #111;font-size:12px;letter-spacing:.04em;text-transform:uppercase">${esc(h)}</th>`).join("");
  const body = rows.length
    ? rows.map((r) => `<tr>${r.map((c, i) => `<td style="text-align:${i ? "right" : "left"};padding:6px 8px;border-bottom:1px solid #eee">${esc(String(c))}</td>`).join("")}</tr>`).join("")
    : `<tr><td colspan="${head.length}" style="padding:8px;color:#8E8F90">${esc(empty)}</td></tr>`;
  return `<h2 style="font-size:16px;margin:26px 0 8px">${esc(title)}</h2><table style="border-collapse:collapse;width:100%;font-size:14px"><thead><tr>${th}</tr></thead><tbody>${body}</tbody></table>`;
}

/** Builds and sends the report. Returns how many people it went to. */
export async function sendWeeklyReport(to: string[]): Promise<number> {
  if (!to.length) return 0;
  const settings = await getSettings();
  const { requests } = await loadTimeOff();
  const now = today();
  const year = now.slice(0, 4);
  const types = settings.timeOff.types;
  const open = requests.filter((r) => r.status === "pending").sort((a, b) => a.start.localeCompare(b.start));
  const totals = totalsByPerson(requests, year);
  const upcoming = requests.filter((r) => r.status === "approved" && r.end >= now).sort((a, b) => a.start.localeCompare(b.start));
  const link = appLink("/time-off/manage");

  const html = `<div style="font-family:Roboto,Helvetica,Arial,sans-serif;max-width:680px;margin:0 auto;padding:28px 24px;background:#fff;color:#111">
  <div style="border-top:6px solid #ED1B2F;padding-top:18px;font-weight:700;letter-spacing:.12em;font-size:13px">SIGNATURE FITNESS</div>
  <h1 style="font-size:22px;margin:18px 0 4px">Weekly time-off report</h1>
  <div style="color:#8E8F90;font-size:13px">${esc(new Date().toLocaleDateString("en-US", { timeZone: TZ, weekday: "long", month: "long", day: "numeric", year: "numeric" }))}</div>
  <div style="margin:22px 0 6px;padding:16px 18px;background:${open.length ? "#ED1B2F" : "#f4f4f5"};color:${open.length ? "#fff" : "#111"};border-radius:8px">
    <div style="font-size:12px;letter-spacing:.08em;text-transform:uppercase">Open requests</div>
    <div style="font-size:34px;font-weight:700;line-height:1.1">${open.length}</div>
    ${open.map((r) => `<div style="font-size:13px;margin-top:4px">${esc(r.staffName)} · ${esc(r.type)} · ${esc(fmtRange(r.start, r.end))}</div>`).join("")}
  </div>
  ${link ? `<a href="${esc(link)}" style="display:inline-block;margin-top:10px;background:#111;color:#fff;text-decoration:none;font-weight:700;padding:10px 18px;border-radius:6px;font-size:13px">OPEN TIME OFF</a>` : ""}
  ${table(`Total requests, ${year}`, ["Name", "Days off", ...types], totals.map((t) => [t.name, t.days, ...types.map((ty) => t.byType[ty] ?? 0)]), "No time off yet this year.")}
  ${table(`Approved / denied, ${year}`, ["Name", "Approved", "Denied"], totals.map((t) => [t.name, t.approved, t.rejected]), "No decisions yet this year.")}
  ${table("Upcoming approved time off", ["Name", "Type", "Dates", "Days"], upcoming.map((r) => [r.staffName, r.type, fmtRange(r.start, r.end), r.days]), "Nothing booked.")}
  <p style="color:#8E8F90;font-size:12px;margin-top:26px">Sent every ${DAY_NAMES[settings.timeOff.weeklyReportDay ?? 1]}. Change who gets it on Settings › Time off.</p>
</div>`;

  const text = [
    `Weekly time-off report`,
    `Open requests: ${open.length}`,
    ...open.map((r) => `- ${r.staffName}, ${r.type}, ${fmtRange(r.start, r.end)}`),
    ``,
    `Upcoming approved time off:`,
    ...(upcoming.length ? upcoming.map((r) => `- ${r.staffName}, ${r.type}, ${fmtRange(r.start, r.end)} (${r.days})`) : ["- Nothing booked."]),
    ``,
    link ? `Open Time Off: ${link}` : "",
  ].join("\n");

  const ok = await sendMail({ to, subject: `Weekly time-off report: ${open.length} open request${open.length === 1 ? "" : "s"}`, text, html });
  return ok ? to.length : 0;
}

/**
 * Called hourly by the scheduled job. Sends the report once, on the set day, at or after
 * the set hour (gym time). Returns what happened.
 */
export async function runWeeklyReportIfDue(): Promise<{ sent: number; reason?: string }> {
  const settings = await getSettings();
  const t = settings.timeOff;
  if (t.weeklyReport === false) return { sent: 0, reason: "off" };
  const { day, hour } = nowET();
  const date = today();
  if (day !== (t.weeklyReportDay ?? 1) || hour < (t.weeklyReportHour ?? 7)) return { sent: 0, reason: "not-due" };
  if (t.weeklyReportSentOn === date) return { sent: 0, reason: "already-sent" };
  const to = await weeklyReportRecipients(settings);
  const sent = await sendWeeklyReport(to);
  if (sent) {
    const s = await store();
    const fresh = await getSettings();
    await s.saveSettings({ ...fresh, timeOff: { ...fresh.timeOff, weeklyReportSentOn: date } });
  }
  return { sent, reason: sent ? undefined : "no-recipients-or-mail" };
}
