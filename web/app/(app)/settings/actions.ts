"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requirePage } from "@/lib/access";
import { store } from "@/lib/store";
import { getSettings, patchTimeOffSettings } from "@/lib/settings";
import { sendMail } from "@/lib/notify";
import type { AppSettings } from "@/lib/types";
import { MODULES_REV, TOGGLEABLE } from "@/lib/pages";
import { randomBytes } from "crypto";
import { sendWeeklyReport } from "@/lib/timeOffReport";
import { syncFromSheet } from "@/lib/timeOffSheetSync";
import { sendNewMemberAlerts, sendSampleAlert, todayET } from "@/lib/athleticsAlerts";

const clean = (v: FormDataEntryValue | null, max = 200) => String(v ?? "").trim().slice(0, max);
const back = (q: string) => redirect(`/settings?${q}`);

async function save(user: { email: string }, change: (s: AppSettings) => AppSettings) {
  const next = change(await getSettings());
  await (await store()).saveSettings({ ...next, updatedAt: new Date().toISOString(), updatedBy: user.email });
  revalidatePath("/", "layout");
}

export async function saveMail(form: FormData) {
  const user = await requirePage("settings");
  const gmail = clean(form.get("gmail"), 120).toLowerCase();
  if (gmail && !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(gmail)) back("error=" + encodeURIComponent("That email doesn't look right."));
  const password = clean(form.get("appPassword"), 64);
  const fromName = clean(form.get("fromName"), 60) || "Signature Fitness";
  await save(user, (s) => ({
    ...s,
    mail: {
      gmail: gmail || undefined,
      // A blank box keeps the saved password; "Remove" clears it.
      appPassword: form.get("clearPassword") ? undefined : password || (gmail === s.mail.gmail ? s.mail.appPassword : undefined),
      fromName,
    },
  }));
  back("saved=mail#email");
}

export async function sendTest() {
  const user = await requirePage("settings");
  try {
    await sendMail(
      { to: [user.email], subject: "Test email", text: "This is a test from the Signature Fitness app. Email is working." },
      { throwOnError: true },
    );
  } catch (err) {
    const msg = (err as Error).message || "";
    back("error=" + encodeURIComponent(/auth|535|Username and Password/i.test(msg)
      ? "Gmail turned down the sign-in. Check the address and make a new app password."
      : `The test email didn't send: ${msg.slice(0, 160)}`) + "#email");
  }
  back(`tested=${encodeURIComponent(user.email)}#email`);
}

export async function saveTimeOffSettings(form: FormData) {
  const user = await requirePage("settings");
  const types = [...new Set(clean(form.get("types"), 600).split(/[\n,]/).map((t) => t.trim().slice(0, 30)).filter(Boolean))];
  if (!types.length) back("error=" + encodeURIComponent("Keep at least one kind of time off.") + "#time-off");
  const int = (k: string, min: number, max: number, dflt: number) => {
    const n = Math.round(Number(form.get(k)));
    return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : dflt;
  };
  // Accept a full sheet link or just its id.
  const sheetRaw = clean(form.get("sheetSyncId"), 300);
  const sheetId = (/\/d\/([A-Za-z0-9_-]{20,})/.exec(sheetRaw)?.[1] ?? sheetRaw).replace(/[^A-Za-z0-9_-]/g, "");
  const decisionCc = emailList(form.get("decisionCc"));
  const reportTo = emailList(form.get("weeklyReportTo"));
  const bad = [...decisionCc, ...reportTo].find((e) => !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(e));
  if (bad) back("error=" + encodeURIComponent(`"${bad}" doesn't look like an email.`) + "#time-off");
  await save(user, (s) => ({
    ...s,
    timeOff: {
      ...s.timeOff,
      types,
      maxDays: int("maxDays", 1, 365, s.timeOff.maxDays),
      backdateDays: int("backdateDays", 0, 365, s.timeOff.backdateDays),
      emailManagersOnRequest: form.get("emailManagersOnRequest") === "on",
      emailStaffOnDecision: form.get("emailStaffOnDecision") === "on",
      ccManagersOnDecision: form.get("ccManagersOnDecision") === "on",
      decisionCc: decisionCc.slice(0, 20),
      weeklyReport: form.get("weeklyReport") === "on",
      weeklyReportDay: int("weeklyReportDay", 0, 6, s.timeOff.weeklyReportDay ?? 1),
      weeklyReportHour: int("weeklyReportHour", 0, 23, s.timeOff.weeklyReportHour ?? 7),
      weeklyReportTo: reportTo.slice(0, 20),
      sheetSync: form.get("sheetSync") === "on",
      sheetSyncId: sheetId || s.timeOff.sheetSyncId,
      sheetSyncStopped: form.get("sheetSync") === "on" ? undefined : s.timeOff.sheetSyncStopped,
    },
  }));
  back("saved=time-off#time-off");
}

const emailList = (v: FormDataEntryValue | null) =>
  [...new Set(clean(v, 2000).toLowerCase().split(/[\s,;]+/).filter(Boolean))];

/** Copies the old time-off sheet right now (whether or not the hourly copy is on). */
export async function syncSheetNow() {
  await requirePage("settings");
  let line: string;
  try {
    const r = await syncFromSheet();
    line = `${r.added} new, ${r.updated} changed, ${r.removed} removed`;
    await patchTimeOffSettings({ sheetSyncedAt: new Date().toISOString(), sheetSyncResult: line });
  } catch (err) {
    back("error=" + encodeURIComponent((err as Error).message.slice(0, 200)) + "#time-off");
  }
  revalidatePath("/time-off");
  revalidatePath("/time-off/manage");
  back("saved=time-off#time-off");
}

/** Sends the weekly time-off report to the person pressing the button, right now. */
export async function sendSampleTimeOffReport() {
  const user = await requirePage("settings");
  const sent = await sendWeeklyReport([user.email]);
  back((sent ? `tested=${encodeURIComponent(user.email)}` : "error=" + encodeURIComponent("The report didn't send. Check the sending email above.")) + "#time-off");
}

export async function saveAthleticsSettings(form: FormData) {
  const user = await requirePage("settings");
  const emails = emailList(form.get("alertEmails"));
  const cc = emailList(form.get("alertCc")).filter((e) => !emails.includes(e));
  const bad = [...emails, ...cc].find((e) => !/^[^@\s]+@[^@\s]+\.[^@\s]+$/.test(e));
  if (bad) back("error=" + encodeURIComponent(`"${bad}" doesn't look like an email.`) + "#athletics");
  const types = form.getAll("membershipTypes").map((t) => String(t).slice(0, 120)).filter(Boolean);
  const words = [...new Set(clean(form.get("nameContains"), 300).split(/[\n,]/).map((w) => w.trim().slice(0, 40)).filter(Boolean))];
  const alertsOn = form.get("alertsOn") === "on";
  await save(user, (s) => ({
    ...s,
    athletics: {
      // The picker only lists types ABC has today; keep any saved ones it couldn't show.
      membershipTypes: [...new Set([...types, ...form.getAll("keepTypes").map(String)])].slice(0, 100),
      nameContains: words,
      alertsOn,
      alertEmails: emails.slice(0, 30),
      alertCc: cc.slice(0, 30),
      // Turning emails on starts from today, so nobody gets a flood of everyone who ever joined.
      alertsFrom: alertsOn ? (s.athletics.alertsOn && s.athletics.alertsFrom ? s.athletics.alertsFrom : todayET()) : undefined,
    },
  }));
  back("saved=athletics#athletics");
}

export async function runAthleticsAlerts() {
  await requirePage("settings");
  let msg: string;
  try {
    const run = await sendNewMemberAlerts();
    msg = run.skipped ?? (run.sent ? `Emailed about ${run.sent} new member${run.sent === 1 ? "" : "s"}: ${run.names.join(", ")}.` : "No new Athletics members since the last email.");
  } catch (err) {
    console.error("[athletics] manual alert run failed", err);
    msg = "Couldn't check ABC data just now. Try again in a minute.";
  }
  back("ran=" + encodeURIComponent(msg) + "#athletics");
}

export async function sendAthleticsSample() {
  const user = await requirePage("settings");
  let msg: string;
  try {
    msg = await sendSampleAlert(user.email);
  } catch (err) {
    console.error("[athletics] sample failed", err);
    msg = "Couldn't send the sample just now. Try again in a minute.";
  }
  back("ran=" + encodeURIComponent(msg) + "#athletics");
}

export async function makeJobKey() {
  const user = await requirePage("settings");
  await save(user, (s) => ({ ...s, jobKey: randomBytes(24).toString("base64url") }));
  back("saved=jobs#jobs");
}

/** Switch whole pages on or off. Off means hidden from the menu and 404 for everyone. */
export async function saveModules(form: FormData) {
  const user = await requirePage("settings");
  const on = new Set(form.getAll("on").map(String));
  const modules: Record<string, boolean> = {};
  for (const p of TOGGLEABLE) modules[p.key] = on.has(p.key);
  await save(user, (s) => ({ ...s, modules, modulesRev: MODULES_REV }));
  back("saved=modules#modules");
}
