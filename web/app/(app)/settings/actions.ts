"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requireMenu } from "@/lib/access";
import { store } from "@/lib/store";
import { getSettings } from "@/lib/settings";
import { sendMail } from "@/lib/notify";
import type { AppSettings } from "@/lib/types";

const clean = (v: FormDataEntryValue | null, max = 200) => String(v ?? "").trim().slice(0, max);
const back = (q: string) => redirect(`/settings?${q}`);

async function save(user: { email: string }, change: (s: AppSettings) => AppSettings) {
  const next = change(await getSettings());
  await (await store()).saveSettings({ ...next, updatedAt: new Date().toISOString(), updatedBy: user.email });
  revalidatePath("/", "layout");
}

export async function saveMail(form: FormData) {
  const user = await requireMenu("settings");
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
  const user = await requireMenu("settings");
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
  const user = await requireMenu("settings");
  const types = [...new Set(clean(form.get("types"), 600).split(/[\n,]/).map((t) => t.trim().slice(0, 30)).filter(Boolean))];
  if (!types.length) back("error=" + encodeURIComponent("Keep at least one kind of time off.") + "#time-off");
  const int = (k: string, min: number, max: number, dflt: number) => {
    const n = Math.round(Number(form.get(k)));
    return Number.isFinite(n) ? Math.min(max, Math.max(min, n)) : dflt;
  };
  await save(user, (s) => ({
    ...s,
    timeOff: {
      types,
      maxDays: int("maxDays", 1, 365, s.timeOff.maxDays),
      backdateDays: int("backdateDays", 0, 365, s.timeOff.backdateDays),
      emailManagersOnRequest: form.get("emailManagersOnRequest") === "on",
      emailStaffOnDecision: form.get("emailStaffOnDecision") === "on",
    },
  }));
  back("saved=time-off#time-off");
}
