import "server-only";
import type { Item } from "./types";
import { mailConfig } from "./settings";

/** True when the app can send email (a Gmail on the Settings page, or SMTP_URL). */
export async function mailEnabled(): Promise<boolean> {
  return !!(await mailConfig().catch(() => null));
}

/**
 * Sends one email from the account set on the Settings page. Without one it only logs.
 * Returns true if the email went out. A failed email never throws unless `throwOnError`.
 */
export async function sendMail(
  msg: { to?: string[]; cc?: string[]; bcc?: string[]; subject: string; text: string; html?: string },
  opts: { throwOnError?: boolean } = {},
): Promise<boolean> {
  const cfg = await mailConfig();
  if (!cfg) {
    console.log(`[notify] no sending email set up; would email ${(msg.to ?? []).length + (msg.cc ?? []).length + (msg.bcc ?? []).length} recipient(s): ${msg.subject}`);
    if (opts.throwOnError) throw new Error("No sending email is set up yet. Add one on the Settings page.");
    return false;
  }
  try {
    const nodemailer = await import("nodemailer");
    const transport = nodemailer.createTransport(cfg.transport);
    await transport.sendMail({ from: cfg.from, to: msg.to, cc: msg.cc?.length ? msg.cc : undefined, bcc: msg.bcc, subject: `[Sig Fit] ${msg.subject}`, text: msg.text, html: msg.html });
    return true;
  } catch (err) {
    console.error("[notify] email failed", err);
    if (opts.throwOnError) throw err;
    return false;
  }
}

/** Emails everyone watching a project, except the person who made the change. */
export async function notifyWatchers(item: Item, actorEmail: string, subject: string, body: string) {
  const to = item.watchers.filter((w) => w !== actorEmail);
  if (to.length === 0) return;
  const link = process.env.APP_URL ? `${process.env.APP_URL.replace(/\/$/, "")}/projects/${item.id}` : "";
  const text = `${body}\n\n${link ? `Open it: ${link}\n\n` : ""}You get this because you watch "${item.title}" on Sig Fit Reporting.`;
  await sendMail({ bcc: to, subject, text });
}
