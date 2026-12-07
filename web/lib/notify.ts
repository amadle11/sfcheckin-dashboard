import "server-only";
import type { Item } from "./types";
import { mailConfig } from "./settings";
import { devMailTo, isDev } from "./env";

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
  opts: { throwOnError?: boolean; devPassThrough?: boolean } = {},
): Promise<boolean> {
  // Dev copy: nothing reaches staff or Pablo. Each email goes to the admins instead, with
  // the people it would have gone to at the top. Sign-in links still go to whoever asked.
  if (isDev() && !opts.devPassThrough) {
    const would = [...(msg.to ?? []), ...(msg.cc ?? []), ...(msg.bcc ?? [])];
    const admins = devMailTo();
    if (admins.length === 0) {
      console.log(`[notify] dev: no admins to send to; skipped "${msg.subject}" for ${would.length} recipient(s)`);
      return false;
    }
    const note = `DEV TEST. In the live app this would go to: ${would.join(", ") || "nobody"}`;
    msg = {
      to: admins,
      subject: `[DEV] ${msg.subject}`,
      text: `${note}\n\n${msg.text}`,
      html: msg.html ? `<p style="font-family:Arial,sans-serif;background:#FFF4D6;padding:10px 12px;border-radius:6px;font-size:13px">${note.replace(/[&<>]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;" })[c]!)}</p>${msg.html}` : undefined,
    };
  }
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
