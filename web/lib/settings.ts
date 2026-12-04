import "server-only";
import { cache } from "react";
import { store } from "./store";
import { DEFAULT_SETTINGS, type AppSettings } from "./types";

/** The app's settings, with defaults filled in for anything not saved yet. Read once per request. */
export const getSettings = cache(async (): Promise<AppSettings> => {
  const saved = (await (await store()).getSettings()) ?? {};
  return {
    ...saved,
    mail: { ...DEFAULT_SETTINGS.mail, ...saved.mail },
    timeOff: {
      ...DEFAULT_SETTINGS.timeOff,
      ...saved.timeOff,
      types: saved.timeOff?.types?.length ? saved.timeOff.types : DEFAULT_SETTINGS.timeOff.types,
    },
    athletics: { ...DEFAULT_SETTINGS.athletics, ...saved.athletics },
  };
});

/**
 * Changes a few time-off settings without clobbering anything else. Reads the stored copy,
 * not the per-request cache, so two changes in one request don't undo each other.
 */
export async function patchTimeOffSettings(patch: Partial<AppSettings["timeOff"]>) {
  const s = await store();
  const saved = (await s.getSettings()) ?? {};
  const timeOff = { ...DEFAULT_SETTINGS.timeOff, ...saved.timeOff, ...patch };
  await s.saveSettings({ ...DEFAULT_SETTINGS, ...saved, timeOff } as AppSettings);
}

export interface MailConfig {
  transport: string; // an SMTP URL nodemailer understands
  from: string;
  source: "settings" | "env";
}

/**
 * Where email goes out from: the Gmail saved on the Settings page, or else SMTP_URL from
 * the server environment. Null when neither is set, and then the app skips email.
 */
export async function mailConfig(): Promise<MailConfig | null> {
  const { mail } = await getSettings();
  if (mail.gmail && mail.appPassword) {
    const user = encodeURIComponent(mail.gmail);
    const pass = encodeURIComponent(mail.appPassword.replace(/\s+/g, ""));
    return { transport: `smtps://${user}:${pass}@smtp.gmail.com:465`, from: `${mail.fromName} <${mail.gmail}>`, source: "settings" };
  }
  if (process.env.SMTP_URL) {
    return { transport: process.env.SMTP_URL, from: process.env.MAIL_FROM || `${mail.fromName} <no-reply@localhost>`, source: "env" };
  }
  return null;
}
