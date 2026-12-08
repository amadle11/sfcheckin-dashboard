import "server-only";
import { getSettings } from "./settings";
import { store } from "./store";
import { sendMail } from "./notify";
import { canSee } from "./access";
import { contactsFor, recentAthleticsSignups } from "./abc";
import { athleticsJoinedSince, isConfigured, type NewMember } from "./athletics";

// Emails the people on Settings › Athletics when someone new joins an Athletics membership.
// Google Cloud Scheduler calls this every hour (and the ABC import after it runs); admins can also
// run it from Settings. Renewals are listed separately from new members. Each agreement is emailed about once.

const esc = (s: string) => s.replace(/[&<>"]/g, (c) => ({ "&": "&amp;", "<": "&lt;", ">": "&gt;", '"': "&quot;" })[c]!);
const fmtDay = (d: string | null) =>
  d ? new Date(d + "T12:00:00").toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric" }) : "";

export const todayET = () => new Date().toLocaleDateString("en-CA", { timeZone: "America/New_York" });

export interface AlertRun {
  sent: number;
  skipped?: string; // why nothing was checked
  names: string[];
}

export async function sendNewMemberAlerts(baseUrl?: string): Promise<AlertRun> {
  const { athletics: a } = await getSettings();
  if (!a.alertsOn) return { sent: 0, names: [], skipped: "New-member emails are turned off." };
  if (!a.alertEmails.length) return { sent: 0, names: [], skipped: "Nobody is on the email list yet." };
  if (!isConfigured(a)) return { sent: 0, names: [], skipped: "No memberships are marked as Athletics yet." };

  const s = await store();
  const from = a.alertsFrom || todayET();
  // BigQuery has everyone the import has loaded; ABC directly catches signups since the last import.
  const [fromBq, fromAbc, done] = await Promise.all([
    athleticsJoinedSince(a, from),
    recentAthleticsSignups(a, from).catch((err) => { console.error("[athletics] ABC check failed", err); return []; }),
    s.listMemberAlerts(),
  ]);
  // One email per agreement: a member who renews later gets a renewal email, but never the same one twice.
  const key = (m: { memberId: string; signDate: string | null }) => `${m.memberId}|${m.signDate ?? ""}`;
  const already = new Set(done.map(key));
  const joined = new Map([...fromBq, ...fromAbc].map((m) => [m.memberId, m]));
  const fresh = [...joined.values()].filter((m) => !already.has(key(m)))
    .sort((x, y) => (x.signDate ?? "").localeCompare(y.signDate ?? "") || x.name.localeCompare(y.name));
  if (!fresh.length) return { sent: 0, names: [] };

  const cc = (a.alertCc ?? []).filter((e) => !a.alertEmails.includes(e));
  const msg = await buildMessage(fresh, [...a.alertEmails, ...cc], baseUrl);
  const ok = await sendMail({ ...msg, to: a.alertEmails, cc });
  if (!ok) return { sent: 0, names: [], skipped: "The email didn't send. Check Email on Settings." };

  const sentAt = new Date().toISOString();
  await Promise.all(fresh.map((m) => s.saveMemberAlert({ memberId: m.memberId, signDate: m.signDate, sentAt, sentTo: [...a.alertEmails, ...cc] })));
  return { sent: fresh.length, names: fresh.map((m) => m.name) };
}

/** The email as the people on the list get it. Links to the app only if every one of them can open the Athletics page. */
async function buildMessage(members: NewMember[], recipients: string[], baseUrl?: string) {
  const missing = members.filter((m) => !m.email && !m.phone);
  const [settings, users, contacts] = await Promise.all([getSettings(), store().then((s) => s.listUsers()), contactsFor(missing)]);
  const fresh = members.map((m) => ({ ...m, ...(contacts.get(m.memberId) ?? {}) }));
  const allCanOpen = recipients.every((e) => {
    const u = users.find((x) => x.email === e.toLowerCase());
    return !!u && u.active && canSee(u, "athletics", settings);
  });
  const root = allCanOpen ? (process.env.APP_URL || baseUrl || "").replace(/\/$/, "") : "";
  const link = (m: NewMember) => (root ? `${root}/athletics/${encodeURIComponent(m.memberId)}` : "");
  return fresh.length === 1 ? single(fresh[0], link(fresh[0])) : digest(fresh, link, root);
}

/**
 * Emails only `to` a copy of what the list would get, using the newest Athletics member.
 * Nothing is recorded, so that member can still trigger a real email.
 */
export async function sendSampleAlert(to: string): Promise<string> {
  const { athletics: a } = await getSettings();
  if (!isConfigured(a)) return "No memberships are marked as Athletics yet.";
  const since = new Date(Date.now() - 60 * 864e5).toLocaleDateString("en-CA", { timeZone: "America/New_York" });
  const joined = await athleticsJoinedSince(a, since);
  const newest = joined[joined.length - 1];
  if (!newest) return "No Athletics members joined in the last 60 days to use as a sample.";
  const cc = (a.alertCc ?? []).filter((e) => !a.alertEmails.includes(e));
  const msg = await buildMessage([newest], a.alertEmails.length ? [...a.alertEmails, ...cc] : [to]);
  const ok = await sendMail({ ...msg, subject: `SAMPLE - ${msg.subject}`, to: [to] });
  return ok ? `Sample sent to ${to} (only you).` : "The email didn't send. Check Email on Settings.";
}


function wrap(title: string, body: string) {
  return `<div style="font-family:Roboto,Helvetica,Arial,sans-serif;max-width:520px;margin:0 auto;padding:28px 24px;background:#fff;color:#111">
  <div style="border-top:6px solid #ED1B2F;padding-top:18px;font-weight:700;letter-spacing:.12em;font-size:13px">SIGNATURE FITNESS · ATHLETICS</div>
  <h1 style="font-size:22px;margin:18px 0 8px">${esc(title)}</h1>
  ${body}
</div>`;
}

const telHref = (p: string) => `tel:${p.replace(/[^\d+]/g, "")}`;
const contactText = (m: NewMember) => [m.phone && `Phone: ${m.phone}`, m.email && `Email: ${m.email}`].filter(Boolean).join("\n") || "No phone or email on file in ABC.";
const contactHtml = (m: NewMember, size = 15) => {
  const bits = [
    m.phone ? `<a href="${esc(telHref(m.phone))}" style="color:#111;text-decoration:none">${esc(m.phone)}</a>` : "",
    m.email ? `<a href="mailto:${esc(m.email)}" style="color:#111">${esc(m.email)}</a>` : "",
  ].filter(Boolean);
  return `<div style="font-size:${size}px;line-height:1.6">${bits.length ? bits.join("<br>") : '<span style="color:#8E8F90">No phone or email on file in ABC.</span>'}</div>`;
};

const button = (href: string, label: string) =>
  href ? `<a href="${esc(href)}" style="display:inline-block;background:#ED1B2F;color:#fff;text-decoration:none;font-weight:700;padding:12px 22px;border-radius:6px;letter-spacing:.04em">${esc(label)}</a>` : "";

const plural = (n: number, one: string, many: string) => `${n} ${n === 1 ? one : many}`;
const sinceNote = (m: NewMember) =>
  m.renewal && m.sinceDate ? `Member since ${new Date(m.sinceDate + "T12:00:00").toLocaleDateString("en-US", { month: "short", year: "numeric" })}` : "";

export function single(m: NewMember, href: string) {
  const when = fmtDay(m.signDate);
  const verb = m.renewal ? "Renewed" : "Joined";
  const since = sinceNote(m);
  const line = `${verb} Athletics${when ? ` on ${when}` : ""} · ${m.type}${since ? ` · ${since}` : ""}`;
  return {
    subject: m.renewal ? `Athletics renewal: ${m.name}` : `New Athletics member: ${m.name}`,
    text: `${m.name} ${verb.toLowerCase()} Athletics${when ? ` on ${when}` : ""} (${m.type}).${since ? ` ${since}.` : ""}\n\n${contactText(m)}${href ? `\n\nOpen their page: ${href}` : ""}`,
    html: wrap(m.name, `${m.renewal ? tag("RENEWAL") : ""}<p style="color:#555;line-height:1.5;margin:0 0 14px">${esc(line)}</p><div style="margin:0 0 22px">${contactHtml(m, 16)}</div>${button(href, "OPEN MEMBER PAGE")}`),
  };
}

const tag = (label: string) =>
  `<div style="display:inline-block;background:#111;color:#fff;font-size:11px;font-weight:700;letter-spacing:.1em;padding:3px 8px;border-radius:4px;margin:0 0 10px">${esc(label)}</div>`;

export function digest(list: NewMember[], link: (m: NewMember) => string, root: string) {
  const joins = list.filter((m) => !m.renewal);
  const renewals = list.filter((m) => m.renewal);
  const title = [joins.length && plural(joins.length, "new Athletics member", "new Athletics members"), renewals.length && plural(renewals.length, "renewal", "renewals")]
    .filter(Boolean).join(", ");

  const textBlock = (heading: string, ms: NewMember[]) =>
    ms.length
      ? `${heading}\n${ms.map((m) => `- ${m.name}, ${fmtDay(m.signDate)} (${m.type})${sinceNote(m) ? ` · ${sinceNote(m)}` : ""}\n  ${contactText(m).replace(/\n/g, "\n  ")}${link(m) ? `\n  ${link(m)}` : ""}`).join("\n")}`
      : "";
  const rows = (ms: NewMember[]) =>
    ms
      .map((m) => {
        const href = link(m);
        const name = href ? `<a href="${esc(href)}" style="color:#111;font-weight:700">${esc(m.name)}</a>` : `<b>${esc(m.name)}</b>`;
        const sub = [m.type, sinceNote(m)].filter(Boolean).join(" · ");
        return `<tr><td style="padding:8px 0;border-bottom:1px solid #eee">${name}<div style="color:#8E8F90;font-size:12px">${esc(sub)}</div>${contactHtml(m, 13)}</td><td style="padding:8px 0;border-bottom:1px solid #eee;text-align:right;color:#555;white-space:nowrap;vertical-align:top">${esc(fmtDay(m.signDate))}</td></tr>`;
      })
      .join("");
  const section = (heading: string, ms: NewMember[]) =>
    ms.length
      ? `<div style="font-size:12px;font-weight:700;letter-spacing:.1em;color:#ED1B2F;margin:18px 0 2px">${esc(heading)} · ${ms.length}</div><table style="width:100%;border-collapse:collapse">${rows(ms)}</table>`
      : "";

  return {
    subject: title,
    text: [textBlock("NEW MEMBERS", joins), textBlock("RENEWALS (already members)", renewals)].filter(Boolean).join("\n\n"),
    html: wrap(title, `${section("NEW MEMBERS", joins)}${section("RENEWALS", renewals)}<div style="height:22px"></div>${button(root ? `${root}/athletics` : "", "OPEN ATHLETICS")}`),
  };
}
