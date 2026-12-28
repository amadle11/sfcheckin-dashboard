import Link from "next/link";
import { canSee, isEnabled, requirePage } from "@/lib/access";
import { SECTIONS, TOGGLEABLE } from "@/lib/pages";
import { store } from "@/lib/store";
import { getSettings, mailConfig } from "@/lib/settings";
import { makeJobKey, runAthleticsAlerts, sendAthleticsSample, saveAthleticsSettings, saveMail, saveModules, saveTimeOffSettings, sendSampleTimeOffReport, sendTest, syncSheetNow } from "./actions";
import { isConfigured, membershipTypes } from "@/lib/athletics";
import { DAY_NAMES, weeklyReportRecipients } from "@/lib/timeOffReport";
import { saveUser } from "../admin/actions";

export const metadata = { title: "Settings · Signature Fitness" };

// Things that used to be hardcoded, so admins can change them without a code change.
export default async function SettingsPage({ searchParams }: { searchParams: Promise<{ saved?: string; tested?: string; error?: string; ran?: string }> }) {
  await requirePage("settings");
  const sp = await searchParams;
  const [settings, mail, users, abcTypes] = await Promise.all([
    getSettings(), mailConfig(), (await store()).listUsers(),
    membershipTypes().catch((err) => { console.error("[settings] membership types", err); return null; }),
  ]);
  const ath = settings.athletics;
  const athUsers = users.filter((u) => u.active && canSee(u, "athletics", settings));
  const admins = users.filter((u) => u.role === "admin" && u.active).sort((a, b) => a.name.localeCompare(b.name));
  const t = settings.timeOff;
  const reportTo = await weeklyReportRecipients(settings);

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Settings</h1>
          <div className="muted">Admins only</div>
        </div>
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.saved && <div className="notice good">Saved.</div>}
      {sp.ran && <div className="notice good">{sp.ran}</div>}
      {sp.tested && <div className="notice good">Test email sent to {sp.tested}. Check that inbox.</div>}

      <div className="grid grid-2 settings">
        <div className="card" id="modules" style={{ gridColumn: "1 / -1" }}>
          <h2>Modules</h2>
          <form action={saveModules}>
            <div className="modules">
              {SECTIONS.filter((s) => s.key !== "admin" || TOGGLEABLE.some((p) => p.section === "admin")).map((s) => (
                <fieldset key={s.key}>
                  <legend>{s.label}</legend>
                  {TOGGLEABLE.filter((p) => p.section === s.key).map((p) => (
                    <label key={p.key} className="switch-row">
                      <input type="checkbox" name="on" value={p.key} defaultChecked={isEnabled(p, settings)} />
                      <span className="toggle" aria-hidden />
                      <span>{p.key === "time-off" ? "Floor Staff · Staff view" : p.key === "time-off-manage" ? "Floor Staff · Manage" : p.label}</span>
                    </label>
                  ))}
                </fieldset>
              ))}
            </div>
            <div className="row form-foot"><span className="small muted">Off = hidden for everyone. Nothing is deleted.</span><button className="btn primary" type="submit">Save</button></div>
          </form>
        </div>

        <div className="card">
          <h2>Admins</h2>
          <table>
            <tbody>
              {admins.map((a) => (
                <tr key={a.email}><td><b>{a.name}</b></td><td className="small">{a.email}</td></tr>
              ))}
            </tbody>
          </table>
          <form action={saveUser} className="section" style={{ marginTop: 16 }}>
            <h3>Add an admin</h3>
            <input type="hidden" name="role" value="admin" />
            <input type="hidden" name="active" value="on" />
            <div className="form-grid two">
              <div className="field"><label htmlFor="a-email">Email</label><input id="a-email" name="email" type="email" required /></div>
              <div className="field"><label htmlFor="a-name">First name</label><input id="a-name" name="name" type="text" required /></div>
            </div>
            <button className="btn primary small" type="submit">Make admin</button>
          </form>
          <p className="small muted" style={{ marginBottom: 0 }}>
            Everyone else: <Link href="/admin">People</Link>.
          </p>
        </div>

        <div className="card" id="email">
          <h2>Email</h2>
          <div className="row" style={{ marginBottom: 10 }}>
            <span className={`pill ${mail ? "approved" : "pending"}`}>{mail ? "On" : "Not set up"}</span>
            <span className="small muted">
              {mail ? `Sending as ${mail.from}${mail.source === "env" ? " (server setup)" : ""}` : "Sign-in links and notifications are off."}
            </span>
          </div>
          <p className="small muted">
            A Gmail with an <a href="https://myaccount.google.com/apppasswords" target="_blank" rel="noreferrer">app password</a>.
          </p>
          <form action={saveMail}>
            <div className="field">
              <label htmlFor="gmail">Gmail address</label>
              <input id="gmail" name="gmail" type="email" defaultValue={settings.mail.gmail} placeholder="you@gmail.com" />
            </div>
            <div className="field">
              <label htmlFor="appPassword">App password</label>
              <input id="appPassword" name="appPassword" type="password" autoComplete="new-password"
                placeholder={settings.mail.appPassword ? "Saved. Leave blank to keep it." : "16 letters from Google"} />
              {settings.mail.appPassword && (
                <label className="small" style={{ fontWeight: 400, marginTop: 6, display: "flex", gap: 6 }}>
                  <input type="checkbox" name="clearPassword" /> Remove the saved password
                </label>
              )}
            </div>
            <div className="field">
              <label htmlFor="fromName">Name people see</label>
              <input id="fromName" name="fromName" type="text" defaultValue={settings.mail.fromName} />
            </div>
            <div className="row">
              <button className="btn primary" type="submit">Save</button>
            </div>
          </form>
          {mail && (
            <form action={sendTest} style={{ marginTop: 10 }}>
              <button className="btn" type="submit">Send me a test email</button>
            </form>
          )}
        </div>

        <div className="card" id="time-off">
          <h2>Time off</h2>
          <form action={saveTimeOffSettings}>
            <div className="field">
              <label htmlFor="types">Kinds of time off</label>
              <textarea id="types" name="types" defaultValue={t.types.join("\n")} style={{ minHeight: 90 }} />
              <div className="small muted">One per line.</div>
            </div>
            <div className="form-grid two">
              <div className="field">
                <label htmlFor="maxDays">Longest request (days)</label>
                <input id="maxDays" name="maxDays" type="number" min={1} max={365} defaultValue={t.maxDays} />
              </div>
              <div className="field">
                <label htmlFor="backdateDays">Staff can log days up to … days ago</label>
                <input id="backdateDays" name="backdateDays" type="number" min={0} max={365} defaultValue={t.backdateDays} />
              </div>
            </div>
            <div className="field checks" style={{ flexDirection: "column", gap: 8 }}>
              <label><input type="checkbox" name="emailManagersOnRequest" defaultChecked={t.emailManagersOnRequest} /> Email managers when someone asks for time off</label>
              <label><input type="checkbox" name="emailStaffOnDecision" defaultChecked={t.emailStaffOnDecision} /> Email staff when their request is approved or not</label>
              <label><input type="checkbox" name="ccManagersOnDecision" defaultChecked={t.ccManagersOnDecision !== false} /> Copy the time-off managers on those emails</label>
            </div>
            <div className="field">
              <label htmlFor="decisionCc">Also copy <span className="muted">(optional)</span></label>
              <input id="decisionCc" name="decisionCc" type="text" defaultValue={(t.decisionCc ?? []).join(", ")} placeholder="email, email" />
            </div>
            <h3 style={{ margin: "18px 0 8px" }}>Copy from the Google Sheet</h3>
            <div className="field checks">
              <label><input type="checkbox" name="sheetSync" defaultChecked={t.sheetSync !== false} /> Every hour, copy new and changed requests from the INTERNAL time-off sheet</label>
            </div>
            <div className="field">
              <label htmlFor="sheetSyncId">Sheet link</label>
              <input id="sheetSyncId" name="sheetSyncId" type="text" defaultValue={t.sheetSyncId ? `https://docs.google.com/spreadsheets/d/${t.sheetSyncId}/edit` : ""} />
              <div className="small muted">
                {t.sheetSync === false
                  ? `Off${t.sheetSyncStopped ? `: ${t.sheetSyncStopped}` : ""}.`
                  : "Turns itself off when the first request is entered in the app. Requests made or decided in the app are never overwritten."}
                {t.sheetSyncedAt && <> Last copy {new Date(t.sheetSyncedAt).toLocaleString("en-US", { timeZone: "America/New_York", month: "short", day: "numeric", hour: "numeric", minute: "2-digit" })}: {t.sheetSyncResult}.</>}
              </div>
            </div>
            <h3 style={{ margin: "18px 0 8px" }}>Weekly report</h3>
            <div className="field checks">
              <label><input type="checkbox" name="weeklyReport" defaultChecked={t.weeklyReport !== false} /> Email a weekly report: open requests, totals per person, upcoming time off</label>
            </div>
            <div className="form-grid two">
              <div className="field">
                <label htmlFor="weeklyReportDay">Day</label>
                <select id="weeklyReportDay" name="weeklyReportDay" defaultValue={String(t.weeklyReportDay ?? 1)}>
                  {DAY_NAMES.map((d, i) => <option key={d} value={i}>{d}</option>)}
                </select>
              </div>
              <div className="field">
                <label htmlFor="weeklyReportHour">Time</label>
                <select id="weeklyReportHour" name="weeklyReportHour" defaultValue={String(t.weeklyReportHour ?? 7)}>
                  {Array.from({ length: 24 }, (_, h) => <option key={h} value={h}>{h === 0 ? "12 AM" : h < 12 ? `${h} AM` : h === 12 ? "12 PM" : `${h - 12} PM`}</option>)}
                </select>
              </div>
            </div>
            <div className="field">
              <label htmlFor="weeklyReportTo">Send to</label>
              <input id="weeklyReportTo" name="weeklyReportTo" type="text" defaultValue={(t.weeklyReportTo ?? []).join(", ")} placeholder="Leave empty for everyone who manages time off" />
              <div className="small muted">Now going to: {reportTo.join(", ") || "nobody yet"}</div>
            </div>
            <button className="btn primary" type="submit">Save</button>
          </form>
          <div className="row" style={{ marginTop: 10, gap: 8 }}>
            <form action={syncSheetNow}>
              <button className="btn" type="submit">Copy from the sheet now</button>
            </form>
            <form action={sendSampleTimeOffReport}>
              <button className="btn" type="submit">Send me this week&apos;s report</button>
            </form>
          </div>
          <p className="small muted" style={{ marginBottom: 0 }}>
            Roster: <Link href="/time-off/manage?tab=staff">Floor Staff › Staff</Link>.
          </p>
        </div>

        <div className="card" id="athletics" style={{ gridColumn: "1 / -1" }}>
          <h2>Athletics members</h2>
          <form action={saveAthleticsSettings}>
            <div className="field">
              <label>Which ABC memberships count as Athletics</label>
              {abcTypes ? (
                <div className="type-picks">
                  {abcTypes.map((t) => (
                    <label key={t.type}>
                      <input type="checkbox" name="membershipTypes" value={t.type} defaultChecked={ath.membershipTypes.includes(t.type)} />
                      <span>{t.type} <span className="muted">{t.active.toLocaleString("en-US")} active</span></span>
                    </label>
                  ))}
                </div>
              ) : (
                <div className="small muted">Couldn&apos;t load the list from ABC data right now. Saved picks are kept.</div>
              )}
              {ath.membershipTypes
                .filter((t) => !abcTypes?.some((x) => x.type === t))
                .map((t) => <input key={t} type="hidden" name="keepTypes" value={t} />)}
            </div>
            <div className="field">
              <label htmlFor="nameContains">Also count any membership whose name contains</label>
              <input id="nameContains" name="nameContains" type="text" defaultValue={ath.nameContains.join(", ")} placeholder="Athletic" />
              <div className="small muted">Comma-separated. Catches new memberships added in ABC later.</div>
            </div>
            <div className="form-grid two">
              <div className="field">
                <label htmlFor="alertEmails">Email these people when a new Athletics member joins</label>
                <textarea id="alertEmails" name="alertEmails" defaultValue={ath.alertEmails.join("\n")} placeholder="One email per line" style={{ minHeight: 90 }} />
                <div className="small muted">
                  The email links to the app only when everyone on it has Athletics access{athUsers.length > 0 && <> (has it: {athUsers.map((u) => u.name).join(", ")})</>}.
                </div>
              </div>
              <div className="field">
                <label htmlFor="alertCc">CC</label>
                <textarea id="alertCc" name="alertCc" defaultValue={(ath.alertCc ?? []).join("\n")} placeholder="One email per line" style={{ minHeight: 90 }} />
                <div className="small muted">Copied on every new-member email.</div>
              </div>
            </div>
            <div className="field">
              <div>
                <label style={{ fontWeight: 400, display: "flex", gap: 8 }}>
                  <input type="checkbox" name="alertsOn" defaultChecked={ath.alertsOn} /> Send new-member emails
                </label>
                <p className="small muted">
                  Checked every hour, straight from ABC.
                  {ath.alertsOn && ath.alertsFrom && <> Covers members who joined on or after {new Date(ath.alertsFrom + "T12:00:00").toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" })}.</>}
                  {!mail && <> Needs <a href="#email">Email</a> set up first.</>}
                </p>
              </div>
            </div>
            <button className="btn primary" type="submit">Save</button>
          </form>
          {ath.alertsOn && (
            <form action={runAthleticsAlerts} style={{ marginTop: 10 }}>
              <button className="btn" type="submit">Check for new members now</button>
            </form>
          )}
          {isConfigured(ath) && (
            <form action={sendAthleticsSample} style={{ marginTop: 10 }}>
              <button className="btn" type="submit">Send me a sample email</button>
            </form>
          )}
        </div>

        <div className="card" id="jobs" style={{ gridColumn: "1 / -1" }}>
          <h2>Scheduled jobs</h2>
          <p className="small muted" style={{ marginTop: -4 }}>
            Used by the hourly Google Cloud job and the GitHub import (secret <code>APP_JOB_KEY</code>). If you make a new key,
            update the GitHub secret and re-run <code>bash web/cloud-setup.sh</code>.
          </p>
          {settings.jobKey ? <div className="keybox">{settings.jobKey}</div> : <p className="small">No key yet.</p>}
          <form action={makeJobKey} style={{ marginTop: 10 }}>
            <button className="btn" type="submit">{settings.jobKey ? "Make a new key (the old one stops working)" : "Make a key"}</button>
          </form>
        </div>
      </div>
      {settings.updatedAt && (
        <p className="small muted">Last changed {new Date(settings.updatedAt).toLocaleString("en-US", { timeZone: "America/New_York", dateStyle: "medium", timeStyle: "short" })} by {settings.updatedBy}.</p>
      )}
    </>
  );
}
