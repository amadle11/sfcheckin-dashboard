import Link from "next/link";
import { requireMenu } from "@/lib/access";
import { store } from "@/lib/store";
import { getSettings, mailConfig } from "@/lib/settings";
import { makeJobKey, runAthleticsAlerts, saveAthleticsSettings, saveMail, saveTimeOffSettings, sendTest } from "./actions";
import { membershipTypes } from "@/lib/athletics";
import { saveUser } from "../admin/actions";

export const metadata = { title: "App Settings · Signature Fitness" };

// Things that used to be hardcoded, so admins can change them without a code change.
export default async function SettingsPage({ searchParams }: { searchParams: Promise<{ saved?: string; tested?: string; error?: string; ran?: string }> }) {
  await requireMenu("settings");
  const sp = await searchParams;
  const [settings, mail, users, abcTypes] = await Promise.all([
    getSettings(), mailConfig(), (await store()).listUsers(),
    membershipTypes().catch((err) => { console.error("[settings] membership types", err); return null; }),
  ]);
  const ath = settings.athletics;
  const athUsers = users.filter((u) => u.active && (u.role === "admin" || u.role === "executive" || u.menus.includes("athletics")));
  const admins = users.filter((u) => u.role === "admin" && u.active).sort((a, b) => a.name.localeCompare(b.name));
  const t = settings.timeOff;

  return (
    <>
      <div className="page-head">
        <div>
          <div className="eyebrow">Admins only</div>
          <h1>App Settings</h1>
          <div className="muted">Change how the app works here. Nothing on this page needs a code change.</div>
        </div>
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.saved && <div className="notice good">Saved.</div>}
      {sp.ran && <div className="notice good">{sp.ran}</div>}
      {sp.tested && <div className="notice good">Test email sent to {sp.tested}. Check that inbox.</div>}

      <div className="grid grid-2 settings">
        <div className="card">
          <h2>Who controls sign-in</h2>
          <p className="small muted" style={{ marginTop: -4 }}>
            Admins decide which emails can sign in and what each person sees. Everyone else just uses the app.
          </p>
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
            Everyone else is added on <Link href="/admin">Admin</Link>, where you can also remove an admin.
          </p>
        </div>

        <div className="card" id="email">
          <h2>Sending email</h2>
          <div className="row" style={{ marginBottom: 10 }}>
            <span className={`pill ${mail ? "approved" : "pending"}`}>{mail ? "On" : "Not set up"}</span>
            <span className="small muted">
              {mail ? `Sending as ${mail.from}${mail.source === "env" ? " (from the server setup)" : ""}` : "Sign-in links and time-off emails are off until this is set."}
            </span>
          </div>
          <p className="small muted">
            Used for sign-in links (for staff without a Google account), new time-off requests, and approvals. Use a Gmail
            account with an{" "}
            <a href="https://myaccount.google.com/apppasswords" target="_blank" rel="noreferrer">app password</a> (Google
            asks for 2-step verification first).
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
              <div className="small muted">One per line. The first one shows in red on the manager calendar.</div>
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
            </div>
            <button className="btn primary" type="submit">Save</button>
          </form>
          <p className="small muted" style={{ marginBottom: 0 }}>
            Holidays and the staff roster are on <Link href="/time-off/manage?tab=holidays">Time Off Manager</Link>.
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
              <div className="small muted">Comma-separated. Catches new Athletics memberships added in ABC later. Leave blank to use only the boxes above.</div>
            </div>
            <div className="form-grid two">
              <div className="field">
                <label htmlFor="alertEmails">Email these people when a new Athletics member joins</label>
                <textarea id="alertEmails" name="alertEmails" defaultValue={ath.alertEmails.join("\n")} placeholder="One email per line" style={{ minHeight: 90 }} />
                <div className="small muted">
                  The email links to the member&apos;s page. To open it they also need Athletics access on <Link href="/admin">Admin</Link>
                  {athUsers.length > 0 && <> (has it now: {athUsers.map((u) => u.name).join(", ")})</>}.
                </div>
              </div>
              <div className="field">
                <label>&nbsp;</label>
                <label style={{ fontWeight: 400, display: "flex", gap: 8 }}>
                  <input type="checkbox" name="alertsOn" defaultChecked={ath.alertsOn} /> Send new-member emails
                </label>
                <p className="small muted">
                  Checked each morning after ABC members refresh (about 4 AM), so an email can arrive up to a day after someone signs.
                  {ath.alertsOn && ath.alertsFrom && <> Covers members who joined on or after {new Date(ath.alertsFrom + "T12:00:00").toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" })}.</>}
                  {!mail && <> Needs <a href="#email">Sending email</a> set up first.</>}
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
        </div>

        <div className="card" id="jobs" style={{ gridColumn: "1 / -1" }}>
          <h2>Scheduled jobs</h2>
          <p className="small muted" style={{ marginTop: -4 }}>
            The ABC import on GitHub uses this key to ask the app to send new-member emails after each morning&apos;s refresh.
            Put it in the repository&apos;s Actions secrets as <code>APP_JOB_KEY</code>, with <code>APP_URL</code> set to this app&apos;s address.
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
