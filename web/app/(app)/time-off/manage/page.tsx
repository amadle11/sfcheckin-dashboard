import Link from "next/link";
import { requirePage } from "@/lib/access";
import ViewSwitch from "@/components/ViewSwitch";
import MonthCalendar, { type DayChip } from "@/components/MonthCalendar";
import {
  addDays, covers, fmtDay, fmtRange, loadTimeOff, monthLabel, monthWeeks, overlaps, parseMonth, shiftMonth, today, totalsByPerson,
} from "@/lib/timeOff";
import { TIME_OFF_STATUS_LABEL, type TimeOffRequest } from "@/lib/types";
import { getSettings } from "@/lib/settings";
import {
  addForStaff, allowSignIn, decideRequest, importFromSheets, inviteStaff, removeHoliday, saveHoliday, saveStaffMember,
} from "../actions";
import { store } from "@/lib/store";

export const metadata = { title: "Time Off · Signature Fitness" };

const TABS = [
  { key: "calendar", label: "Calendar" },
  { key: "upcoming", label: "Upcoming" },
  { key: "totals", label: "Totals" },
  { key: "staff", label: "Staff" },
  { key: "holidays", label: "Holidays" },
] as const;

const first = (name: string) => {
  const [a, b] = name.split(" ");
  return b ? `${a} ${b[0]}.` : a;
};
const plural = (n: number, w: string) => `${n} ${n === 1 ? w : w === "person" ? "people" : `${w}s`}`;

// The manager view (was the "INTERNAL SF Floor Staff Time-Off" sheet): names, approvals,
// totals per person, holidays and the roster.
export default async function TimeOffManagerPage({
  searchParams,
}: {
  searchParams: Promise<{ month?: string; tab?: string; year?: string; imported?: string; invited?: string; error?: string }>;
}) {
  const user = await requirePage("time-off-manage");
  const isAdmin = user.role === "admin";
  const sp = await searchParams;
  const month = parseMonth(sp.month);
  const tabs = isAdmin ? [...TABS, { key: "import", label: "Import" } as const] : TABS;
  const tab = tabs.find((t) => t.key === sp.tab)?.key ?? "calendar";
  const now = today();
  const [{ requests, holidays, staff }, settings] = await Promise.all([loadTimeOff(), getSettings()]);
  const types = settings.timeOff.types;
  const live = requests.filter((r) => r.status !== "cancelled");
  const approved = live.filter((r) => r.status === "approved");
  const pending = live.filter((r) => r.status === "pending").sort((a, b) => a.start.localeCompare(b.start));
  const outToday = approved.filter((r) => covers(r, now));
  const weekEnd = addDays(now, 6);
  const outWeek = approved.filter((r) => overlaps(r, now, weekEnd));
  const href = (q: Record<string, string>) => "?" + new URLSearchParams({ month, tab, ...q }).toString();

  const conflicts = (r: TimeOffRequest) =>
    approved.filter((o) => o.id !== r.id && o.staffName !== r.staffName && overlaps(o, r.start, r.end));

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Time Off</h1>
          <div className="muted">Internal · names and approvals</div>
        </div>
        <div className="row head-actions">
        <ViewSwitch items={[
          { href: `/time-off/manage?month=${month}`, label: "Internal", active: true },
          { href: `/time-off?month=${month}`, label: "External", active: false },
        ]} />
        <details className="add">
          <summary className="btn primary">+ Add time off</summary>
          <div className="card pop">
            <h3>Log time off for someone</h3>
            <p className="small muted" style={{ marginTop: 0 }}>It&apos;s approved straight away.</p>
            <form action={addForStaff}>
              <div className="field">
                <label htmlFor="staffName">Who</label>
                <input id="staffName" name="staffName" list="roster" required placeholder="Start typing a name" />
                <datalist id="roster">{staff.filter((m) => m.active).map((m) => <option key={m.id} value={m.name} />)}</datalist>
              </div>
              <div className="form-grid two">
                <div className="field"><label htmlFor="a-start">First day</label><input id="a-start" name="start" type="date" required defaultValue={now} /></div>
                <div className="field"><label htmlFor="a-end">Last day</label><input id="a-end" name="end" type="date" defaultValue={now} /></div>
              </div>
              <div className="field">
                <label>Type</label>
                <div className="seg">
                  {types.map((t, i) => <label key={t}><input type="radio" name="type" value={t} defaultChecked={i === 0} /><span>{t}</span></label>)}
                </div>
              </div>
              <div className="field"><label htmlFor="a-note">Note</label><input id="a-note" name="note" type="text" /></div>
              <button className="btn primary wide" type="submit">Add</button>
            </form>
          </div>
        </details>
        </div>
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.invited && Number(sp.invited) > 0 && <div className="notice good">Sent {plural(Number(sp.invited), "invite")}.</div>}
      <div className="grid grid-3 stat-row">
        <div className={`card stat ${pending.length ? "hot" : ""}`}>
          <div className="label">Waiting for approval</div>
          <div className="value">{pending.length}</div>
        </div>
        <div className="card stat">
          <div className="label">Out today</div>
          <div className="value">{outToday.length}</div>
          <div className="small muted names">{outToday.map((r) => r.staffName).join(", ") || "Everyone's in"}</div>
        </div>
        <div className="card stat">
          <div className="label">Out in the next 7 days</div>
          <div className="value">{new Set(outWeek.map((r) => r.staffName)).size}</div>
          <div className="small muted names">{[...new Set(outWeek.map((r) => first(r.staffName)))].join(", ") || "Nobody"}</div>
        </div>
      </div>

      {pending.length > 0 && (
        <div className="card section approvals">
          <h2>Waiting for approval</h2>
          {pending.map((r) => {
            const clash = conflicts(r);
            return (
              <div key={r.id} className="approval">
                <div className="who">
                  <b>{r.staffName}</b>
                  <div className="small muted">
                    {r.type} · {plural(r.days, "day")} · asked {fmtDay(r.submittedAt.slice(0, 10), { month: "short", day: "numeric" })}
                  </div>
                </div>
                <div className="when">
                  <div className="req-when">{fmtRange(r.start, r.end)}</div>
                  {r.start < now && <div className="small warn-text">Already started</div>}
                </div>
                <div className="small detail">
                  {r.note && <div>&ldquo;{r.note}&rdquo;</div>}
                  {clash.length > 0 ? (
                    <div className="warn-text">Also out: {[...new Set(clash.map((o) => first(o.staffName)))].join(", ")}</div>
                  ) : (
                    <div className="muted">Nobody else is out then.</div>
                  )}
                </div>
                <form action={decideRequest} className="row actions">
                  <input type="hidden" name="id" value={r.id} />
                  <input name="decisionNote" type="text" maxLength={300} placeholder="Note to them (optional)" aria-label="Note to them" className="decision-note" />
                  <button className="btn primary small" type="submit" name="decision" value="approved">Approve</button>
                  <button className="btn small" type="submit" name="decision" value="rejected">Reject</button>
                </form>
              </div>
            );
          })}
        </div>
      )}

      <nav className="tabs section">
        {tabs.map((t) => <Link key={t.key} href={href({ tab: t.key })} className={tab === t.key ? "active" : ""}>{t.label}</Link>)}
      </nav>

      {tab === "calendar" && <CalendarTab month={month} now={now} requests={live} holidays={holidays} tab={tab} types={types} />}
      {tab === "upcoming" && <UpcomingTab now={now} requests={requests} />}
      {tab === "totals" && <TotalsTab requests={requests} year={sp.year && /^\d{4}$/.test(sp.year) ? sp.year : now.slice(0, 4)} month={month} />}
      {tab === "staff" && <StaffTab isAdmin={isAdmin} staff={staff} requests={approved} now={now} />}
      {tab === "holidays" && <HolidaysTab holidays={holidays} now={now} />}
      {tab === "import" && isAdmin && <ImportTab imported={sp.imported} counts={{ requests: requests.filter((r) => r.source === "sheet").length, holidays: holidays.length, staff: staff.length }} />}
    </>
  );
}

function CalendarTab({ month, now, requests, holidays, tab, types }: { month: string; now: string; requests: TimeOffRequest[]; holidays: { date: string; name: string }[]; tab: string; types: string[] }) {
  const weeks = monthWeeks(month);
  const chips: Record<string, DayChip[]> = {};
  for (const day of weeks.flat()) {
    const list: DayChip[] = [];
    for (const h of holidays) if (h.date === day) list.push({ kind: "holiday", label: h.name });
    for (const r of requests) {
      if (!covers(r, day) || r.status === "rejected") continue;
      const pendingTag = r.status === "pending" ? " (waiting)" : "";
      list.push({
        kind: r.status === "pending" ? "pending" : r.type === types[0] ? "vacation" : "pto",
        label: `${first(r.staffName)}${pendingTag}`,
        title: `${r.staffName} · ${r.type} · ${fmtRange(r.start, r.end)}${pendingTag}`,
      });
    }
    chips[day] = list;
  }
  return (
    <div className="card cal-card">
      <MonthCalendar
        month={month}
        label={monthLabel(month)}
        weeks={weeks}
        today={now}
        chips={chips}
        maxChips={5}
        prevHref={`?tab=${tab}&month=${shiftMonth(month, -1)}`}
        nextHref={`?tab=${tab}&month=${shiftMonth(month, 1)}`}
        todayHref={`?tab=${tab}`}
      />
      <div className="legend">
        <span><i className="chip vacation" /> {types[0]}</span>
        <span><i className="chip pto" /> {types.slice(1).join(", ") || "Other"}</span>
        <span><i className="chip pending" /> Waiting for approval</span>
        <span><i className="chip holiday" /> Holiday</span>
      </div>
    </div>
  );
}

function UpcomingTab({ now, requests }: { now: string; requests: TimeOffRequest[] }) {
  const rows = requests.filter((r) => r.end >= now && r.status !== "cancelled").sort((a, b) => a.start.localeCompare(b.start));
  return (
    <div className="card table-wrap">
      <h2>Coming up</h2>
      {rows.length === 0 ? <div className="empty">Nothing booked.</div> : (
        <table>
          <thead><tr><th>Name</th><th>Type</th><th>Dates</th><th>Days</th><th>Status</th><th>Decided</th><th></th></tr></thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.id}>
                <td><b>{r.staffName}</b>{r.note && <div className="small muted">{r.note}</div>}</td>
                <td>{r.type}</td>
                <td>{fmtRange(r.start, r.end)}</td>
                <td>{r.days}</td>
                <td><span className={`pill ${r.status}`}>{TIME_OFF_STATUS_LABEL[r.status]}</span></td>
                <td className="small muted">{r.decidedBy ? `${r.decidedBy}${r.notifiedAt ? " · emailed" : ""}` : "–"}</td>
                <td>
                  <details>
                    <summary className="btn small">Change</summary>
                    <div className="row" style={{ marginTop: 8, gap: 6 }}>
                      {(["approved", "rejected", "cancelled"] as const).filter((d) => d !== r.status).map((d) => (
                        <form key={d} action={decideRequest}>
                          <input type="hidden" name="id" value={r.id} />
                          <input type="hidden" name="decision" value={d} />
                          <button className={`btn small ${d === "cancelled" ? "danger" : ""}`} type="submit">
                            {d === "approved" ? "Approve" : d === "rejected" ? "Reject" : "Cancel it"}
                          </button>
                        </form>
                      ))}
                    </div>
                  </details>
                </td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

function TotalsTab({ requests, year, month }: { requests: TimeOffRequest[]; year: string; month: string }) {
  const rows = totalsByPerson(requests, year);
  const years = [...new Set(requests.map((r) => r.start.slice(0, 4)))].sort();
  const typeCols = [...new Set(rows.flatMap((t) => Object.keys(t.byType)))].sort();
  return (
    <div className="card table-wrap">
      <div className="row" style={{ justifyContent: "space-between" }}>
        <h2 style={{ margin: 0 }}>Totals for {year}</h2>
        <div className="row" style={{ gap: 4 }}>
          {years.map((y) => <Link key={y} className={`btn small ${y === year ? "primary" : ""}`} href={`?tab=totals&month=${month}&year=${y}`}>{y}</Link>)}
        </div>
      </div>
      <p className="small muted">Approved days, by start date.</p>
      {rows.length === 0 ? <div className="empty">No time off in {year}.</div> : (
        <table className="totals">
          <thead><tr><th>Name</th><th>Days off</th>{typeCols.map((t) => <th key={t}>{t}</th>)}<th>Requests</th><th>Approved</th><th>Rejected</th><th>Waiting</th></tr></thead>
          <tbody>
            {rows.map((t) => (
              <tr key={t.name}>
                <td><b>{t.name}</b></td>
                <td>
                  <div className="bar-cell"><span className="bar" style={{ width: `${Math.min(100, (t.days / Math.max(...rows.map((x) => x.days), 1)) * 100)}%` }} /><b>{t.days}</b></div>
                </td>
                {typeCols.map((c) => <td key={c}>{t.byType[c] ?? 0}</td>)}
                <td>{t.requests}</td>
                <td>{t.approved}</td>
                <td>{t.rejected || ""}</td>
                <td>{t.pending || ""}</td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

async function StaffTab({ isAdmin, staff, requests, now }: { isAdmin: boolean; staff: { id: string; name: string; email?: string; phone?: string; active: boolean }[]; requests: TimeOffRequest[]; now: string }) {
  const users = isAdmin ? await (await store()).listUsers() : [];
  const login = (email?: string) => (email ? users.find((u) => u.email === email) : undefined);
  const toInvite = staff.filter((m) => {
    const u = login(m.email);
    return m.active && m.email && !u?.invitedAt && u?.active !== false;
  });
  const noEmail = staff.filter((m) => m.active && !m.email);
  return (
    <div className="card table-wrap">
      <div className="row" style={{ justifyContent: "space-between", alignItems: "center" }}>
        <h2 style={{ margin: 0 }}>Staff roster ({staff.length})</h2>
        {isAdmin && toInvite.length > 0 && (
          <form action={inviteStaff}>
            <button className="btn primary small" type="submit">Invite {plural(toInvite.length, "person")}</button>
          </form>
        )}
      </div>
      {isAdmin && (toInvite.length > 0 || noEmail.length > 0) && (
        <p className="small muted">
          {toInvite.length > 0 && <>Each gets an email with a link to request time off. </>}
          {noEmail.length > 0 && <>{noEmail.map((m) => m.name).join(", ")} {noEmail.length === 1 ? "needs" : "need"} an email first.</>}
        </p>
      )}
      <table>
        <thead><tr><th>Name</th><th>Email</th><th>Phone</th><th>Next time off</th>{isAdmin && <th>Sign-in</th>}<th></th></tr></thead>
        <tbody>
          {staff.map((m) => {
            const next = requests.filter((r) => r.staffName === m.name && r.end >= now).sort((a, b) => a.start.localeCompare(b.start))[0];
            const u = login(m.email);
            return (
              <tr key={m.id}>
                <td><b>{m.name}</b>{!m.active && <> <span className="pill">Inactive</span></>}</td>
                <td className="small">{m.email ?? <span className="muted">–</span>}</td>
                <td className="small">{m.phone ?? <span className="muted">–</span>}</td>
                <td className="small">{next ? fmtRange(next.start, next.end) : <span className="muted">–</span>}</td>
                {isAdmin && (
                  <td>
                    {!m.email ? <span className="small muted">Needs email</span> : u?.active === false ? (
                      <span className="pill">Paused</span>
                    ) : (
                      <div className="row" style={{ gap: 6 }}>
                        {u?.invitedAt ? (
                          <span className="pill approved" title={`Invited ${fmtDay(u.invitedAt.slice(0, 10), { month: "short", day: "numeric" })}`}>Invited</span>
                        ) : u ? <span className="small muted">Not invited</span> : null}
                        <form action={u ? inviteStaff : allowSignIn}>
                          <input type="hidden" name="id" value={m.id} />
                          <button className="btn ghost small" type="submit">{u ? (u.invitedAt ? "Resend" : "Invite") : "Allow sign-in"}</button>
                        </form>
                      </div>
                    )}
                  </td>
                )}
                <td>
                  <details>
                    <summary className="btn small">Edit</summary>
                    <StaffForm member={m} />
                  </details>
                </td>
              </tr>
            );
          })}
        </tbody>
      </table>
      <details className="add section">
        <summary className="btn">+ Add a person</summary>
        <StaffForm />
      </details>
    </div>
  );
}

function StaffForm({ member }: { member?: { id: string; name: string; email?: string; phone?: string; active: boolean } }) {
  return (
    <form action={saveStaffMember} style={{ marginTop: 10, minWidth: 280 }}>
      {member && <input type="hidden" name="id" value={member.id} />}
      <div className="form-grid">
        <div className="field"><label>Full name</label><input name="name" type="text" required defaultValue={member?.name} /></div>
        <div className="field"><label>Email</label><input name="email" type="email" defaultValue={member?.email} /></div>
        <div className="field"><label>Phone</label><input name="phone" type="text" defaultValue={member?.phone} /></div>
        <div className="field">
          <label>Status</label>
          <select name="active" defaultValue={member?.active === false ? "off" : "on"}><option value="on">Active</option><option value="off">Inactive</option></select>
        </div>
      </div>
      <button className="btn primary small" type="submit">{member ? "Save" : "Add"}</button>
    </form>
  );
}

function HolidaysTab({ holidays, now }: { holidays: { date: string; name: string }[]; now: string }) {
  const upcoming = holidays.filter((h) => h.date >= now);
  const past = holidays.filter((h) => h.date < now).reverse();
  const row = (h: { date: string; name: string }) => (
    <tr key={h.date}>
      <td>{fmtDay(h.date, { weekday: "short", month: "short", day: "numeric", year: "numeric" })}</td>
      <td><b>{h.name}</b></td>
      <td>
        <form action={removeHoliday}>
          <input type="hidden" name="date" value={h.date} />
          <button className="btn ghost small danger" type="submit">Remove</button>
        </form>
      </td>
    </tr>
  );
  return (
    <div className="grid grid-2">
      <div className="card table-wrap">
        <h2>Holidays</h2>
        <table>
          <tbody>
            {upcoming.length ? upcoming.map(row) : <tr><td className="empty">No upcoming holidays. Add next year&apos;s.</td></tr>}
          </tbody>
        </table>
        {past.length > 0 && (
          <details className="past"><summary className="small">Past ({past.length})</summary><table><tbody>{past.map(row)}</tbody></table></details>
        )}
      </div>
      <div className="card">
        <h2>Add a holiday</h2>
        <form action={saveHoliday}>
          <div className="field"><label htmlFor="h-date">Date</label><input id="h-date" name="date" type="date" required /></div>
          <div className="field"><label htmlFor="h-name">Name</label><input id="h-name" name="name" type="text" required placeholder="e.g. New Year's Day" /></div>
          <button className="btn primary" type="submit">Add holiday</button>
        </form>
      </div>
    </div>
  );
}

function ImportTab({ imported, counts }: { imported?: string; counts: { requests: number; holidays: number; staff: number } }) {
  const [r, h, s] = (imported ?? "").split("-");
  return (
    <div className="card" style={{ maxWidth: 640 }}>
      <h2>Bring in the old sheets</h2>
      {imported && <div className="notice good">Imported {plural(Number(r), "request")}, {plural(Number(h), "holiday")} and {plural(Number(s), "person")}.</div>}
      <p className="muted">
        A one-time move from the INTERNAL SF Floor Staff Time-Off sheet. Upload the <b>time-off-import.json</b> file from the project
        folder. After this, the app is the source of record and the sheet and Google Form can be retired.
      </p>
      <p className="small muted">
        Running it again replaces the earlier imported requests. Requests made in the app are never touched. Right now the app has{" "}
        {plural(counts.requests, "imported request")}, {plural(counts.holidays, "holiday")} and {plural(counts.staff, "person")} on the roster.
      </p>
      <form action={importFromSheets}>
        <input type="file" name="file" accept="application/json,.json" required />
        <button className="btn primary" type="submit" style={{ marginTop: 12 }}>Import</button>
      </form>
    </div>
  );
}
