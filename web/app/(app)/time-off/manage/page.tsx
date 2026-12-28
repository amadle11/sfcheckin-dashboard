import Link from "next/link";
import { requirePage } from "@/lib/access";
import ViewSwitch from "@/components/ViewSwitch";
import MonthCalendar, { type DayChip } from "@/components/MonthCalendar";
import {
  addDays, covers, fmtDay, fmtRange, loadTimeOff, monthLabel, monthWeeks, overlaps, parseMonth, planYear, shiftMonth, today, totalsByPerson,
} from "@/lib/timeOff";
import { TIME_OFF_STATUS_LABEL, type TimeOffRequest } from "@/lib/types";
import { getSettings } from "@/lib/settings";
import {
  approveRequest, decideRequest, importFromSheets, rejectRequest, inviteStaff, removeStaffMember, saveStaffMember, setStaffActive,
} from "../actions";
import { store } from "@/lib/store";
import { ConfirmButton, DecisionButtons } from "@/components/FormBits";
import { AllClear } from "@/components/TimeOffBits";
import PageHero, { HeroStat } from "@/components/PageHero";
import Avatars from "@/components/Avatars";

export const metadata = { title: "Floor Staff · Signature Fitness" };

const TABS = [
  { key: "calendar", label: "Calendar" },
  { key: "upcoming", label: "Upcoming" },
  { key: "totals", label: "Totals" },
  { key: "staff", label: "Staff" },
] as const;

const first = (name: string) => {
  const [a, b] = name.split(" ");
  return b ? `${a} ${b[0]}.` : a;
};
const plural = (n: number, w: string) => `${n} ${n === 1 ? w : w === "person" ? "people" : `${w}s`}`;

// The manager view (was the "INTERNAL SF Floor Staff Time-Off" sheet): names, approvals,
// totals per person and the roster. Holidays show on its calendar, worked out automatically.
export default async function TimeOffManagerPage({
  searchParams,
}: {
  searchParams: Promise<{ month?: string; tab?: string; year?: string; imported?: string; invited?: string; edit?: string; confirm?: string; removed?: string; error?: string; decided?: string }>;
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

  const staffByName = new Map(staff.map((m) => [m.name.toLowerCase(), m.id]));
  const conflicts = (r: TimeOffRequest) =>
    approved.filter((o) => o.id !== r.id && o.staffName !== r.staffName && overlaps(o, r.start, r.end));

  return (
    <>
      <PageHero
        sub="Time off requests, approvals and staff"
        title="Floor Staff"
        actions={<ViewSwitch items={[
          { href: `/time-off/manage?month=${month}`, label: "Manage", active: true },
          { href: `/time-off?month=${month}`, label: "Staff view", active: false },
        ]} />}
      >
        <div className="hstats">
          <HeroStat label="Waiting for approval" value={pending.length} hot={pending.length > 0} href={pending.length ? "#approvals" : undefined}
            foot={pending.length ? <Avatars people={[...new Set(pending.map((r) => r.staffName))].map((n) => ({ name: n, short: first(n) }))} tone="red" /> : <span className="hs-note">All caught up</span>} />
          <HeroStat label="Out today" value={new Set(outToday.map((r) => r.staffName)).size}
            foot={outToday.length ? <span className="hs-note strong">{[...new Set(outToday.map((r) => first(r.staffName)))].join(", ")}</span> : <span className="hs-note">Full team</span>} />
          <HeroStat label="Out next 7 days" value={new Set(outWeek.map((r) => r.staffName)).size}
            foot={outWeek.length ? <span className="hs-note strong">{[...new Set(outWeek.map((r) => first(r.staffName)))].join(", ")}</span> : <span className="hs-note">Nobody</span>} />
        </div>
      </PageHero>

      {sp.error && <div className="notice" role="alert">{sp.error}</div>}
      {sp.invited && Number(sp.invited) > 0 && <div className="notice good">Sent {plural(Number(sp.invited), "invite")}.</div>}
      <Decided id={sp.decided} requests={requests} tab={tab} />

      <section className="card section approvals" id="approvals" aria-labelledby="approvals-h">
        <div className="card-head">
          <h2 id="approvals-h">Waiting for approval{pending.length > 0 && <span className="count-badge">{pending.length}</span>}</h2>
        </div>
        {pending.length === 0 ? (
          <AllClear title="All caught up">No requests are waiting. New ones show up here, and you&apos;ll get an email.</AllClear>
        ) : (
          <ul className="approval-list">
            {pending.map((r) => {
              const clash = conflicts(r);
              const sid = staffByName.get(r.staffName.toLowerCase());
              return (
                <li key={r.id} className="approval">
                  <div className="ap-top">
                    <div className="ap-who">
                      <span className="avatar-sm ap-av" aria-hidden>{r.staffName.slice(0, 1).toUpperCase()}</span>
                      <div>
                        <b>{r.staffName}</b>
                        <div className="small muted">{r.type} · asked {fmtDay(r.submittedAt.slice(0, 10), { month: "short", day: "numeric" })}</div>
                      </div>
                    </div>
                    <div className="ap-when">
                      <div className="req-when">{fmtRange(r.start, r.end)}</div>
                      <div className="ap-days">{plural(r.days, "day")}</div>
                    </div>
                  </div>
                  <div className="ap-facts">
                    {clash.length > 0 ? (
                      <span className="fact warn">Also out: {[...new Set(clash.map((o) => first(o.staffName)))].join(", ")}</span>
                    ) : (
                      <span className="fact ok">Nobody else is out then</span>
                    )}
                    {r.start < now && <span className="fact warn">Already started</span>}
                    {!r.staffEmail && (
                      <span className="fact warn">No email, so they won&apos;t hear back. <Link href={sid ? `?tab=staff&edit=${sid}#staff-${sid}` : "?tab=staff"}>Add email</Link></span>
                    )}
                  </div>
                  {r.note && <p className="ap-note">&ldquo;{r.note}&rdquo;</p>}
                  <form action={decideRequest} className="ap-actions">
                    <input type="hidden" name="id" value={r.id} />
                    <input name="decisionNote" type="text" maxLength={300} placeholder={`Note to ${r.staffName.split(" ")[0]} (optional)`} aria-label={`Note to ${r.staffName}`} className="decision-note" />
                    <DecisionButtons
                      approve={approveRequest} reject={rejectRequest}
                      who={r.staffName.split(" ")[0]} when={fmtRange(r.start, r.end)} emails={!!r.staffEmail}
                    />
                  </form>
                </li>
              );
            })}
          </ul>
        )}
      </section>

      <nav className="tabs section">
        {tabs.map((t) => <Link key={t.key} href={href({ tab: t.key })} scroll={false} className={tab === t.key ? "active" : ""}>{t.label}</Link>)}
      </nav>

      {tab === "calendar" && <CalendarTab month={month} now={now} requests={live} holidays={holidays} tab={tab} types={types} />}
      {tab === "upcoming" && <UpcomingTab now={now} requests={requests} />}
      {tab === "totals" && <TotalsTab requests={requests} staff={staff} year={sp.year && /^\d{4}$/.test(sp.year) ? sp.year : planYear(now)} plan={planYear(now)} month={month} />}
      {tab === "staff" && <StaffTab isAdmin={isAdmin} staff={staff} requests={approved} now={now} edit={sp.edit} confirm={sp.confirm} removed={sp.removed} />}
      {tab === "import" && isAdmin && <ImportTab imported={sp.imported} counts={{ requests: requests.filter((r) => r.source === "sheet").length, staff: staff.length }} />}
    </>
  );
}

/** Says plainly what the last decision did, so a manager never wonders whether it saved. */
function Decided({ id, requests, tab }: { id?: string; requests: TimeOffRequest[]; tab: string }) {
  const r = id ? requests.find((x) => x.id === id) : undefined;
  if (!r) return null;
  const firstName = r.staffName.split(" ")[0];
  const verb = r.status === "approved" ? "Approved" : r.status === "rejected" ? "Not approved" : r.status === "cancelled" ? "Cancelled" : "Set back to waiting";
  const mail = r.status === "approved" || r.status === "rejected"
    ? r.notifiedAt ? `${firstName} was emailed.` : r.staffEmail ? `No email went to ${firstName}.` : `${firstName} has no email, so let them know in person.`
    : "";
  return (
    <div className={`confirm-banner ${r.status}`} role="status">
      <span className="cb-icon" aria-hidden>
        {r.status === "approved"
          ? <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round"><path d="m5 12.5 4.5 4.5L19 7.5" /></svg>
          : <svg viewBox="0 0 24 24" width="18" height="18" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round"><path d="M7 7l10 10M17 7 7 17" /></svg>}
      </span>
      <div>
        <b>{verb}: {r.staffName}, {fmtRange(r.start, r.end)}</b>
        <span>{mail} {tab !== "upcoming" && <Link href="?tab=upcoming">Change it</Link>}</span>
      </div>
    </div>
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
        <table className="upcoming">
          <thead><tr><th>Name</th><th>Type</th><th>Dates</th><th>Days</th><th>Status</th><th>Decided</th><th></th></tr></thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.id}>
                <td><b>{r.staffName}</b>{r.note && <div className="small muted">{r.note}</div>}</td>
                <td className="u-type">{r.type}</td>
                <td className="u-dates">{fmtRange(r.start, r.end)}</td>
                <td className="u-days">{r.days}<span className="phone-only"> day{r.days === 1 ? "" : "s"}</span></td>
                <td className="u-status"><span className={`pill ${r.status}`}>{TIME_OFF_STATUS_LABEL[r.status]}</span></td>
                <td className="small muted u-decided">{r.decidedBy ? `${r.decidedBy}${r.notifiedAt ? " · emailed" : ""}` : "–"}</td>
                <td>
                  <details>
                    <summary className="btn small">Change</summary>
                    <div className="row" style={{ marginTop: 8, gap: 6 }}>
                      {(["approved", "rejected", "cancelled"] as const).filter((d) => d !== r.status).map((d) => (
                        <form key={d} action={decideRequest}>
                          <input type="hidden" name="id" value={r.id} />
                          <input type="hidden" name="decision" value={d} />
                          <input type="hidden" name="back" value="upcoming" />
                          <ConfirmButton className={`btn small ${d === "cancelled" ? "danger" : ""}`} pending="Saving…" confirm={d === "approved" ? "Yes, approve" : d === "rejected" ? "Yes, reject" : "Yes, cancel it"}>
                            {d === "approved" ? "Approve" : d === "rejected" ? "Reject" : "Cancel it"}
                          </ConfirmButton>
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

/** A zero is written out, just quieter, so an empty year never looks like missing numbers. */
const Count = ({ n }: { n: number }) => <span className={n ? undefined : "zero"}>{n}</span>;

function TotalsTab({ requests, staff, year, plan, month }: { requests: TimeOffRequest[]; staff: Member[]; year: string; plan: string; month: string }) {
  const prev = String(Number(year) - 1);
  const counted = totalsByPerson(requests, year);
  const prevDays = new Map(totalsByPerson(requests, prev).map((t) => [t.name, t.days]));
  // Everyone on the roster shows up, so a new year starts as a full list at zero.
  const names = new Set(counted.map((t) => t.name));
  const rows = [
    ...counted,
    ...staff.filter((m) => m.active && !names.has(m.name)).map((m) => ({ name: m.name, requests: 0, days: 0, byType: {} as Record<string, number>, approved: 0, rejected: 0, pending: 0 })),
  ].sort((a, b) => b.days - a.days || (prevDays.get(b.name) ?? 0) - (prevDays.get(a.name) ?? 0) || a.name.localeCompare(b.name));
  const years = [...new Set([plan, ...requests.map((r) => r.start.slice(0, 4))])].filter((y) => y <= plan).sort().reverse();
  const typeCols = [...new Set(rows.flatMap((t) => Object.keys(t.byType)))].sort();
  const max = Math.max(...rows.map((x) => x.days), 1);
  const showPrev = years.includes(prev);
  return (
    <div className="card table-wrap">
      <div className="row" style={{ justifyContent: "space-between" }}>
        <h2 style={{ margin: 0 }}>{year} totals{year < plan && <span className="muted"> · for reference</span>}</h2>
        <div className="seg-links">
          {years.map((y) => <Link key={y} className={y === year ? "active" : ""} href={`?tab=totals&month=${month}&year=${y}`}>{y}</Link>)}
        </div>
      </div>
      <p className="small muted">Approved days, by start date.{showPrev && <> The {prev} column is last year&apos;s total for comparison.</>}</p>
      {rows.length === 0 ? <div className="empty">No time off in {year}.</div> : (
        <table className="totals">
          <thead><tr><th>Name</th><th>Days off</th>{typeCols.map((t) => <th key={t}>{t}</th>)}{showPrev && <th>{prev} total</th>}<th>Requests</th><th>Approved</th><th>Rejected</th><th>Waiting</th></tr></thead>
          <tbody>
            {rows.map((t) => (
              <tr key={t.name}>
                <td><b>{t.name}</b></td>
                <td>
                  <div className="bar-cell"><span className="bar" style={{ width: `${Math.min(100, (t.days / max) * 100)}%` }} /><b>{t.days}</b></div>
                </td>
                {typeCols.map((c) => <td key={c}><Count n={t.byType[c] ?? 0} /></td>)}
                {showPrev && <td className="muted">{prevDays.get(t.name) ?? 0}</td>}
                <td><Count n={t.requests} /></td>
                <td><Count n={t.approved} /></td>
                <td><Count n={t.rejected} /></td>
                <td><Count n={t.pending} /></td>
              </tr>
            ))}
          </tbody>
        </table>
      )}
    </div>
  );
}

type Member = { id: string; name: string; email?: string; phone?: string; active: boolean };

async function StaffTab({ isAdmin, staff, requests, now, edit, confirm, removed }: { isAdmin: boolean; staff: Member[]; requests: TimeOffRequest[]; now: string; edit?: string; confirm?: string; removed?: string }) {
  const users = isAdmin ? await (await store()).listUsers() : [];
  const login = (email?: string) => (email ? users.find((u) => u.email === email) : undefined);
  const active = staff.filter((m) => m.active).sort((a, b) => a.name.localeCompare(b.name));
  const inactive = staff.filter((m) => !m.active).sort((a, b) => a.name.localeCompare(b.name));
  const toInvite = active.filter((m) => {
    const u = login(m.email);
    return m.email && !u?.invitedAt && u?.active !== false;
  });
  const noEmail = active.filter((m) => !m.email);
  const cols = isAdmin ? 6 : 5;

  const signIn = (m: Member) => {
    const u = login(m.email);
    if (!m.email) return <span className="small muted">Needs email</span>;
    if (u?.active === false) return <span className="pill">Paused</span>;
    return (
      <div className="row" style={{ gap: 6, flexWrap: "nowrap" }}>
        {u?.invitedAt ? (
          <span className="pill approved" title={`Invited ${fmtDay(u.invitedAt.slice(0, 10), { month: "short", day: "numeric" })}`}>Invited</span>
        ) : <span className="small muted">Not invited</span>}
        <form action={inviteStaff}>
          <input type="hidden" name="id" value={m.id} />
          <ConfirmButton className="btn ghost small" confirm="Yes, send it" pending="Sending…">{u?.invitedAt ? "Resend" : "Invite"}</ConfirmButton>
        </form>
      </div>
    );
  };

  const editRow = (m: Member) => {
    const f = `edit-${m.id}`;
    return (
      <tr key={m.id} id={`staff-${m.id}`} className="row-focus edit-row">
        <td><input form={f} name="name" type="text" required defaultValue={m.name} aria-label="Full name" /></td>
        <td><input form={f} name="email" type="email" defaultValue={m.email} placeholder="Email" aria-label="Email" autoFocus={!m.email} /></td>
        <td><input form={f} name="phone" type="text" defaultValue={m.phone} placeholder="Phone" aria-label="Phone" /></td>
        <td colSpan={cols - 3}>
          {confirm === "remove" ? (
            <div className="row edit-actions">
              <span className="small">Remove {m.name} for good?</span>
              <form action={removeStaffMember}>
                <input type="hidden" name="id" value={m.id} />
                <button className="btn danger small" type="submit">Yes, remove</button>
              </form>
              <Link className="btn small" href={`?tab=staff&edit=${m.id}#staff-${m.id}`}>Keep</Link>
            </div>
          ) : (
            <div className="row edit-actions">
              <form id={f} action={saveStaffMember}>
                <input type="hidden" name="id" value={m.id} />
                <button className="btn primary small" type="submit">Save</button>
              </form>
              <Link className="btn small" href="?tab=staff">Cancel</Link>
              <form action={setStaffActive}>
                <input type="hidden" name="id" value={m.id} />
                <input type="hidden" name="active" value={m.active ? "off" : "on"} />
                <button className="btn ghost small" type="submit">{m.active ? "Make inactive" : "Make active"}</button>
              </form>
              <Link className="btn ghost small danger" href={`?tab=staff&edit=${m.id}&confirm=remove#staff-${m.id}`}>Remove</Link>
            </div>
          )}
        </td>
      </tr>
    );
  };

  const row = (m: Member) => {
    if (edit === m.id) return editRow(m);
    const next = requests.filter((r) => r.staffName === m.name && r.end >= now).sort((a, b) => a.start.localeCompare(b.start))[0];
    return (
      <tr key={m.id} id={`staff-${m.id}`}>
        <td><b>{m.name}</b></td>
        <td className="small">{m.email ?? <Link className="warn-text" href={`?tab=staff&edit=${m.id}#staff-${m.id}`}>Add email</Link>}</td>
        <td className="small">{m.phone ?? <span className="muted dash">–</span>}</td>
        {m.active && <td className="small">{next ? <><span className="phone-only muted">Next off </span>{fmtRange(next.start, next.end)}</> : <span className="muted dash">–</span>}</td>}
        {m.active && isAdmin && <td>{signIn(m)}</td>}
        {!m.active && <td colSpan={cols - 4} />}
        <td className="actions-cell"><Link className="btn small" href={`?tab=staff&edit=${m.id}#staff-${m.id}`}>Edit</Link></td>
      </tr>
    );
  };

  return (
    <div className="card table-wrap">
      <div className="row" style={{ justifyContent: "space-between", alignItems: "center" }}>
        <h2 style={{ margin: 0 }}>Staff roster <span className="muted">({active.length})</span></h2>
        <div className="row" style={{ gap: 8 }}>
          {isAdmin && toInvite.length > 0 && (
            <form action={inviteStaff}>
              <ConfirmButton className="btn primary small" confirm={`Yes, email ${plural(toInvite.length, "person")}`} pending="Sending…">Invite {plural(toInvite.length, "person")}</ConfirmButton>
            </form>
          )}
          <details className="add">
            <summary className="btn small">+ Add person</summary>
            <div className="card pop">
              <form action={saveStaffMember} className="form-grid">
                <div className="field"><label htmlFor="new-name">Full name</label><input id="new-name" name="name" type="text" required /></div>
                <div className="field"><label htmlFor="new-email">Email</label><input id="new-email" name="email" type="email" /></div>
                <div className="field"><label htmlFor="new-phone">Phone</label><input id="new-phone" name="phone" type="text" /></div>
                <button className="btn primary small" type="submit">Add</button>
              </form>
            </div>
          </details>
        </div>
      </div>
      {removed && <div className="notice good" style={{ marginTop: 10 }}>{removed} was removed.</div>}
      {isAdmin && (toInvite.length > 0 || noEmail.length > 0) && (
        <p className="small muted">
          {toInvite.length > 0 && <>Each gets an email with a link to request time off. </>}
          {noEmail.length > 0 && <>{noEmail.map((m) => m.name).join(", ")} {noEmail.length === 1 ? "needs" : "need"} an email first.</>}
        </p>
      )}
      <table className="roster">
        <thead><tr><th>Name</th><th>Email</th><th>Phone</th><th>Next time off</th>{isAdmin && <th>Sign-in</th>}<th></th></tr></thead>
        <tbody>{active.map(row)}</tbody>
      </table>
      {inactive.length > 0 && (
        <details className="past" open={inactive.some((m) => m.id === edit)}>
          <summary className="small">Inactive ({inactive.length})</summary>
          <table className="roster">
            <tbody>{inactive.map(row)}</tbody>
          </table>
        </details>
      )}
    </div>
  );
}

function ImportTab({ imported, counts }: { imported?: string; counts: { requests: number; staff: number } }) {
  const [r, h, s] = (imported ?? "").split("-");
  return (
    <div className="card" style={{ maxWidth: 640 }}>
      <h2>Bring in the old sheets</h2>
      {imported && <div className="notice good">Imported {plural(Number(r), "request")}, {plural(Number(s), "person")}.</div>}
      <p className="muted">
        A one-time move from the INTERNAL SF Floor Staff Time-Off sheet. Upload the <b>time-off-import.json</b> file from the project
        folder. After this, the app is the source of record and the sheet and Google Form can be retired.
      </p>
      <p className="small muted">
        Running it again replaces the earlier imported requests. Requests made in the app are never touched. Right now the app has{" "}
        {plural(counts.requests, "imported request")}, {plural(counts.staff, "person")} on the roster.
      </p>
      <form action={importFromSheets}>
        <input type="file" name="file" accept="application/json,.json" required />
        <button className="btn primary" type="submit" style={{ marginTop: 12 }}>Import</button>
      </form>
    </div>
  );
}
