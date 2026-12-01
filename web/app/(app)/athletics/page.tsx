import Link from "next/link";
import { requirePage } from "@/lib/access";
import { getSettings } from "@/lib/settings";
import {
  athleticsMembers, athleticsSummary, athleticsWeekly, isConfigured, recentAthleticsCheckins, type AthleticsMemberRow, type CheckinRow,
} from "@/lib/athletics";
import { daysAgo, fmtDay, fmtTime, initials, relDay } from "@/lib/athleticsFormat";
import { DataError } from "@/components/Kpi";
import { GroupedBars } from "@/components/Charts";
import { shortDate } from "@/lib/dates";

export const metadata = { title: "Athletics · Signature Fitness" };

const n = (v: number) => v.toLocaleString("en-US");
const NEW_DAYS = 14;

export default async function AthleticsPage({ searchParams }: { searchParams: Promise<{ q?: string }> }) {
  const user = await requirePage("athletics");
  const q = ((await searchParams).q ?? "").trim().slice(0, 60);
  const { athletics: a } = await getSettings();
  const isAdmin = user.role === "admin";

  const head = (sub?: React.ReactNode) => (
    <div className="page-head">
      <div>
        <div className="crumb"><Link href="/checkin">Check-In</Link> /</div>
        <h1>Athletics</h1>
        <div className="muted">{sub ?? "ABC"}</div>
      </div>
      {isConfigured(a) && (
        <form className="row ath-search" role="search">
          <input type="search" name="q" defaultValue={q} placeholder="Find a member" aria-label="Find an Athletics member" />
          <button className="btn" type="submit">Search</button>
        </form>
      )}
    </div>
  );

  if (!isConfigured(a)) {
    return (
      <>
        {head()}
        <div className="card ath-setup">
          <h2>Choose the Athletics memberships</h2>
          {isAdmin ? (
            <Link className="btn primary" href="/settings#athletics">Open Settings</Link>
          ) : (
            <p className="small muted" style={{ margin: 0 }}>An admin needs to set this up in Settings.</p>
          )}
        </div>
      </>
    );
  }

  let data;
  try {
    data = await Promise.all([athleticsSummary(a), athleticsMembers(a, q), recentAthleticsCheckins(a), athleticsWeekly(a)]);
  } catch (err) {
    console.error("[athletics] BigQuery error", err);
    return (<>{head()}<DataError what="Athletics members" /></>);
  }
  const [s, members, checkins, weekly] = data;
  const weekRows = weekly.map((w) => ({ week: shortDate(w.week), checkins: w.checkins, members: w.members }));
  const updated = s.loadedAt
    ? new Date(s.loadedAt).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" })
    : null;

  return (
    <>
      {head(<>ABC{updated && <> · updated {updated}</>}</>)}

      {!q && (
        <div className="grid grid-4 stat-row">
          <div className="card stat hot">
            <div className="label">New this month</div>
            <div className="value">{n(s.joinsMonth)}</div>
            <div className="small muted">{n(s.joins30)} in the last 30 days</div>
          </div>
          <div className="card stat">
            <div className="label">Active members</div>
            <div className="value">{n(s.active)}</div>
            <div className="small muted">{n(s.total)} all time</div>
          </div>
          <div className="card stat">
            <div className="label">In this week</div>
            <div className="value">{n(s.in7)}</div>
            <div className="small muted">checked in, last 7 days</div>
          </div>
          <div className="card stat">
            <div className="label">Not in this week</div>
            <div className="value">{n(Math.max(0, s.active - s.in7))}</div>
            <div className="small muted">no check-in, last 7 days</div>
          </div>
        </div>
      )}

      {!q && (
        <div className="card stat-row">
          <div className="card-head">
            <h3>Weekly check-ins</h3>
          </div>
          <GroupedBars rows={weekRows} x="week" height={220} series={[
            { key: "checkins", label: "Check-ins", color: "#141414" },
            { key: "members", label: "Members", color: "#ed1b2f" },
          ]} />
        </div>
      )}

      <div className="ath-layout">
        <section className="card ath-list">
          <div className="ath-list-head">
            <h2>{q ? `Members matching "${q}"` : "Newest members"}</h2>
            {q && <Link className="small" href="/athletics">Clear search</Link>}
          </div>
          {members.length === 0 ? (
            <div className="empty">{q ? "No Athletics members match that." : "No Athletics members yet."}</div>
          ) : (
            <ol className="mlist">{members.map((m) => <MemberLine key={m.memberId} m={m} />)}</ol>
          )}
        </section>

        <aside className="card ath-feed">
          <h2>Latest check-ins</h2>
          <Feed rows={checkins} />
        </aside>
      </div>
    </>
  );
}

function MemberLine({ m }: { m: AthleticsMemberRow }) {
  const joinedAgo = daysAgo(m.signDate);
  const isNew = joinedAgo != null && joinedAgo <= NEW_DAYS;
  return (
    <li>
      <Link href={`/athletics/${encodeURIComponent(m.memberId)}`} className={`mline${m.active ? "" : " inactive"}`}>
        <span className={`avatar${isNew ? " new" : ""}`} aria-hidden>{initials(m.name)}</span>
        <span className="who">
          <b>{m.name}</b>
          <span className="small muted">{m.type}{!m.active && m.status && <> · {m.status}</>}</span>
        </span>
        <span className="joined">
          {isNew && <span className="pill new">New</span>}
          <span className="small">{m.signDate ? `Joined ${fmtDay(m.signDate, (joinedAgo ?? 0) > 300)}` : ""}</span>
        </span>
        <span className="visits" title="Check-ins in the last 30 days">
          <span className="num">{m.visits30}</span>
          <span className="small muted">in 30 days</span>
        </span>
        <span className="last small muted">Last in: {relDay(m.lastCheckin)}</span>
      </Link>
    </li>
  );
}

function Feed({ rows }: { rows: CheckinRow[] }) {
  if (!rows.length) return <div className="empty">No Athletics check-ins in the last two weeks.</div>;
  const days = new Map<string, CheckinRow[]>();
  for (const r of rows) days.set(r.at.slice(0, 10), [...(days.get(r.at.slice(0, 10)) ?? []), r]);
  return (
    <div className="feed">
      {[...days].map(([d, list]) => (
        <div key={d}>
          <div className="feed-day">{relDay(d)}</div>
          {list.map((r, i) => (
            <Link key={i} href={`/athletics/${encodeURIComponent(r.memberId)}`} className="feed-row">
              <span className="t">{fmtTime(r.at)}</span>
              <span>{r.name}</span>
            </Link>
          ))}
        </div>
      ))}
    </div>
  );
}
