import Link from "next/link";
import { requireMenu } from "@/lib/access";
import { getSettings } from "@/lib/settings";
import {
  athleticsMembers, athleticsSummary, isConfigured, recentAthleticsCheckins, type AthleticsMemberRow, type CheckinRow,
} from "@/lib/athletics";
import { daysAgo, fmtDay, fmtTime, initials, relDay } from "@/lib/athleticsFormat";
import { DataError } from "@/components/Kpi";

export const metadata = { title: "Athletics · Signature Fitness" };

const n = (v: number) => v.toLocaleString("en-US");
const NEW_DAYS = 14;

export default async function AthleticsPage({ searchParams }: { searchParams: Promise<{ q?: string }> }) {
  const user = await requireMenu("athletics");
  const q = ((await searchParams).q ?? "").trim().slice(0, 60);
  const { athletics: a } = await getSettings();
  const isAdmin = user.role === "admin";

  const head = (sub?: React.ReactNode) => (
    <div className="page-head">
      <div>
        <div className="eyebrow">Members</div>
        <h1>Athletics</h1>
        <div className="muted">{sub ?? "From ABC"}</div>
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
          <h2>Pick the Athletics memberships</h2>
          <p className="muted" style={{ marginTop: 0 }}>
            The app needs to know which ABC membership types count as Athletics before it can list anyone.
          </p>
          {isAdmin ? (
            <Link className="btn primary" href="/settings#athletics">Choose on App Settings</Link>
          ) : (
            <p className="small muted" style={{ margin: 0 }}>An admin sets this on App Settings.</p>
          )}
        </div>
      </>
    );
  }

  let data;
  try {
    data = await Promise.all([athleticsSummary(a), athleticsMembers(a, q), recentAthleticsCheckins(a)]);
  } catch (err) {
    console.error("[athletics] BigQuery error", err);
    return (<>{head()}<DataError what="Athletics members" /></>);
  }
  const [s, members, checkins] = data;
  const updated = s.loadedAt
    ? new Date(s.loadedAt).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" })
    : null;

  return (
    <>
      {head(<>From ABC · members refresh each morning, check-ins hourly{updated && <> · members loaded {updated}</>}</>)}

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
            <div className="small muted">{n(s.total)} Athletics records in ABC</div>
          </div>
          <div className="card stat">
            <div className="label">In this week</div>
            <div className="value">{n(s.in7)}</div>
            <div className="small muted">active members who checked in, last 7 days</div>
          </div>
          <div className="card stat">
            <div className="label">Not in this week</div>
            <div className="value">{n(Math.max(0, s.active - s.in7))}</div>
            <div className="small muted">active members with no check-in in 7 days</div>
          </div>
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
