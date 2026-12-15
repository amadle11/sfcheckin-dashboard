import { Suspense } from "react";
import { SkeletonRow } from "@/components/Skeleton";
import Link from "next/link";
import { redirect } from "next/navigation";
import { getAccess, homeFor, isEnabled } from "@/lib/access";
import { COMING_SOON, pageByKey } from "@/lib/pages";
import { store } from "@/lib/store";
import { byPriority, canView, isOpen } from "@/lib/projects";
import { dailyCounts, recentCounts, yearToDate } from "@/lib/bigquery";
import { memberSummary } from "@/lib/members";
import { athleticsSummary, isConfigured } from "@/lib/athletics";
import { rangeDates, shortDate } from "@/lib/dates";
import { Kpi, DataError, pct, n } from "@/components/Kpi";
import { Trend } from "@/components/Charts";
import { ProjectCard } from "@/components/ItemBits";
import type { AppSettings, AppUser } from "@/lib/types";
import { addDays, covers, fmtDay, fmtRange, loadTimeOff, today } from "@/lib/timeOff";
import HomeHero, { Avatars, type DayOut, type Person } from "@/components/HomeHero";
import type { TimeOffRequest } from "@/lib/types";

export const metadata = { title: "Home · Signature Fitness" };

// Home: a row per area this person can open (each loads on its own, so one slow source
// doesn't take the page down), then what's coming next.
export default async function Overview() {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can("dashboard")) redirect(homeFor(access));
  const { user, settings, can } = access;
  const soon = COMING_SOON.filter((c) => { const p = pageByKey(c.key); return !p || !isEnabled(p, settings); });
  const date = new Date().toLocaleDateString("en-US", { weekday: "long", month: "long", day: "numeric", timeZone: "America/New_York" });

  const manage = can("time-off-manage");
  const floor = manage ? await floorToday() : null;
  const hour = Number(new Date().toLocaleString("en-US", { hour: "numeric", hour12: false, timeZone: "America/New_York" }));
  const greeting = hour < 12 ? "Good morning" : hour < 17 ? "Good afternoon" : "Good evening";
  const time = new Date().toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });

  return (
    <>
      <HomeHero
        greeting={greeting}
        firstName={user.name.split(" ")[0]}
        dateLabel={date}
        time={time}
        manage={manage && !!floor}
        waiting={floor?.waiting ?? []}
        outToday={floor?.outToday ?? []}
        week={floor?.week ?? []}
      />

      {floor && <WeekStrip week={floor.week} />}
      {floor && floor.pending.length > 0 && <NeedsYou pending={floor.pending} />}

      {can("checkin") && <Suspense fallback={<SkeletonRow title="Check-In" />}><CheckInRow /></Suspense>}
      {can("athletics") && <Suspense fallback={<SkeletonRow title="Athletics" />}><AthleticsRow settings={settings} /></Suspense>}
      {can("projects") && <Suspense fallback={<SkeletonRow title="Priority projects" />}><ProjectsRow user={user} /></Suspense>}

      {soon.length > 0 && (
        <section className="ov-row roadmap">
          <div className="ov-head"><h2>What&apos;s coming</h2><span className="ov-sub">Next in the app</span></div>
          <div className="road-grid">
            {soon.map((c, i) => (
              <div key={c.key} className="road-card spot" style={{ "--i": i } as React.CSSProperties}>
                <span className="road-n">{String(i + 1).padStart(2, "0")}</span>
                <b>{c.label}</b>
                <span className="road-note">{c.note}</span>
                <span className="road-tag">Planned</span>
              </div>
            ))}
          </div>
        </section>
      )}
    </>
  );
}

const shortName = (name: string) => {
  const [a, b] = name.trim().split(/\s+/);
  return b ? `${a} ${b[0]}.` : a;
};
const person = (name: string): Person => ({ name, short: shortName(name) });

/** Today's floor numbers for managers, worked out the same way as on Floor Staff › Manage. */
async function floorToday() {
  try {
    const { requests } = await loadTimeOff();
    const now = today();
    const pending = requests.filter((r) => r.status === "pending").sort((a, b) => a.start.localeCompare(b.start));
    const approved = requests.filter((r) => r.status === "approved");
    const uniq = (rs: TimeOffRequest[]) => [...new Set(rs.map((r) => r.staffName))].map(person);
    const week: DayOut[] = Array.from({ length: 7 }, (_, i) => {
      const d = addDays(now, i);
      return {
        date: d,
        dow: fmtDay(d, { weekday: "short" }),
        day: fmtDay(d, { day: "numeric" }),
        today: i === 0,
        people: uniq(approved.filter((r) => covers(r, d))),
      };
    });
    return {
      pending,
      waiting: pending.map((r) => ({ ...person(r.staffName), when: fmtRange(r.start, r.end) })),
      outToday: uniq(approved.filter((r) => covers(r, now))),
      week,
    };
  } catch (err) {
    console.error("[overview] floor staff", err);
    return null;
  }
}

/** The next seven days as columns: who's off each day, today first. */
function WeekStrip({ week }: { week: DayOut[] }) {
  return (
    <section className="ov-row">
      <div className="ov-head">
        <h2>Who&apos;s off this week</h2>
        <Link href="/time-off/manage" className="ov-link">Calendar <span aria-hidden>→</span></Link>
      </div>
      <div className="week">
        {week.map((d, i) => (
          <div key={d.date} className={`wk-day${d.today ? " today" : ""}${d.people.length ? "" : " clear"}`} style={{ "--i": i } as React.CSSProperties}>
            <div className="wk-head"><span>{d.today ? "Today" : d.dow}</span><b>{d.day}</b></div>
            {d.people.length === 0 ? (
              <span className="wk-none">Full team</span>
            ) : (
              <ul>
                {d.people.map((p) => <li key={p.name}><Avatars people={[p]} max={1} /><span>{p.short}</span></li>)}
              </ul>
            )}
          </div>
        ))}
      </div>
    </section>
  );
}

/** Requests waiting, oldest dates first, each one tap from the approval card. */
function NeedsYou({ pending }: { pending: TimeOffRequest[] }) {
  return (
    <section className="ov-row">
      <div className="ov-head">
        <h2>Needs you</h2>
        <Link href="/time-off/manage#approvals" className="ov-link">Review all <span aria-hidden>→</span></Link>
      </div>
      <div className="needs">
        {pending.slice(0, 4).map((r) => (
          <Link key={r.id} href="/time-off/manage#approvals" className="need spot">
            <Avatars people={[person(r.staffName)]} max={1} tone="red" />
            <span className="need-who"><b>{r.staffName}</b><span>{r.type} · {r.days} day{r.days === 1 ? "" : "s"}</span></span>
            <span className="need-when">{fmtRange(r.start, r.end)}</span>
            <span className="need-go" aria-hidden>Review →</span>
          </Link>
        ))}
      </div>
    </section>
  );
}

function Row({ title, href, children }: { title: string; href: string; children: React.ReactNode }) {
  return (
    <section className="ov-row">
      <div className="ov-head">
        <h2>{title}</h2>
        <Link href={href} className="ov-link">Open <span aria-hidden>→</span></Link>
      </div>
      {children}
    </section>
  );
}

async function CheckInRow() {
  const { start, end } = rangeDates("30d");
  // Started together with the rest, but allowed to fail on its own.
  const membersP = memberSummary().catch(() => null);
  let data;
  try {
    data = await Promise.all([recentCounts(), yearToDate(), dailyCounts(start, end)]);
  } catch (err) {
    console.error("[overview] check-in", err);
    return <Row title="Check-In" href="/checkin"><DataError what="check-ins" /></Row>;
  }
  const [recent, ytd, daily] = data;
  const [prev, cur] = ytd.years.slice(-2);
  const members = await membersP;
  const trend = daily.map((d) => ({ day: shortDate(d.date), checkins: d.checkins }));
  return (
    <Row title="Check-In" href="/checkin">
      <div className="ov-grid">
        <div className="grid grid-2x">
          <Kpi label="Today" value={n(recent.today)} accent />
          <Kpi label="Last 7 days" value={n(recent.last7)} change={pct(recent.last7, recent.prior7)} note="vs prior 7" />
          {cur && <Kpi label={`${cur.year} to date`} value={n(cur.checkins)} change={prev ? pct(cur.checkins, prev.checkins) : null} note={prev ? `vs ${prev.year}` : undefined} />}
          {cur && <Kpi label="Unique members YTD" value={n(cur.uniqueMembers)} change={prev ? pct(cur.uniqueMembers, prev.uniqueMembers) : null} note={prev ? `vs ${prev.year}` : undefined} />}
          {members && <Kpi label="Active members" value={n(members.active)} note={`${members.joinsMonth - members.endedMonth >= 0 ? "+" : ""}${n(members.joinsMonth - members.endedMonth)} net this month`} />}
          {members && <Kpi label="Ghost members" value={n(members.ghosts)} note="30+ days, no visit" href="/checkin?tab=members" />}
        </div>
        <div className="card card-col">
          <div className="card-head"><h3>Last 30 days</h3><span className="legend-inline"><i className="sw red" />Check-ins per day</span></div>
          <div className="chart-fill"><Trend rows={trend} x="day" y="checkins" height="100%" /></div>
        </div>
      </div>
    </Row>
  );
}

async function AthleticsRow({ settings }: { settings: AppSettings }) {
  const a = settings.athletics;
  if (!isConfigured(a)) return null;
  const s = await athleticsSummary(a).catch((err) => { console.error("[overview] athletics", err); return null; });
  return (
    <Row title="Athletics" href="/athletics">
      {!s ? <DataError what="Athletics" /> : (
        <div className="grid grid-4">
          <Kpi label="New this month" value={n(s.joinsMonth)} note={`${n(s.joins30)} in 30 days`} accent />
          <Kpi label="Active" value={n(s.active)} />
          <Kpi label="In this week" value={n(s.in7)} note={`${s.active ? Math.round((s.in7 / s.active) * 100) : 0}% of active`} />
          <Kpi label="Not in this week" value={n(Math.max(0, s.active - s.in7))} />
        </div>
      )}
    </Row>
  );
}

async function ProjectsRow({ user }: { user: AppUser }) {
  const items = (await (await store()).listItems()).filter((i) => canView(user, i) && isOpen(i) && i.type === "project").sort(byPriority);
  const top = items.filter((i) => i.visibility === "team").slice(0, 6);
  return (
    <Row title="Priority projects" href="/projects">
      {top.length ? <div className="strip">{top.map((i) => <ProjectCard key={i.id} item={i} />)}</div> : <div className="empty">No open projects.</div>}
    </Row>
  );
}
