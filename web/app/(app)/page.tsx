import { Suspense } from "react";
import { SkeletonRow } from "@/components/Skeleton";
import Link from "next/link";
import { redirect } from "next/navigation";
import { getAccess, homeFor, isEnabled } from "@/lib/access";
import { store } from "@/lib/store";
import { byPriority, canView, isOpen } from "@/lib/projects";
import { coverage, dailyCounts, recentCounts, yearToDate } from "@/lib/bigquery";
import { currentMembers, ghostList, memberSummary } from "@/lib/members";
import { athleticsSummary, isConfigured } from "@/lib/athletics";
import { rangeDates, shortDate } from "@/lib/dates";
import { Kpi, DataError, pct, n } from "@/components/Kpi";
import { Trend } from "@/components/Charts";
import { ProjectCard } from "@/components/ItemBits";
import type { AppSettings, AppUser } from "@/lib/types";
import { addDays, covers, fmtDay, loadTimeOff, today } from "@/lib/timeOff";
import HomeHero, { type DayOut, type Off, type Person } from "@/components/HomeHero";
import type { TimeOffRequest } from "@/lib/types";

export const metadata = { title: "Home · Signature Fitness" };

// Home: a row per area this person can open (each loads on its own, so one slow source
// doesn't take the page down), then what's coming next.
export default async function Overview() {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can("dashboard")) redirect(homeFor(access));
  const { user, settings, can } = access;
  const date = new Date().toLocaleDateString("en-US", { weekday: "long", month: "long", day: "numeric", timeZone: "America/New_York" });

  const floorOk = can("time-off") || can("time-off-manage");
  const floor = floorOk ? await floorToday() : null;
  const time = new Date().toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });
  const floorHref = can("time-off-manage") ? "/time-off/manage" : "/time-off";

  return (
    <>
      <HomeHero dateLabel={date} time={time} off={floor ? floor.outToday : null} week={floor?.week ?? []}
        href={floor ? floorHref : undefined} title={`Welcome, ${user.name.split(" ")[0]}`}
        tall={!can("checkin") && !can("athletics") && !can("projects")} />

      {can("checkin") && <Suspense fallback={<SkeletonRow title="Check-ins" />}><CheckInRow /></Suspense>}
      {can("athletics") && <Suspense fallback={<SkeletonRow title="Athletics" />}><AthleticsRow settings={settings} /></Suspense>}
      {can("projects") && <Suspense fallback={<SkeletonRow title="Priority projects" />}><ProjectsRow user={user} /></Suspense>}
    </>
  );
}

const shortName = (name: string) => {
  const [a, b] = name.trim().split(/\s+/);
  return b ? `${a} ${b[0]}.` : a;
};
const person = (name: string): Person => ({ name, short: shortName(name) });

/** Who's off today (with type and return day) and on each of the next seven days. Approved time off only. */
async function floorToday() {
  try {
    const { requests } = await loadTimeOff();
    const now = today();
    const approved = requests.filter((r) => r.status === "approved");
    const uniq = (rs: TimeOffRequest[]) => [...new Set(rs.map((r) => r.staffName))].map(person);
    const byName = new Map<string, TimeOffRequest>();
    for (const r of approved.filter((r) => covers(r, now))) {
      const had = byName.get(r.staffName);
      if (!had || r.end > had.end) byName.set(r.staffName, r);
    }
    const outToday: Off[] = [...byName.values()]
      .sort((x, y) => x.end.localeCompare(y.end) || x.staffName.localeCompare(y.staffName))
      .map((r) => ({ ...person(r.staffName), type: r.type, back: fmtDay(addDays(r.end, 1), { weekday: "short", month: "short", day: "numeric" }) }));
    const week: DayOut[] = Array.from({ length: 7 }, (_, i) => {
      const d = addDays(now, i + 1);
      return { date: d, dow: fmtDay(d, { weekday: "short" }), day: fmtDay(d, { day: "numeric" }), today: false, people: uniq(approved.filter((r) => covers(r, d))) };
    });
    return { outToday, week };
  } catch (err) {
    console.error("[overview] floor staff", err);
    return null;
  }
}


function Row({ title, href, children }: { title: string; href: string; children: React.ReactNode }) {
  return (
    <section className="ov-row">
      <div className="ov-head">
        <h2>{title}</h2>
        <Link href={href} className="ov-link">Open</Link>
      </div>
      {children}
    </section>
  );
}

async function CheckInRow() {
  const { start, end } = rangeDates("30d");
  // Started together with the rest, but allowed to fail on its own.
  const membersP = (async () => {
    const [flow, active, c] = await Promise.all([memberSummary(), currentMembers(), coverage()]);
    return { ...flow, active, ghosts: c ? (await ghostList(c.max, 30)).length : 0 };
  })().catch(() => null);
  let data;
  try {
    data = await Promise.all([recentCounts(), yearToDate(), dailyCounts(start, end)]);
  } catch (err) {
    console.error("[overview] check-in", err);
    return <Row title="Check-ins" href="/checkin"><DataError what="check-ins" /></Row>;
  }
  const [recent, ytd, daily] = data;
  const [prev, cur] = ytd.years.slice(-2);
  const members = await membersP;
  const trend = daily.map((d) => ({ day: shortDate(d.date), checkins: d.checkins }));
  return (
    <Row title="Check-ins" href="/checkin">
      <div className="ov-grid">
        <div className="grid grid-2x">
          <Kpi label="Today" value={n(recent.today)} accent />
          <Kpi label="Last 7 days" value={n(recent.last7)} change={pct(recent.last7, recent.prior7)} note="vs prior 7" />
          {cur && <Kpi label={`${cur.year} to date`} value={n(cur.checkins)} change={prev ? pct(cur.checkins, prev.checkins) : null} note={prev ? `vs ${prev.year}` : undefined} />}
          {cur && <Kpi label="Unique members YTD" value={n(cur.uniqueMembers)} change={prev ? pct(cur.uniqueMembers, prev.uniqueMembers) : null} note={prev ? `vs ${prev.year}` : undefined} />}
          {members && <Kpi label="Active members" value={n(members.active)} note={`${members.joinsMonth - members.endedMonth >= 0 ? "+" : ""}${n(members.joinsMonth - members.endedMonth)} net this month`} />}
          {members && <Kpi label="Ghost members" value={n(members.ghosts)} note="30+ days, no visit" href="/checkin?tab=ghosts" />}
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
