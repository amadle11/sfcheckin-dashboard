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
import { addDays, covers, fmtDay, loadTimeOff, today } from "@/lib/timeOff";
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

  const floorOk = can("time-off") || can("time-off-manage");
  const floor = floorOk ? await floorToday() : null;
  const hour = Number(new Date().toLocaleString("en-US", { hour: "numeric", hour12: false, timeZone: "America/New_York" }));
  const greeting = hour < 12 ? "Good morning" : hour < 17 ? "Good afternoon" : "Good evening";
  const time = new Date().toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });
  const line = floor
    ? floor.outToday.length
      ? `${floor.outToday.map((p) => p.short).join(", ")} ${floor.outToday.length === 1 ? "is" : "are"} off today.`
      : "The whole floor team is in today."
    : undefined;
  const floorHref = can("time-off-manage") ? "/time-off/manage" : "/time-off";

  return (
    <>
      <HomeHero greeting={greeting} firstName={user.name.split(" ")[0]} dateLabel={date} time={time} line={line} />

      <section className="ov-row">
        <div className="ov-head"><h2>Around the gym</h2></div>
        <div className="areas">
          {floor && (
            <Link href={floorHref} className="area area-floor spot">
              <span className="area-top"><span className="area-name">Floor staff</span><span className="area-go" aria-hidden>→</span></span>
              <span className="area-stat"><b data-count="">{floor.outToday.length}</b> off today</span>
              <span className="area-people">{floor.outToday.length ? <><Avatars people={floor.outToday} max={5} /><span className="muted">{floor.outToday.map((p) => p.short).join(", ")}</span></> : <span className="muted">Full team in</span>}</span>
              <span className="mini-week" aria-label={floor.week.map((d) => `${d.dow}: ${d.people.length} off`).join(", ")}>
                {floor.week.map((d) => (
                  <span key={d.date} className={`mw${d.today ? " now" : ""}`}>
                    <i>{d.today ? "Today" : d.dow}</i>
                    <b>{d.people.length}</b>
                  </span>
                ))}
              </span>
            </Link>
          )}
          {soon.map((c) => (
            <div key={c.key} className="area soon">
              <span className="area-top"><span className="area-name">{c.label}</span><span className="area-tag">Coming soon</span></span>
              <span className="area-note">{c.note}</span>
            </div>
          ))}
        </div>
      </section>

      {can("checkin") && <Suspense fallback={<SkeletonRow title="Check-In" />}><CheckInRow /></Suspense>}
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

/** Who's off today and each of the next seven days (approved time off only). */
async function floorToday() {
  try {
    const { requests } = await loadTimeOff();
    const now = today();
    const approved = requests.filter((r) => r.status === "approved");
    const uniq = (rs: TimeOffRequest[]) => [...new Set(rs.map((r) => r.staffName))].map(person);
    const week: DayOut[] = Array.from({ length: 7 }, (_, i) => {
      const d = addDays(now, i);
      return { date: d, dow: fmtDay(d, { weekday: "short" }), day: fmtDay(d, { day: "numeric" }), today: i === 0, people: uniq(approved.filter((r) => covers(r, d))) };
    });
    return { outToday: week[0].people, week };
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
