import { Suspense } from "react";
import { SkeletonBlock, SkeletonCards } from "@/components/Skeleton";
import Link from "next/link";
import { requirePage } from "@/lib/access";
import {
  dailyCounts, monthlyByYear, rangeReport, recentCounts, topMembers, visitFrequency, weekHourHeat, yearToDate,
} from "@/lib/bigquery";
import { ghostMembers, lookupMembers, memberSummary, type MemberRow } from "@/lib/members";
import { MONTHS, RANGES, priorRange, rangeDates, shortDate, type RangeKey } from "@/lib/dates";
import { Kpi, DataError, pct, n } from "@/components/Kpi";
import { Bars, Trend, YearLines } from "@/components/Charts";
import Heatmap from "@/components/Heatmap";

export const metadata = { title: "Check-In · Signature Fitness" };

type Tab = "overview" | "yoy" | "members";
const TABS: { key: Tab; label: string }[] = [
  { key: "overview", label: "Overview" },
  { key: "yoy", label: "Year over year" },
  { key: "members", label: "Members" },
];

const hourLabel = (h: number) => (h === 0 ? "12a" : h < 12 ? `${h}a` : h === 12 ? "12p" : `${h - 12}p`);

export default async function CheckInPage({ searchParams }: { searchParams: Promise<{ range?: string; metric?: string; tab?: string; q?: string }> }) {
  await requirePage("checkin");
  const sp = await searchParams;
  const tab: Tab = TABS.some((t) => t.key === sp.tab) ? (sp.tab as Tab) : "overview";
  const range: RangeKey = (sp.range && sp.range in RANGES ? sp.range : "30d") as RangeKey;

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Check-In</h1>
          <div className="muted">ABC · hourly<Suspense fallback={null}><Updated /></Suspense></div>
        </div>
        {tab === "overview" && (
          <nav className="pills" aria-label="Date range">
            {(Object.keys(RANGES) as RangeKey[]).map((k) => (
              <Link key={k} href={`?range=${k}`} className={k === range ? "on" : ""}>{RANGES[k]}</Link>
            ))}
          </nav>
        )}
      </div>

      <nav className="tabs">
        {TABS.map((t) => (
          <Link key={t.key} href={t.key === "overview" ? `?range=${range}` : `?tab=${t.key}`} className={tab === t.key ? "active" : ""}>{t.label}</Link>
        ))}
      </nav>

      <Suspense key={`${tab}-${range}-${sp.metric ?? ""}-${sp.q ?? ""}`} fallback={<><SkeletonCards /><div style={{ height: 16 }} /><SkeletonBlock /></>}>
        {tab === "overview" && <Overview range={range} />}
        {tab === "yoy" && <YearOverYear metric={sp.metric} />}
        {tab === "members" && <Members q={(sp.q ?? "").trim().slice(0, 60)} />}
      </Suspense>
    </>
  );
}

async function Updated() {
  const recent = await recentCounts().catch(() => null);
  if (!recent?.lastLoaded) return null;
  const at = new Date(recent.lastLoaded).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });
  return <> · updated {at}</>;
}

async function Overview({ range }: { range: RangeKey }) {
  const { start, end } = rangeDates(range);
  const prior = priorRange(start, end);
  let data;
  try {
    data = await Promise.all([
      rangeReport(start, end), rangeReport(prior.start, prior.end), dailyCounts(start, end),
      weekHourHeat(start, end), visitFrequency(start, end), topMembers(start, end, 25),
    ]);
  } catch (err) {
    console.error("[checkin] BigQuery error", err);
    return <DataError what="check-ins" />;
  }
  const [cur, prev, daily, heat, freq, top] = data;
  const perDay = (r: typeof cur) => r.checkins / Math.max(r.days, 1);
  const perMember = (r: typeof cur) => r.checkins / Math.max(r.uniqueMembers, 1);
  const vs = "vs prior period";

  const trend = daily.map((d, i) => {
    const win = daily.slice(Math.max(0, i - 6), i + 1);
    return { day: shortDate(d.date), checkins: d.checkins, avg: Math.round(win.reduce((s, x) => s + x.checkins, 0) / win.length) };
  });
  const hours = cur.byHour.map((h) => ({ hour: hourLabel(h.hour), checkins: h.checkins }));
  const freqMax = Math.max(...freq.map((f) => f.members), 1);
  const freqTotal = freq.reduce((s, f) => s + f.members, 0) || 1;

  return (
    <>
      <p className="range-note">{shortDate(start)} – {shortDate(end)}, {start.slice(0, 4)}</p>
      <div className="grid grid-4">
        <Kpi label="Check-ins" value={n(cur.checkins)} change={pct(cur.checkins, prev.checkins)} note={vs} accent />
        <Kpi label="Unique members" value={n(cur.uniqueMembers)} change={pct(cur.uniqueMembers, prev.uniqueMembers)} note={vs} />
        <Kpi label="Avg per day" value={n(perDay(cur))} change={pct(perDay(cur), perDay(prev))} note={vs} />
        <Kpi label="Visits per member" value={perMember(cur).toFixed(1)} change={pct(perMember(cur), perMember(prev))} note={vs} />
      </div>

      <div className="card section">
        <div className="card-head"><h3>Daily check-ins</h3><span className="legend-inline"><i className="sw red" />Check-ins <i className="sw ink" />7-day avg</span></div>
        <Trend rows={trend} x="day" y="checkins" avg={daily.length > 14 ? "avg" : undefined} height={260} />
      </div>

      <div className="grid grid-2 section">
        <div className="card"><div className="card-head"><h3>By day of week</h3></div><Bars rows={cur.byWeekday} x="day" y="checkins" highlight="max" /></div>
        <div className="card"><div className="card-head"><h3>By hour</h3></div><Bars rows={hours} x="hour" y="checkins" highlight="max" /></div>
      </div>

      <div className="card section">
        <div className="card-head"><h3>Busiest times</h3><span className="small muted">Avg check-ins per hour</span></div>
        <Heatmap cells={heat} />
      </div>

      <div className="grid grid-2 section">
        <div className="card table-wrap">
          <div className="card-head"><h3>Visit frequency</h3><span className="small muted">Members by visits in range</span></div>
          <table className="dense">
            <thead><tr><th>Visits</th><th className="num">Members</th><th className="num">Share</th><th></th></tr></thead>
            <tbody>
              {freq.map((f) => (
                <tr key={f.band}>
                  <td>{f.band}</td>
                  <td className="num">{n(f.members)}</td>
                  <td className="num muted">{((f.members / freqTotal) * 100).toFixed(0)}%</td>
                  <td style={{ width: "40%" }}><span className="hbar" style={{ width: `${(f.members / freqMax) * 100}%` }} /></td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
        <div className="card card-col">
          <div className="card-head"><h3>Most frequent</h3><span className="small muted">Top 25</span></div>
          <div className="scroll-fill">
            <table className="dense">
              <thead><tr><th>#</th><th>Member</th><th className="num">Visits</th><th className="num">Last in</th></tr></thead>
              <tbody>
                {top.map((m, i) => (
                  <tr key={i}><td className="muted">{i + 1}</td><td>{m.name}</td><td className="num"><b>{n(m.visits)}</b></td><td className="num muted">{m.last ? shortDate(m.last) : ""}</td></tr>
                ))}
              </tbody>
            </table>
          </div>
        </div>
      </div>
    </>
  );
}

async function YearOverYear({ metric: m }: { metric?: string }) {
  const metric = m === "total" || m === "members" ? m : "avg";
  let data;
  try {
    data = await Promise.all([yearToDate(), monthlyByYear()]);
  } catch (err) {
    console.error("[checkin] BigQuery error", err);
    return <DataError what="check-ins" />;
  }
  const [ytd, monthly] = data;
  const [prev, cur] = ytd.years.slice(-2);
  const avg = (y?: { checkins: number; days: number }) => (y ? y.checkins / Math.max(y.days, 1) : 0);
  const years = [...new Set(monthly.map((x) => x.year))].slice(-4).map(String);
  const value = (x: (typeof monthly)[number]) =>
    metric === "total" ? x.checkins : metric === "members" ? x.uniqueMembers : Math.round(x.checkins / Math.max(x.days, 1));
  const rows = MONTHS.map((month, i) => {
    const row: Record<string, string | number> = { month };
    for (const y of years) {
      const hit = monthly.find((r) => r.year === Number(y) && r.month === i + 1);
      if (hit) row[y] = value(hit);
    }
    return row;
  });
  const vs = prev ? `vs ${prev.year}` : undefined;

  return (
    <>
      <p className="range-note">Jan 1 – {ytd.cutoff}, each year</p>
      {cur ? (
        <div className="grid grid-4">
          <Kpi label={`Check-ins ${cur.year}`} value={n(cur.checkins)} change={prev ? pct(cur.checkins, prev.checkins) : null} note={vs} accent />
          <Kpi label={`Unique members ${cur.year}`} value={n(cur.uniqueMembers)} change={prev ? pct(cur.uniqueMembers, prev.uniqueMembers) : null} note={vs} />
          <Kpi label="Avg per day" value={n(avg(cur))} change={prev ? pct(avg(cur), avg(prev)) : null} note={vs} />
          <Kpi label="Visits per member" value={(cur.checkins / Math.max(cur.uniqueMembers, 1)).toFixed(1)}
            change={prev ? pct(cur.checkins / Math.max(cur.uniqueMembers, 1), prev.checkins / Math.max(prev.uniqueMembers, 1)) : null} note={vs} />
        </div>
      ) : <div className="empty">No check-in data yet.</div>}

      <div className="card section">
        <div className="card-head">
          <h3>By month</h3>
          <nav className="pills small">
            <Link href="?tab=yoy&metric=avg" className={metric === "avg" ? "on" : ""}>Avg per day</Link>
            <Link href="?tab=yoy&metric=total" className={metric === "total" ? "on" : ""}>Total</Link>
            <Link href="?tab=yoy&metric=members" className={metric === "members" ? "on" : ""}>Unique members</Link>
          </nav>
        </div>
        <YearLines rows={rows} years={years} />
      </div>

      <div className="card section table-wrap">
        <div className="card-head"><h3>Year to date</h3></div>
        <table className="dense">
          <thead><tr><th>Year</th><th className="num">Check-ins</th><th className="num">Unique members</th><th className="num">Avg per day</th><th className="num">Change</th></tr></thead>
          <tbody>
            {[...ytd.years].reverse().map((y, i, arr) => {
              const before = arr[i + 1];
              const c = before ? pct(y.checkins, before.checkins) : null;
              return (
                <tr key={y.year}>
                  <td><b>{y.year}</b></td>
                  <td className="num">{n(y.checkins)}</td>
                  <td className="num">{n(y.uniqueMembers)}</td>
                  <td className="num">{n(avg(y))}</td>
                  <td className={`num ${c == null ? "muted" : c >= 0 ? "up" : "down"}`}>{c == null ? "–" : `${c >= 0 ? "+" : ""}${c.toFixed(1)}%`}</td>
                </tr>
              );
            })}
          </tbody>
        </table>
      </div>
    </>
  );
}

async function Members({ q }: { q: string }) {
  let data;
  try {
    data = await Promise.all([memberSummary(), q ? lookupMembers(q) : ghostMembers()]);
  } catch (err) {
    console.error("[checkin] members error", err);
    return <DataError what="members" />;
  }
  const [s, list] = data;
  return (
    <>
      <div className="grid grid-4">
        <Kpi label="Active members" value={n(s.active)} accent />
        <Kpi label="Ghost members" value={n(s.ghosts)} note="no visit in 30+ days" />
        <Kpi label="Ghost rate" value={`${((s.ghosts / Math.max(s.active, 1)) * 100).toFixed(1)}%`} note="of active" />
        <Kpi label="Joined, 30 days" value={n(s.joins30)} note={`${n(s.ended30)} ended`} />
      </div>
      <div className="card section table-wrap">
        <div className="card-head">
          <h3>{q ? `Results for “${q}”` : "Ghost members"}</h3>
          <form className="row" role="search">
            <input type="hidden" name="tab" value="members" />
            <input type="search" name="q" defaultValue={q} placeholder="Name, barcode or agreement #" aria-label="Find a member" style={{ width: 260 }} />
            <button className="btn" type="submit">Find</button>
            {q && <Link className="btn ghost" href="?tab=members">Clear</Link>}
          </form>
        </div>
        <MemberTable rows={list} />
      </div>
    </>
  );
}

function MemberTable({ rows }: { rows: MemberRow[] }) {
  if (!rows.length) return <div className="empty">No members found.</div>;
  return (
    <table className="dense">
      <thead><tr><th>Member</th><th>Membership</th><th>Status</th><th className="num">Last in</th><th className="num">Days since</th><th className="num">Total visits</th></tr></thead>
      <tbody>
        {rows.map((m, i) => (
          <tr key={i}>
            <td><b>{m.name}</b></td>
            <td className="small">{m.type}</td>
            <td className="small">{m.status}</td>
            <td className="num small">{m.lastCheckin ? shortDate(m.lastCheckin) : "Never"}</td>
            <td className={`num ${m.daysSince != null && m.daysSince > 60 ? "down" : ""}`}>{m.daysSince ?? "–"}</td>
            <td className="num">{n(m.totalCheckins)}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}
