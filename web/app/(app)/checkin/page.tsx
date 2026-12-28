import { Suspense } from "react";
import Link from "next/link";
import { requirePage } from "@/lib/access";
import {
  coverage, dailyCounts, monthlyByYear, monthlyCounts, rangeReport, topMembers, visitFrequency, weekHourHeat, yearToDate, type Coverage,
} from "@/lib/bigquery";
import {
  GHOST_DAYS, MATCH_LIMIT, currentMembers, findMembers, ghostList, memberSummary, memberVisits, type Match,
} from "@/lib/members";
import {
  CHECKIN_RANGES, MONTHS, checkinRange, clock, dateTime, hourLabel, isoDay, longDate, priorRange, shortDate, type CheckinRangeKey,
} from "@/lib/dates";
import { Kpi, DataError, pct, n } from "@/components/Kpi";
import { Bars, YearLines } from "@/components/Charts";
import CheckinTrend from "@/components/CheckinCharts";
import DataTable, { type Column, type DataRow } from "@/components/DataTable";
import Heatmap from "@/components/Heatmap";
import PendingButton from "@/components/PendingButton";
import Strip from "@/components/Strip";
import { SkeletonBlock, SkeletonCards } from "@/components/Skeleton";
import { refreshCheckins } from "./actions";

export const metadata = { title: "Check-ins · Signature Fitness" };

type Tab = "overview" | "yoy" | "ghosts" | "lookup";
const TABS: { key: Tab; label: string }[] = [
  { key: "overview", label: "Overview" },
  { key: "yoy", label: "Year over year" },
  { key: "ghosts", label: "Ghost members" },
  { key: "lookup", label: "Member lookup" },
];

interface Search { tab?: string; range?: string; from?: string; to?: string; metric?: string; days?: string; q?: string; m?: string }

/** The dates picked, carried from tab to tab. */
interface Dates { key: CheckinRangeKey; from?: string; to?: string }

const hrefFor = (d: Dates, tab: Tab, more: Record<string, string | undefined> = {}) => {
  const p = new URLSearchParams();
  if (tab !== "overview") p.set("tab", tab);
  p.set("range", d.key);
  if (d.key === "custom") {
    if (d.from) p.set("from", d.from);
    if (d.to) p.set("to", d.to);
  }
  for (const [k, v] of Object.entries(more)) if (v) p.set(k, v);
  return `?${p}`;
};

const since = (c: Coverage) => `${MONTHS[Number(c.min.slice(5, 7)) - 1]} ${c.min.slice(0, 4)}`;

export default async function CheckInPage({ searchParams }: { searchParams: Promise<Search> }) {
  await requirePage("checkin");
  const sp = await searchParams;
  const tab: Tab = sp.tab === "members" ? (sp.q ? "lookup" : "ghosts") : (TABS.find((t) => t.key === sp.tab)?.key ?? "overview");
  const dates: Dates = {
    key: (sp.range && sp.range in CHECKIN_RANGES ? sp.range : "30d") as CheckinRangeKey,
    from: isoDay(sp.from) ?? undefined, to: isoDay(sp.to) ?? undefined,
  };
  const q = (sp.q ?? "").trim().slice(0, 60);

  return (
    <>
      <div className="page-head checkin-head">
        <div>
          <h1>Check-ins</h1>
          <Suspense fallback={<div className="muted">Loading from ABC…</div>}><Updated /></Suspense>
        </div>
        <form action={refreshCheckins}><PendingButton className="btn" pending="Refreshing…">Refresh data</PendingButton></form>
      </div>

      <Strip className="tabs" label="Check-ins">
        {TABS.map((t) => (
          <Link key={t.key} href={hrefFor(dates, t.key)} className={tab === t.key ? "active" : ""} aria-current={tab === t.key ? "page" : undefined}>{t.label}</Link>
        ))}
      </Strip>

      <Suspense key={JSON.stringify([tab, dates, sp.metric, sp.days, q, sp.m])} fallback={<><SkeletonCards /><div style={{ height: 16 }} /><SkeletonBlock /></>}>
        <Body tab={tab} dates={dates} metric={sp.metric} days={sp.days} q={q} member={sp.m} />
      </Suspense>
    </>
  );
}

async function Updated() {
  const c = await coverage().catch(() => null);
  if (!c) return <div className="muted">From ABC</div>;
  const loaded = c.lastLoaded
    ? new Date(c.lastLoaded).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" })
    : null;
  return (
    <div className="muted head-facts">
      {loaded && <span>Updated from ABC {loaded}</span>}
      <span>Latest check-in {shortDate(c.max)}, {clock(c.latest)}</span>
      <span>Data since {longDate(c.min)}</span>
    </div>
  );
}

async function Body({ tab, dates, metric, days, q, member }: { tab: Tab; dates: Dates; metric?: string; days?: string; q: string; member?: string }) {
  let c: Coverage | null;
  try {
    c = await coverage();
  } catch (err) {
    console.error("[checkin] BigQuery error", err);
    return <DataError what="check-ins" />;
  }
  if (!c) return <div className="card empty">No check-ins have been loaded from ABC yet.</div>;
  if (tab === "yoy") return <YearOverYear metric={metric} cover={c} dates={dates} />;

  const range = checkinRange(dates.key, c.min, c.max, dates);
  const keep = tab === "ghosts" ? { days } : tab === "lookup" ? { q, m: member } : {};
  return (
    <>
      <RangePicker tab={tab} dates={dates} cover={c} range={range} keep={keep} />
      {tab === "overview" && <Overview {...range} cover={c} />}
      {tab === "ghosts" && <Ghosts end={range.end} days={days} dates={dates} cover={c} />}
      {tab === "lookup" && <Lookup {...range} q={q} member={member} dates={dates} cover={c} />}
    </>
  );
}

function RangePicker({ tab, dates, cover, range, keep }: {
  tab: Tab; dates: Dates; cover: Coverage; range: { start: string; end: string; error?: string }; keep: Record<string, string | undefined>;
}) {
  return (
    <div className="range-bar">
      <Strip className="pills" label="Date range">
        {(Object.keys(CHECKIN_RANGES) as CheckinRangeKey[]).map((k) => (
          // Custom starts from the dates on screen.
          <Link key={k} href={hrefFor(k === "custom" ? { key: k, from: range.start, to: range.end } : { key: k }, tab, keep)} className={k === dates.key ? "on" : ""} scroll={false}>
            {CHECKIN_RANGES[k]}
          </Link>
        ))}
      </Strip>
      {dates.key === "custom" ? (
        <form className="range-dates">
          {tab !== "overview" && <input type="hidden" name="tab" value={tab} />}
          <input type="hidden" name="range" value="custom" />
          {Object.entries(keep).map(([k, v]) => v && <input key={k} type="hidden" name={k} value={v} />)}
          <input type="date" name="from" aria-label="Start date" defaultValue={dates.from ?? range.start} min={cover.min} max={cover.max} required />
          <span className="muted">to</span>
          <input type="date" name="to" aria-label="End date" defaultValue={dates.to ?? range.end} min={cover.min} max={cover.max} required />
          <button className="btn" type="submit">Show</button>
        </form>
      ) : <span className="range-text">{longDate(range.start)} – {longDate(range.end)}</span>}
      {range.error && <div className="notice" role="alert">{range.error}</div>}
    </div>
  );
}

// ------------------------------------------------------------------ overview

const TOP_COLUMNS: Column[] = [
  { key: "name", label: "Member", phone: "main" },
  { key: "agreement", label: "Agreement #" },
  { key: "visits", label: "Visits", kind: "num", phone: "side", unit: "visits" },
  { key: "first", label: "First visit", kind: "at" },
  { key: "last", label: "Last visit", kind: "at" },
];

async function Overview({ start, end, cover }: { start: string; end: string; cover: Coverage }) {
  const prior = priorRange(start, end);
  let data;
  try {
    data = await Promise.all([
      rangeReport(start, end), rangeReport(prior.start, prior.end), dailyCounts(start, end), monthlyCounts(start, end),
      weekHourHeat(start, end), visitFrequency(start, end), topMembers(start, end, 25),
    ]);
  } catch (err) {
    console.error("[checkin] BigQuery error", err);
    return <DataError what="check-ins" />;
  }
  const [cur, prev, daily, monthly, heat, freq, top] = data;
  if (!cur.checkins) return <div className="card empty">No check-ins in these dates.</div>;

  // Only compare when the data covers the whole period before this one.
  const fair = prior.start >= cover.min;
  const delta = (f: (r: typeof cur) => number) => (fair ? pct(f(cur), f(prev)) : null);
  const vs = fair ? "vs period before" : undefined;
  const perDay = (r: typeof cur) => r.checkins / Math.max(r.days, 1);
  const perMember = (r: typeof cur) => r.checkins / Math.max(r.uniqueMembers, 1);

  const days = daily.map((d, i) => {
    const win = daily.slice(Math.max(0, i - 6), i + 1);
    return { day: shortDate(d.date), checkins: d.checkins, avg: Math.round(win.reduce((s, x) => s + x.checkins, 0) / win.length) };
  });
  const months = monthly.map((m) => ({ month: monthLabel(m.month), checkins: m.checkins }));
  // Every hour between the first and the last with check-ins, so a quiet hour shows as a gap.
  const open = cur.byHour.map((h) => h.hour);
  const hours = Array.from({ length: Math.max(...open) - Math.min(...open) + 1 }, (_, i) => Math.min(...open) + i)
    .map((h) => ({ hour: hourLabel(h), checkins: cur.byHour.find((x) => x.hour === h)?.checkins ?? 0 }));
  const freqMax = Math.max(...freq.map((f) => f.members), 1);
  const freqTotal = freq.reduce((s, f) => s + f.members, 0) || 1;

  return (
    <>
      <div className="grid grid-4">
        <Kpi label="Check-ins" value={n(cur.checkins)} change={delta((r) => r.checkins)} note={vs} accent />
        <Kpi label="Unique members" value={n(cur.uniqueMembers)} change={delta((r) => r.uniqueMembers)} note={vs} />
        <Kpi label="Avg per day" value={n(perDay(cur))} change={delta(perDay)} note={vs} />
        <Kpi label="Visits per member" value={perMember(cur).toFixed(2)} change={delta(perMember)} note={vs} />
      </div>
      <dl className="range-ends">
        <div><dt>First check-in in range</dt><dd>{cur.first && dateTime(cur.first)}</dd></div>
        <div><dt>Last check-in in range</dt><dd>{cur.last && dateTime(cur.last)}</dd></div>
      </dl>

      <CheckinTrend days={days} months={months} start={daily.length > 120 ? "month" : "day"} />

      <div className="grid grid-3 section checkin-mix">
        <div className="card"><div className="card-head"><h3>By day of week</h3></div><Bars rows={cur.byWeekday} x="day" y="checkins" highlight="max" /></div>
        <div className="card"><div className="card-head"><h3>By hour</h3></div><Bars rows={hours} x="hour" y="checkins" highlight="max" /></div>
        <div className="card">
          <div className="card-head"><h3>How often members come</h3></div>
          <table className="dense freq">
            <thead><tr><th>Visits</th><th className="num">Members</th><th className="num">Share</th><th><span className="sr-only">Bar</span></th></tr></thead>
            <tbody>
              {freq.map((f) => (
                <tr key={f.band}>
                  <td>{f.band}</td>
                  <td className="num">{n(f.members)}</td>
                  <td className="num muted">{((f.members / freqTotal) * 100).toFixed(0)}%</td>
                  <td>{f.members > 0 && <span className="hbar" style={{ width: `${(f.members / freqMax) * 100}%` }} />}</td>
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      </div>

      <Heatmap cells={heat} />

      <div className="section">
        <DataTable title="Top members" note="The 25 who came most in these dates" columns={TOP_COLUMNS}
          rows={top.map((m) => ({ ...m }))} file={`top-members-${start}-to-${end}`} page={10} />
      </div>
    </>
  );
}

/** "2026-11" as "Nov 2026" */
const monthLabel = (m: string) => `${MONTHS[Number(m.slice(5, 7)) - 1]} ${m.slice(0, 4)}`;

// ------------------------------------------------------------------ year over year

const METRICS = { avg: "Avg per day", total: "Total check-ins", members: "Unique members" } as const;

async function YearOverYear({ metric: m, cover, dates }: { metric?: string; cover: Coverage; dates: Dates }) {
  const metric = m === "total" || m === "members" ? m : "avg";
  let data;
  try {
    data = await Promise.all([yearToDate(), monthlyByYear()]);
  } catch (err) {
    console.error("[checkin] BigQuery error", err);
    return <DataError what="check-ins" />;
  }
  const [ytd, monthly] = data;
  const cur = ytd.years.at(-1), prev = ytd.years.at(-2);
  const avg = (y: { checkins: number; days: number }) => y.checkins / Math.max(y.days, 1);
  const perMember = (y: { checkins: number; uniqueMembers: number }) => y.checkins / Math.max(y.uniqueMembers, 1);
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
  const [ya, yb] = years.slice(-2);
  const columns: Column[] = [
    { key: "month", label: "Month", phone: "main" },
    ...years.map((y): Column => ({ key: y, label: y, kind: "num" })),
    ...(yb ? [{ key: "change", label: `${ya} to ${yb}`, kind: "pct", phone: "side" } as Column] : []),
  ];
  const table: DataRow[] = rows.filter((r) => years.some((y) => r[y] != null)).map((r) => ({
    ...r, change: yb && r[ya] != null && r[yb] != null ? pct(Number(r[yb]), Number(r[ya])) : null,
  }));
  const was = (v: (y: NonNullable<typeof prev>) => string) => (prev ? `${prev.year}: ${v(prev)}` : undefined);

  return (
    <>
      <p className="range-note">Jan 1 to {ytd.cutoff} of each year, so the years compare fairly. The date choices on the other tabs don&apos;t change this one.</p>
      {cur && (
        <div className="grid grid-4">
          <Kpi label={`Check-ins ${cur.year}`} value={n(cur.checkins)} change={prev ? pct(cur.checkins, prev.checkins) : null} note={was((y) => n(y.checkins))} accent />
          <Kpi label={`Unique members ${cur.year}`} value={n(cur.uniqueMembers)} change={prev ? pct(cur.uniqueMembers, prev.uniqueMembers) : null} note={was((y) => n(y.uniqueMembers))} />
          <Kpi label={`Avg per day ${cur.year}`} value={n(avg(cur))} change={prev ? pct(avg(cur), avg(prev)) : null} note={was((y) => n(avg(y)))} />
          <Kpi label={`Visits per member ${cur.year}`} value={perMember(cur).toFixed(2)} change={prev ? pct(perMember(cur), perMember(prev)) : null} note={was((y) => perMember(y).toFixed(2))} />
        </div>
      )}
      {!prev && <p className="range-note section">Comparisons appear once there are two years of data.</p>}

      <div className="card section">
        <div className="card-head">
          <div>
            <h3>{METRICS[metric]} by month</h3>
            <div className="small muted">{MONTHS[Number(cover.max.slice(5, 7)) - 1]} {cover.max.slice(0, 4)} is still in progress</div>
          </div>
          <nav className="pills small" aria-label="Compare by">
            {(Object.keys(METRICS) as (keyof typeof METRICS)[]).map((k) => (
              <Link key={k} href={hrefFor(dates, "yoy", { metric: k })} className={metric === k ? "on" : ""} scroll={false}>{METRICS[k]}</Link>
            ))}
          </nav>
        </div>
        <YearLines rows={rows} years={years} />
      </div>

      <div className="section">
        <DataTable title="Month by month" note={METRICS[metric]} columns={columns} rows={table} file={`check-ins-by-month-${metric}`} sortable={false} />
      </div>
    </>
  );
}

// ------------------------------------------------------------------ ghost members

async function Ghosts({ end, days: d, dates, cover }: { end: string; days?: string; dates: Dates; cover: Coverage }) {
  const days = GHOST_DAYS.find((x) => String(x) === d) ?? 30;
  let data;
  try {
    data = await Promise.all([ghostList(end, days), currentMembers(), memberSummary().catch(() => null)]);
  } catch (err) {
    console.error("[checkin] ghosts error", err);
    return <DataError what="members" />;
  }
  const [list, active, flow] = data;
  const columns: Column[] = [
    { key: "name", label: "Member", phone: "main" },
    { key: "agreement", label: "Agreement #" },
    { key: "type", label: "Membership" },
    { key: "last", label: "Last visit", kind: "at", blank: `None since ${since(cover)}` },
    { key: "daysSince", label: "Days since last visit", kind: "num" },
    { key: "prior90", label: "Visits in prior 90 days", kind: "num", phone: "side", unit: "in prior 90 days" },
  ];
  return (
    <>
      <div className="row ghost-days">
        <span>No check-in for at least</span>
        <nav className="pills small" aria-label="Days without a check-in">
          {GHOST_DAYS.map((x) => (
            <Link key={x} href={hrefFor(dates, "ghosts", { days: String(x) })} className={x === days ? "on" : ""} scroll={false}>{x} days</Link>
          ))}
        </nav>
        <span className="muted">up to {longDate(end)}</span>
      </div>
      <div className="grid grid-4">
        <Kpi label="Ghost members" value={n(list.length)} note={`${((list.length / Math.max(active, 1)) * 100).toFixed(1)}% of active members`} accent />
        <Kpi label="Were regulars" value={n(list.filter((g) => g.prior90 >= 4).length)} note="4+ visits in the 90 days before" />
        <Kpi label={`No visits since ${since(cover)}`} value={n(list.filter((g) => !g.last).length)} />
        <Kpi label="Active members" value={n(active)} note={flow ? `${n(flow.joins30)} joined, ${n(flow.ended30)} ended in 30 days` : undefined} />
      </div>
      <div className="section">
        {list.length ? (
          <DataTable title="Who to reach out to" note="Recent regulars first" columns={columns} rows={list.map((g) => ({ ...g }))}
            file={`ghost-members-${days}-days-${end}`} search="Find in this list" page={25} />
        ) : <div className="card empty">No ghost members for these dates.</div>}
      </div>
    </>
  );
}

// ------------------------------------------------------------------ member lookup

async function Lookup({ start, end, q, member, dates, cover }: { start: string; end: string; q: string; member?: string; dates: Dates; cover: Coverage }) {
  const form = (
    <form className="row lookup-form" role="search">
      <input type="hidden" name="tab" value="lookup" />
      <input type="hidden" name="range" value={dates.key} />
      {dates.key === "custom" && dates.from && <input type="hidden" name="from" value={dates.from} />}
      {dates.key === "custom" && dates.to && <input type="hidden" name="to" value={dates.to} />}
      <input type="search" name="q" defaultValue={q} minLength={2} required placeholder="Name, agreement number or barcode" aria-label="Find a member" />
      <button className="btn primary" type="submit">Find</button>
    </form>
  );
  if (q.length < 2) return <>{form}<div className="card empty">Search for a member to see every visit since {since(cover)}.</div></>;

  let matches: Match[], visits: string[] = [], picked: Match | undefined;
  try {
    matches = await findMembers(q);
    picked = matches.find((x) => x.id === member) ?? matches[0];
    if (picked) visits = await memberVisits(picked.id);
  } catch (err) {
    console.error("[checkin] lookup error", err);
    return <>{form}<DataError what="members" /></>;
  }
  if (!picked) return <>{form}<div className="card empty">No members found for “{q}”.</div></>;

  return (
    <>
      {form}
      <div className="lookup">
        <nav className="card matches" aria-label="Matching members">
          <h3>{matches.length === MATCH_LIMIT ? `First ${MATCH_LIMIT} matches` : `${matches.length} ${matches.length === 1 ? "match" : "matches"}`}</h3>
          <div className="matches-list">
            {matches.map((x) => (
              <Link key={x.id} href={hrefFor(dates, "lookup", { q, m: x.id })} className={x.id === picked.id ? "on" : ""} aria-current={x.id === picked.id ? "true" : undefined} scroll={false}>
                <b>{x.name}</b>
                <span>{x.agreement ? `#${x.agreement}` : "No agreement #"} · {x.status}</span>
              </Link>
            ))}
          </div>
        </nav>
        <MemberVisits who={picked} visits={visits} start={start} end={end} cover={cover} />
      </div>
    </>
  );
}

function MemberVisits({ who, visits, start, end, cover }: { who: Match; visits: string[]; start: string; end: string; cover: Coverage }) {
  const head = (
    <div className="member-head">
      <h2>{who.name}</h2>
      <span className="muted">{[who.agreement && `#${who.agreement}`, who.type, who.status].filter(Boolean).join(" · ")}</span>
    </div>
  );
  if (!visits.length) return <div>{head}<div className="card empty">No check-ins since {since(cover)}.</div></div>;

  const day = (at: string) => at.slice(0, 10);
  const last = visits[0];
  const ago = Math.round((Date.parse(cover.max) - Date.parse(day(last))) / 86_400_000);
  // The hour they come most; the earlier one when two are tied.
  const byHour = Array.from({ length: 24 }, (_, h) => visits.filter((v) => Number(v.slice(11, 13)) === h).length);
  const usual = byHour.indexOf(Math.max(...byHour));

  const months: { month: string; checkins: number }[] = [];
  const stop = cover.max.slice(0, 7);
  for (let [y, m] = visits[visits.length - 1].split("-").map(Number); ; m === 12 ? (y++, (m = 1)) : m++) {
    const key = `${y}-${String(m).padStart(2, "0")}`;
    if (key > stop) break;
    months.push({ month: monthLabel(key), checkins: visits.filter((v) => v.startsWith(key)).length });
  }

  return (
    <div>
      {head}
      <div className="grid grid-4">
        <Kpi label={`Visits since ${since(cover)}`} value={n(visits.length)} accent />
        <Kpi label="Visits in dates picked" value={n(visits.filter((v) => day(v) >= start && day(v) <= end).length)} note={`${shortDate(start)} – ${shortDate(end)}`} />
        <Kpi label="Last visit" value={shortDate(day(last))} note={ago === 0 ? "the latest day of data" : `${n(ago)} ${ago === 1 ? "day" : "days"} before the latest data`} />
        <Kpi label="Usual time" value={clock(`2000-01-01T${String(usual).padStart(2, "0")}:00`).replace(":00", "")} />
      </div>
      <div className="card section"><div className="card-head"><h3>Visits by month</h3></div><Bars rows={months} x="month" y="checkins" height={220} /></div>
      <div className="section">
        <DataTable title="Recent visits" note={visits.length > 50 ? "The latest 50" : undefined} file="member-visits" page={10}
          columns={[{ key: "date", label: "Date", phone: "main" }, { key: "weekday", label: "Day" }, { key: "time", label: "Time", phone: "side" }]}
          sortable={false}
          rows={visits.slice(0, 50).map((v) => ({
            date: longDate(v), time: clock(v),
            weekday: new Date(day(v) + "T12:00:00Z").toLocaleDateString("en-US", { weekday: "long", timeZone: "UTC" }),
          }))} />
      </div>
    </div>
  );
}
