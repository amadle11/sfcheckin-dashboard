import Link from "next/link";
import { getAccess, requirePage } from "@/lib/access";
import { RANGES, rangeDates, type RangeKey } from "@/lib/dates";
import {
  AREAS, addDays, gfAbcCompare, gfPay, gfWeekClasses, lastPayPeriodStart, lastWeekStart, payPeriodStart, weekStart,
  type PayRow, type WeekClass, gfByClass, gfByInstructor, gfLastLoaded, gfSlots, gfSummary, gfWeekly,
  type ClassStat, type SlotStat,
} from "@/lib/groupFitness";
import { Kpi } from "@/components/Kpi";
import { GroupedBars } from "@/components/Charts";
import { fmtDay } from "@/lib/timeOff";

export const metadata = { title: "Group Fitness · Signature Fitness" };

const n = (v: number) => Math.round(v).toLocaleString("en-US");
const avg = (v: number | null) => (v == null ? "" : v.toFixed(1));
const AREA_COLORS: Record<string, string> = { STUDIO: "#d5d8dd", BOXING: "#f02d42", CROSSFIT: "#7b8492", YOGA: "#cfa050" };
const AREA_LABEL: Record<string, string> = { STUDIO: "Studio", BOXING: "Boxing", CROSSFIT: "CrossFit/HYROX", YOGA: "Yoga" };
const time12 = (t: string) => {
  const [h, m] = t.split(":").map(Number);
  return `${((h + 11) % 12) + 1}:${String(m).padStart(2, "0")} ${h < 12 ? "AM" : "PM"}`;
};

function SlotTable({ rows }: { rows: SlotStat[] }) {
  return (
    <table>
      <thead><tr><th>Slot</th><th>Class</th><th>Usually taught by</th><th style={{ textAlign: "right" }}>Classes</th><th style={{ textAlign: "right" }}>Avg</th></tr></thead>
      <tbody>
        {rows.map((s, i) => (
          <tr key={i}>
            <td style={{ whiteSpace: "nowrap" }}>{s.day.slice(0, 3)} {time12(s.time)}</td>
            <td>{s.name}</td><td className="muted">{s.instructor}</td>
            <td style={{ textAlign: "right" }}>{s.classes}</td><td style={{ textAlign: "right" }}><b>{s.avg.toFixed(1)}</b></td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

function ClassTable({ rows }: { rows: ClassStat[] }) {
  return (
    <table>
      <thead><tr><th>Class</th><th>Area</th><th style={{ textAlign: "right" }}>Classes</th><th style={{ textAlign: "right" }}>Total</th><th style={{ textAlign: "right" }}>Avg</th><th style={{ textAlign: "right" }}>Empty</th></tr></thead>
      <tbody>
        {rows.map((c) => (
          <tr key={c.name}>
            <td><b>{c.name}</b></td><td className="muted">{AREA_LABEL[c.area] ?? c.area}</td>
            <td style={{ textAlign: "right" }}>{c.classes}</td><td style={{ textAlign: "right" }}>{n(c.attendees)}</td>
            <td style={{ textAlign: "right" }}><b>{avg(c.avg)}</b></td>
            <td style={{ textAlign: "right" }} className={c.zeros ? "down" : "muted"}>{c.zeros || ""}</td>
          </tr>
        ))}
      </tbody>
    </table>
  );
}

const money = (v: number) => v.toLocaleString("en-US", { style: "currency", currency: "USD" });
const shortDate = (d: string) => new Date(d + "T12:00:00").toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric" });
const DATE_RE = /^\d{4}-\d{2}-\d{2}$/;

function ViewTabs({ view, showPay }: { view: string; showPay: boolean }) {
  return (
    <div className="tabs">
      <Link href="/group-fitness" className={view === "overview" ? "active" : ""}>Overview</Link>
      <Link href="/group-fitness?view=week" className={view === "week" ? "active" : ""}>Weekly report</Link>
      {showPay && <Link href="/group-fitness?view=pay" className={view === "pay" ? "active" : ""}>Instructor pay</Link>}
    </div>
  );
}

function LoadError() {
  return (
    <div className="card section"><h3>Group fitness data isn&apos;t loaded yet</h3>
      <p className="small muted" style={{ margin: 0 }}>
        It syncs from the Group Fitness Numbers sheet every hour. The sheet has to be shared (Viewer) with the import&apos;s
        service account and the Google Sheets API turned on; the ABC workflow log says which one is missing.
      </p></div>
  );
}

function WeekReport({ start, rows, area }: { start: string; rows: WeekClass[]; area: string | null }) {
  const held = rows.filter((r) => !r.cancelled);
  const counted = held.filter((r) => r.attendees != null);
  const total = counted.reduce((a, r) => a + (r.attendees ?? 0), 0);
  const byClass = new Map<string, number>();
  for (const r of counted) byClass.set(r.name, (byClass.get(r.name) ?? 0) + (r.attendees ?? 0));
  const top = [...byClass.entries()].sort((a, b) => b[1] - a[1])[0];
  const best = [...counted].sort((a, b) => (b.attendees ?? 0) - (a.attendees ?? 0))[0];
  const link = (w: string) => `?view=week&week=${w}${area ? `&area=${area}` : ""}`;
  return (
    <>
      <div className="row" style={{ justifyContent: "space-between", marginBottom: 14 }}>
        <div className="tabs" style={{ margin: 0 }}>
          <Link href={`?view=week&week=${start}`} className={!area ? "active" : ""}>All</Link>
          {AREAS.map((a) => <Link key={a} href={`?view=week&week=${start}&area=${a}`} className={area === a ? "active" : ""}>{AREA_LABEL[a]}</Link>)}
        </div>
        <div className="row">
          <Link className="btn" href={link(addDays(start, -7))}>← Previous</Link>
          <b>{shortDate(start)} to {shortDate(addDays(start, 6))}</b>
          <Link className="btn" href={link(addDays(start, 7))}>Next →</Link>
        </div>
      </div>
      <div className="grid grid-4">
        <Kpi label="Total classes" value={n(held.length)} note={`${rows.length - held.length} cancelled`} />
        <Kpi label="Total attendance" value={n(total)} note={held.length - counted.length ? `${held.length - counted.length} still missing a number` : undefined} />
        <Kpi label="Most popular class" value={top ? top[0] : "None"} note={top ? `${n(top[1])} attendees this week` : undefined} />
        <Kpi label="Biggest single class" value={best ? String(best.attendees) : "None"} note={best ? `${best.name}, ${best.day.slice(0, 3)} ${time12(best.time)}` : undefined} />
      </div>
      <div className="card section table-wrap">
        <h3>Every class this week</h3>
        {rows.length === 0 ? <p className="small muted" style={{ margin: 0 }}>No classes in the sheet for this week.</p> : (
          <table>
            <thead><tr><th>Day</th><th>Time</th><th>Category</th><th>Class</th><th>Instructor</th><th style={{ textAlign: "right" }}>Attendees</th></tr></thead>
            <tbody>
              {rows.map((r, i) => (
                <tr key={i} className={r.cancelled ? "muted" : undefined}>
                  <td>{r.day.slice(0, 3)} {new Date(r.date + "T12:00:00").toLocaleDateString("en-US", { month: "numeric", day: "numeric" })}</td>
                  <td style={{ whiteSpace: "nowrap" }}>{r.time ? time12(r.time) : ""}</td>
                  <td className="muted">{AREA_LABEL[r.area] ?? r.area}</td>
                  <td><b>{r.name}</b></td>
                  <td>{r.instructor}{r.wasSub && <span className="small muted"> (sub)</span>}</td>
                  <td style={{ textAlign: "right" }}>{r.cancelled ? "Cancelled" : r.attendees ?? <span className="down">not entered</span>}</td>
                </tr>
              ))}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}

function PayReport({ start, rows }: { start: string; rows: PayRow[] }) {
  const total = rows.reduce((a, r) => a + r.total, 0);
  const missing = rows.filter((r) => r.rate == null);
  return (
    <>
      <div className="row" style={{ justifyContent: "flex-end", marginBottom: 14 }}>
        <Link className="btn" href={`?view=pay&period=${addDays(start, -14)}`}>← Previous</Link>
        <b>{shortDate(start)} to {shortDate(addDays(start, 13))}</b>
        <Link className="btn" href={`?view=pay&period=${addDays(start, 14)}`}>Next →</Link>
      </div>
      <div className="grid grid-4">
        <Kpi label="Grand total" value={money(total)} />
        <Kpi label="Instructors" value={n(rows.length)} />
        <Kpi label="Classes paid" value={n(rows.reduce((a, r) => a + r.classes, 0))} />
        <Kpi label="Attendees" value={n(rows.reduce((a, r) => a + r.attendees, 0))} />
      </div>
      {missing.length > 0 && (
        <div className="card section"><p className="small down" style={{ margin: 0 }}>
          No rate on the Rates tab for {missing.map((m) => m.instructor).join(", ")}, so they show $0. Add them to the Rates tab in Group Fitness Summary.
        </p></div>
      )}
      <div className="card section table-wrap">
        <h3>Commission report</h3>
        <table>
          <thead><tr><th>Instructor</th><th style={{ textAlign: "right" }}>Classes</th><th style={{ textAlign: "right" }}>Pay rate</th><th style={{ textAlign: "right" }}>Attendees</th><th style={{ textAlign: "right" }}>Bonus</th><th style={{ textAlign: "right" }}>Total</th></tr></thead>
          <tbody>
            {rows.map((r) => (
              <tr key={r.instructor}>
                <td><b>{r.instructor}</b></td>
                <td style={{ textAlign: "right" }}>{r.classes}</td>
                <td style={{ textAlign: "right" }}>{r.rate == null ? "" : money(r.rate)}</td>
                <td style={{ textAlign: "right" }}>{r.attendees}</td>
                <td style={{ textAlign: "right" }}>{money(r.bonus)}</td>
                <td style={{ textAlign: "right" }}><b>{money(r.total)}</b></td>
              </tr>
            ))}
          </tbody>
        </table>
        <p className="small muted" style={{ marginBottom: 0 }}>
          Same math as the Commission Report: classes with attendance entered times the pay rate, plus attendees times the per-attendee bonus. Cancelled classes and classes with no number yet aren&apos;t paid.
        </p>
      </div>
    </>
  );
}

export default async function GroupFitnessPage({ searchParams }: { searchParams: Promise<{ range?: string; area?: string; view?: string; week?: string; period?: string }> }) {
  await requirePage("group-fitness");
  const sp = await searchParams;
  const showPay = !!(await getAccess())?.can("sales");
  const view = sp.view === "week" ? "week" : sp.view === "pay" && showPay ? "pay" : "overview";
  const head = (sub: string) => (
    <>
      <div className="page-head"><div><h1>Group Fitness</h1><div className="muted">{sub}</div></div></div>
      <ViewTabs view={view} showPay={showPay} />
    </>
  );
  if (view === "week" || view === "pay") {
    const areaW = AREAS.includes(sp.area as (typeof AREAS)[number]) ? (sp.area as string) : null;
    try {
      if (view === "week") {
        const start = sp.week && DATE_RE.test(sp.week) ? weekStart(sp.week) : lastWeekStart();
        const rows = await gfWeekClasses(start, areaW);
        return <>{head("Weekly report, same as the Weekly Report tab in Group Fitness Summary")}<WeekReport start={start} rows={rows} area={areaW} /></>;
      }
      const start = sp.period && DATE_RE.test(sp.period) ? payPeriodStart(sp.period) : lastPayPeriodStart();
      const rows = await gfPay(start);
      return <>{head("Two-week pay period, same as the Commission Report in Group Fitness Summary")}<PayReport start={start} rows={rows} /></>;
    } catch (err) {
      console.error("[group-fitness] BigQuery error", err);
      return <>{head("")}<LoadError /></>;
    }
  }
  const range: RangeKey = (sp.range && sp.range in RANGES ? sp.range : "90d") as RangeKey;
  const area = AREAS.includes(sp.area as (typeof AREAS)[number]) ? (sp.area as string) : null;
  const { start, end } = rangeDates(range);
  const qs = (o: { range?: string; area?: string | null }) => {
    const p = new URLSearchParams();
    p.set("range", o.range ?? range);
    const a = o.area === undefined ? area : o.area;
    if (a) p.set("area", a);
    return `?${p}`;
  };

  let data;
  try {
    data = await Promise.all([
      gfSummary(start, end, area), gfWeekly(start, end, area), gfByClass(start, end, area),
      gfByInstructor(start, end, area), gfSlots(start, end, area), gfLastLoaded(),
    ]);
  } catch (err) {
    console.error("[group-fitness] BigQuery error", err);
    return <>{head("")}<LoadError /></>;
  }
  const [s, weekly, classes, instructors, slots, loaded] = data;
  const abc = await gfAbcCompare(start, end, area).catch(() => null);
  const perClass = s.entered ? s.attendees / s.entered : 0;
  const areas = area ? [area] : AREAS.filter((a) => weekly.some((w) => w[a] != null));
  const weekRows = weekly.map((w) => ({ ...w, week: new Date(String(w.week) + "T12:00:00").toLocaleDateString("en-US", { month: "short", day: "numeric" }) }));
  const updated = loaded
    ? new Date(loaded).toLocaleString("en-US", { month: "short", day: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" })
    : null;

  return (
    <>
      {head(`From the Group Fitness Numbers sheet (source of truth), synced hourly${updated ? ` · last synced ${updated}` : ""}`)}

      <div className="row" style={{ justifyContent: "space-between", marginBottom: 14 }}>
        <div className="tabs" style={{ margin: 0 }}>
          <Link href={qs({ area: null })} className={!area ? "active" : ""}>All</Link>
          {AREAS.map((a) => <Link key={a} href={qs({ area: a })} className={area === a ? "active" : ""}>{AREA_LABEL[a]}</Link>)}
        </div>
        <div className="tabs" style={{ margin: 0 }}>
          {(Object.keys(RANGES) as RangeKey[]).map((k) => (
            <Link key={k} href={qs({ range: k })} className={k === range ? "active" : ""}>{RANGES[k]}</Link>
          ))}
        </div>
      </div>
      <p className="small muted" style={{ marginTop: -4 }}>{fmtDay(start, { month: "short", day: "numeric", year: "numeric" })} to {fmtDay(end, { month: "short", day: "numeric", year: "numeric" })} · the sheet starts May 29, 2025</p>

      <div className="grid grid-4">
        <Kpi label="Total attendance" value={n(s.attendees)} note={`${n(s.entered)} classes with numbers entered`} />
        <Kpi label="Average per class" value={perClass.toFixed(1)} />
        <Kpi label="Classes held" value={n(s.held)} note={`${n(s.cancelled)} cancelled · ${n(s.subs)} subbed`} />
        <Kpi label="Classes with nobody" value={n(s.zeroClasses)} note={s.held - s.entered > 0 ? `${n(s.held - s.entered)} held classes still missing a number` : undefined} />
      </div>

      <div className="card section">
        <h3>Attendance by week</h3>
        <GroupedBars rows={weekRows} x="week" series={areas.map((a) => ({ key: a, label: AREA_LABEL[a], color: AREA_COLORS[a] }))} />
      </div>

      <div className="grid grid-2 section">
        <div className="card table-wrap">
          <h3>Strongest slots</h3>
          <p className="small muted" style={{ marginTop: -4 }}>Day, time and class with the highest average, at least 2 classes.</p>
          <SlotTable rows={slots.slice(0, 10)} />
        </div>
        <div className="card table-wrap">
          <h3>Weakest slots</h3>
          <p className="small muted" style={{ marginTop: -4 }}>Candidates for a new time, instructor or format.</p>
          <SlotTable rows={slots.slice(Math.max(10, slots.length - 10)).reverse()} />
        </div>
      </div>

      <div className="card section table-wrap">
        <h3>By class</h3>
        <ClassTable rows={classes} />
      </div>

      <div className="card section table-wrap">
        <h3>By instructor</h3>
        <table>
          <thead><tr><th>Instructor</th><th style={{ textAlign: "right" }}>Classes</th><th style={{ textAlign: "right" }}>As a sub</th><th style={{ textAlign: "right" }}>Total</th><th style={{ textAlign: "right" }}>Avg</th></tr></thead>
          <tbody>
            {instructors.map((i) => (
              <tr key={i.name}>
                <td><b>{i.name}</b></td><td style={{ textAlign: "right" }}>{i.classes}</td>
                <td style={{ textAlign: "right" }} className="muted">{i.subs || ""}</td>
                <td style={{ textAlign: "right" }}>{n(i.attendees)}</td><td style={{ textAlign: "right" }}><b>{avg(i.avg)}</b></td>
              </tr>
            ))}
          </tbody>
        </table>
      </div>

      <div className="card section">
        <h3>Sheet vs ABC bookings</h3>
        {!abc ? (
          <p className="small muted" style={{ margin: 0 }}>ABC class bookings aren&apos;t loaded yet.</p>
        ) : abc.matched === 0 ? (
          <p className="small muted" style={{ margin: 0 }}>No classes in this period matched between the sheet and ABC&apos;s calendar ({n(abc.abcClasses)} ABC classes found).</p>
        ) : (
          <>
            <div className="grid grid-4">
              <Kpi label="Classes in both" value={n(abc.matched)} note={`of ${n(abc.abcClasses)} ABC classes`} />
              <Kpi label="Attendance (sheet)" value={n(abc.sheetAttendees)} />
              <Kpi label="Booked in ABC" value={n(abc.abcBooked)} />
              <Kpi label="Marked attended in ABC" value={n(abc.abcAttended)} />
            </div>
            <p className="small muted" style={{ marginBottom: 0 }}>
              Matched on date, start time and class name. Not every booking goes through ABC, so the sheet stays the
              source of truth; the gap shows how much attendance happens outside ABC.
            </p>
          </>
        )}
      </div>
    </>
  );
}
