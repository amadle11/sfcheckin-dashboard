import Link from "next/link";
import { requireMenu } from "@/lib/access";
import { RANGES, rangeDates, type RangeKey } from "@/lib/dates";
import {
  AREAS, gfAbcCompare, gfByClass, gfByInstructor, gfLastLoaded, gfSlots, gfSummary, gfWeekly,
  type ClassStat, type SlotStat,
} from "@/lib/groupFitness";
import { Kpi } from "@/components/Kpi";
import { GroupedBars } from "@/components/Charts";

export const metadata = { title: "Group Fitness · Sig Fit Reporting" };

const n = (v: number) => Math.round(v).toLocaleString("en-US");
const avg = (v: number | null) => (v == null ? "" : v.toFixed(1));
const AREA_COLORS: Record<string, string> = { STUDIO: "#2563eb", BOXING: "#dc2626", CROSSFIT: "#111111", YOGA: "#16a34a" };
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

export default async function GroupFitnessPage({ searchParams }: { searchParams: Promise<{ range?: string; area?: string }> }) {
  await requireMenu("group-fitness");
  const sp = await searchParams;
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
    return (
      <><h1>Group Fitness</h1><div className="card section"><h3>Group fitness data isn&apos;t loaded yet</h3>
        <p className="small muted" style={{ margin: 0 }}>
          It syncs from the Group Fitness Numbers sheet every hour. The sheet has to be shared (Viewer) with the import&apos;s
          service account and the Google Sheets API turned on; the ABC workflow log says which one is missing.
        </p></div></>
    );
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
      <div className="page-head">
        <div>
          <h1>Group Fitness</h1>
          <div className="muted">From the Group Fitness Numbers sheet (source of truth), synced hourly{updated && <> · last synced {updated}</>}</div>
        </div>
      </div>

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
      <p className="small muted" style={{ marginTop: -4 }}>{start} to {end} · the sheet starts May 29, 2025</p>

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
