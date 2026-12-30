import Link from "next/link";
import { getAccess, requirePage } from "@/lib/access";
import { areasFor, classesBetween, fmtTime, isOpen, loadGf, weekStart, type GfClass, type GfData } from "@/lib/gf";
import { store } from "@/lib/store";
import { addDays, fmtDay, isYmd, today } from "@/lib/timeOff";
import type { GfAttendance, GfPerson } from "@/lib/types";
import PendingButton from "@/components/PendingButton";
import ViewSwitch from "@/components/ViewSwitch";
import { addPerson, closeSignIn, removePerson, saveCounts, settlePerson } from "../actions";

export const metadata = { title: "Attendance · Signature Fitness" };

type SP = { view?: string; date?: string; area?: string; c?: string; done?: string; error?: string };

/** How far back a class without a headcount is still worth chasing. */
const MISSING_DAYS = 14;
const FLAG: Record<NonNullable<GfPerson["flag"]>, { label: string; cls: string }> = {
  charge: { label: "To charge", cls: "sub" },
  check: { label: "Check", cls: "sub" },
  paid: { label: "Paid", cls: "" },
  prospect: { label: "Prospect", cls: "" },
};

export default async function AttendancePage({ searchParams }: { searchParams: Promise<SP> }) {
  const user = await requirePage("gf-attendance");
  const sp = await searchParams;
  const now = today();
  const date = sp.date && isYmd(sp.date) && sp.date <= now ? sp.date : now;
  const view = sp.view === "missing" || sp.view === "charge" ? sp.view : "day";
  const [data, access, s] = await Promise.all([loadGf(), getAccess(), store()]);
  const since = addDays(now, -MISSING_DAYS);
  const [recent, picked, owing] = await Promise.all([
    s.gfRange<GfAttendance>("gfAttendance", since, now),
    date < since ? s.gfRange<GfAttendance>("gfAttendance", date, date) : [],
    s.gfOpen<GfAttendance>("gfAttendance"),
  ]);
  const records = new Map([...recent, ...picked, ...owing].map((a) => [a.id, a]));

  const mine = areasFor(user, data.areas.filter((a) => a.active));
  const area = mine.find((a) => a.id === sp.area);
  const rooms = new Set((area ? [area] : mine).map((a) => a.id));
  const clock = new Date().toLocaleTimeString("en-GB", { timeZone: "America/New_York", hour: "2-digit", minute: "2-digit" });
  const started = (c: GfClass) => c.date < now || (c.date === now && c.time <= clock);
  const missing = classesBetween(data, since, now).filter((c) => rooms.has(c.areaId) && !c.cancelled && started(c) && records.get(c.key)?.count === undefined);
  const open = owing.filter((a) => rooms.has(a.areaId)).flatMap((a) => a.people.filter(isOpen).map((p) => ({ a, p })));

  const q = (over: Partial<SP>) => {
    const base: Record<string, string | undefined> = { view: view === "day" ? undefined : view, date: view === "day" && date !== now ? date : undefined, area: area?.id, ...over };
    const p = new URLSearchParams(Object.entries(base).filter((e): e is [string, string] => !!e[1]));
    return `/gf/attendance${p.size ? `?${p}` : ""}`;
  };

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Attendance</h1>
          <div className="muted">{view === "day" ? fmtDay(date, { weekday: "long", month: "long", day: "numeric" }) : view === "missing" ? `Classes without a headcount, last ${MISSING_DAYS} days` : "People who still have to be charged or checked"}</div>
        </div>
        <ViewSwitch items={[
          { href: q({ view: undefined, date: undefined }), label: "Day", active: view === "day" },
          { href: q({ view: "missing", date: undefined }), label: `Missing ${missing.length}`, active: view === "missing" },
          { href: q({ view: "charge", date: undefined }), label: `To charge ${open.length}`, active: view === "charge" },
        ]} />
      </div>
      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.done && <div className="notice good">{sp.done}</div>}

      {mine.length > 1 && (
        <nav className="pills gf-areas" aria-label="Area">
          <Link href={q({ area: undefined })} className={!area ? "on" : ""}>All areas</Link>
          {mine.map((a) => <Link key={a.id} href={q({ area: a.id })} className={area?.id === a.id ? "on" : ""}><i className={`gf-dot a${data.areas.indexOf(a) % 6}`} />{a.name}</Link>)}
        </nav>
      )}

      {view === "day" && <DayView data={data} classes={classesBetween(data, date, date).filter((c) => rooms.has(c.areaId))} records={records} date={date} now={now} started={started} q={q} selected={sp.c} canSchedule={!!access?.can("gf-schedule")} />}
      {view === "missing" && (missing.length
        ? <Counts data={data} classes={missing} records={records} started={started} back={q({})} open={(c) => q({ view: undefined, date: c.date, c: c.key })} byDay />
        : <div className="card empty-state"><p className="muted">Every class has a headcount.</p></div>)}
      {view === "charge" && <Owing data={data} open={open} settled={recent.filter((a) => rooms.has(a.areaId)).flatMap((a) => a.people.filter((p) => p.settled).map((p) => ({ a, p })))} back={q({})} />}
    </>
  );
}

const typeName = (data: GfData, id: string) => data.types.find((t) => t.id === id)?.name ?? "Class";

function DayView({ data, classes, records, date, now, started, q, selected, canSchedule }: {
  data: GfData; classes: GfClass[]; records: Map<string, GfAttendance>; date: string; now: string; started: (c: GfClass) => boolean;
  q: (o: Partial<SP>) => string; selected?: string; canSchedule: boolean;
}) {
  const monday = weekStart(date);
  const held = classes.filter((c) => !c.cancelled);
  const counted = held.filter((c) => records.get(c.key)?.count !== undefined);
  const people = counted.reduce((n, c) => n + records.get(c.key)!.count!, 0);
  const sel = classes.find((c) => c.key === selected && !c.cancelled && data.areas.find((a) => a.id === c.areaId)?.signIn);
  const day = (d: string) => q({ date: d === now ? undefined : d });
  const next = addDays(monday, 7);
  return (
    <>
      <div className="gf-weekbar">
        <div className="gf-days">
          <Link className="btn small" href={day(addDays(date, -7))} aria-label="A week earlier" scroll={false}>‹</Link>
          <nav className="pills" aria-label="Day">
            {Array.from({ length: 7 }, (_, i) => addDays(monday, i)).map((d) => {
              const label = <><i>{fmtDay(d, { weekday: "short" })}</i> {Number(d.slice(8))}</>;
              return d > now ? <span key={d}>{label}</span> : <Link key={d} href={day(d)} scroll={false} className={`${d === date ? "on" : ""}${d === now ? " is-today" : ""}`}>{label}</Link>;
            })}
          </nav>
          {next <= now && <Link className="btn small" href={day(addDays(date, 7) > now ? now : addDays(date, 7))} aria-label="A week later" scroll={false}>›</Link>}
        </div>
        <div className="stat-strip">
          <span><b>{people}</b> people</span>
          <span><b>{counted.length}</b> of {held.length} counted</span>
          {classes.length > held.length && <span><b>{classes.length - held.length}</b> cancelled</span>}
        </div>
      </div>
      {classes.length === 0 ? <div className="card empty-state"><p className="muted">No classes this day.</p></div> : (
        <div className={`gf-layout${sel ? " has-panel" : ""}`}>
          <Counts data={data} classes={classes} records={records} started={started} back={q({ c: sel?.key })} open={(c) => q({ c: c.key === sel?.key ? undefined : c.key })} selected={sel?.key} canSchedule={canSchedule} />
          {sel && <SignIn c={sel} data={data} rec={records.get(sel.key)} back={q({ c: sel.key })} close={q({})} />}
        </div>
      )}
    </>
  );
}

/** One line per class with a box for the headcount, saved together. */
function Counts({ data, classes, records, started, back, open, selected, byDay, canSchedule }: {
  data: GfData; classes: GfClass[]; records: Map<string, GfAttendance>; started: (c: GfClass) => boolean; back: string;
  open: (c: GfClass) => string; selected?: string; byDay?: boolean; canSchedule?: boolean;
}) {
  const inst = (id?: string) => data.instructors.find((i) => i.id === id)?.name;
  return (
    <form action={saveCounts} className="card flush">
      <input type="hidden" name="back" value={back} />
      <ul className="gf-att">
        {classes.map((c, i) => {
          const rec = records.get(c.key);
          const area = data.areas.find((a) => a.id === c.areaId);
          const name = typeName(data, c.classTypeId);
          const names = rec?.people.length ?? 0;
          const sub = c.regularId !== undefined && !c.extra;
          return [
            byDay && classes[i - 1]?.date !== c.date ? <li key={c.date} className="day">{fmtDay(c.date, { weekday: "long", month: "short", day: "numeric" })}</li> : null,
            <li key={c.key} id={`c-${c.key}`} className={`a${area ? data.areas.indexOf(area) % 6 : 0}${c.cancelled ? " off" : ""}${c.key === selected ? " on" : ""}`}>
              <span className="t">{fmtTime(c.time)}</span>
              <div>
                <b><i className="gf-dot" title={area?.name} />{name}</b>
                <div className="sub">
                  <span>{inst(c.instructorId) ?? "No instructor"}</span>
                  {sub && !c.cancelled && <i className="gf-tag sub">Sub{inst(c.regularId) ? ` for ${inst(c.regularId)}` : ""}</i>}
                  {c.extra && <i className="gf-tag">Extra</i>}
                  {c.cancelled && <i className="gf-tag off">Cancelled</i>}
                  {canSchedule && <Link href={`/gf/schedule?week=${weekStart(c.date)}&c=${encodeURIComponent(c.key)}`}>Change</Link>}
                </div>
              </div>
              <span className="in">
                {area?.signIn && !c.cancelled && (
                  <Link className="btn small" href={open(c)} scroll={false}>{names ? `${names} signed in` : "Sign-in"}</Link>
                )}
              </span>
              {c.cancelled || c.date > today() ? <span className="none">–</span> : (
                <>
                  <input type="hidden" name={`d_${c.key}`} value={c.date} />
                  <input type="hidden" name={`o_${c.key}`} value={rec?.count ?? ""} />
                  <input key={rec?.count ?? "x"} name={`n_${c.key}`} type="number" inputMode="numeric" min={0} max={500} step={1} defaultValue={rec?.count}
                    aria-label={`People at ${name}, ${fmtTime(c.time)}`} className={rec?.count === undefined && started(c) ? "due" : ""} />
                </>
              )}
            </li>,
          ];
        })}
      </ul>
      <div className="gf-att-foot"><PendingButton className="btn primary" pending="Saving…">Save counts</PendingButton></div>
    </form>
  );
}

/** Who signed in to one class, with a line to add the next person. */
function SignIn({ c, data, rec, back, close }: { c: GfClass; data: GfData; rec?: GfAttendance; back: string; close: string }) {
  const people = rec?.people ?? [];
  const matches = rec?.count === people.length;
  const ids = <><input type="hidden" name="back" value={back} /><input type="hidden" name="key" value={c.key} /><input type="hidden" name="date" value={c.date} /></>;
  return (
    <aside key={c.key} className="card gf-panel" aria-label="Sign-in">
      <div className="gf-panel-head">
        <div>
          <div className="small muted">{fmtTime(c.time)} · {data.instructors.find((i) => i.id === c.instructorId)?.name ?? "No instructor"}</div>
          <h2>{typeName(data, c.classTypeId)}</h2>
          <div className="muted">{people.length} signed in{rec?.count !== undefined && !matches ? ` · headcount ${rec.count}` : ""}</div>
        </div>
        <Link href={close} className="btn ghost small" aria-label="Close" scroll={false}>✕</Link>
      </div>
      <form action={addPerson} className="gf-panel-form gf-add">
        {ids}
        <div className="form-grid two">
          <div className="field"><label htmlFor="p-first">First name</label><input id="p-first" name="first" type="text" maxLength={40} required autoComplete="off" /></div>
          <div className="field"><label htmlFor="p-last">Last name</label><input id="p-last" name="last" type="text" maxLength={40} autoComplete="off" /></div>
        </div>
        <div className="form-grid two">
          <div className="field">
            <label htmlFor="p-flag">Status</label>
            <select id="p-flag" name="flag" defaultValue="">
              <option value="">Member</option>
              <option value="charge">To charge</option>
              <option value="paid">Paid</option>
              <option value="prospect">Prospect</option>
              <option value="check">Check</option>
            </select>
          </div>
          <div className="field"><label htmlFor="p-note">Note</label><input id="p-note" name="note" type="text" maxLength={120} placeholder="Optional" autoComplete="off" /></div>
        </div>
        <button className="btn primary small" type="submit">Sign in</button>
      </form>
      {people.length > 0 && !matches && (
        <form action={closeSignIn} className="gf-end">{ids}<button className="btn small" type="submit">{rec?.count === undefined ? "Close sign-in" : "Use names"}, headcount {people.length}</button></form>
      )}
      {people.length > 0 && (
        <ul className="gf-people">
          {people.map((p) => (
            <li key={p.id}>
              <div>{p.name}{p.note && <div className="small muted">{p.note}</div>}</div>
              {p.flag && <i className={`gf-tag ${p.settled ? "" : FLAG[p.flag].cls}`}>{p.settled ? "Settled" : FLAG[p.flag].label}</i>}
              <form action={removePerson}>{ids}<input type="hidden" name="person" value={p.id} /><button className="btn ghost small" type="submit" aria-label={`Remove ${p.name}`}>✕</button></form>
            </li>
          ))}
        </ul>
      )}
    </aside>
  );
}

type Owed = { a: GfAttendance; p: GfPerson };

function Owing({ data, open, settled, back }: { data: GfData; open: Owed[]; settled: Owed[]; back: string }) {
  const newest = (x: Owed, y: Owed) => y.a.date.localeCompare(x.a.date) || y.a.time.localeCompare(x.a.time);
  const row = ({ a, p }: Owed) => (
    <li key={`${a.id}-${p.id}`}>
      <div><b>{p.name}</b>{p.note && <div className="small muted">{p.note}</div>}</div>
      <div className="cls small muted">{typeName(data, a.classTypeId)}, {fmtDay(a.date, { weekday: "short", month: "short", day: "numeric" })} {fmtTime(a.time)}</div>
      <span className="flag">{p.settled
        ? <span className="small muted">{p.settled.by === "the sheet" ? "Settled on the sheet" : `Settled by ${p.settled.by}`}</span>
        : <i className={`gf-tag ${FLAG[p.flag!].cls}`}>{FLAG[p.flag!].label}</i>}</span>
      <form action={settlePerson}>
        <input type="hidden" name="back" value={back} /><input type="hidden" name="key" value={a.id} /><input type="hidden" name="date" value={a.date} /><input type="hidden" name="person" value={p.id} />
        {p.settled && <input type="hidden" name="undo" value="1" />}
        <button className={`btn small${p.settled ? " ghost" : ""}`} type="submit">{p.settled ? "Reopen" : "Settle"}</button>
      </form>
    </li>
  );
  return (
    <>
      {open.length ? <div className="card flush"><ul className="gf-owe">{open.sort(newest).map(row)}</ul></div>
        : <div className="card empty-state"><p className="muted">Nobody left to charge.</p></div>}
      {settled.length > 0 && (
        <details className="card flush section paused-group">
          <summary>Settled, last {MISSING_DAYS} days <span className="muted">{settled.length}</span></summary>
          <ul className="gf-owe">{settled.sort(newest).map(row)}</ul>
        </details>
      )}
    </>
  );
}
