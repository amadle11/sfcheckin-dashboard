import LazyDetails from "@/components/LazyDetails";
import Link from "next/link";
import { getAccess, requirePage } from "@/lib/access";
import { getSettings } from "@/lib/settings";
import { WEEK_ORDER, WEEKDAYS, areasFor, canScheduleArea, classesBetween, dayOf, fmtTime, loadGf, parseWeek, weekStart, type GfClass, type GfData } from "@/lib/gf";
import { addDays, fmtDay, today } from "@/lib/timeOff";
import ViewSwitch from "@/components/ViewSwitch";
import { shortName } from "@/components/GfBits";
import { ClassTypeSelect, GfOptionsProvider, InstructorSelect, type GfOptions } from "@/components/GfSelects";
import { store } from "@/lib/store";
import type { GfArea, GfAttendance, GfSlot } from "@/lib/types";
import { addExtraClass, changeClass, endSlot, saveSlot } from "../actions";

export const metadata = { title: "Schedule · Signature Fitness" };

type SP = { view?: string; week?: string; area?: string; c?: string; edit?: string; done?: string; error?: string };

export default async function SchedulePage({ searchParams }: { searchParams: Promise<SP> }) {
  const user = await requirePage("gf-schedule");
  const sp = await searchParams;
  const [data, settings] = await Promise.all([loadGf(), getSettings()]);
  const mine = areasFor(user, data.areas.filter((a) => a.active));
  const area = mine.find((a) => a.id === sp.area);
  const shown = area ? [area] : mine;
  const view = sp.view === "template" ? "template" : "week";
  const week = parseWeek(sp.week);
  const now = today();
  // Headcounts only exist for days that have happened.
  const attendance = view === "week" && week <= now ? await (await store()).gfRange<GfAttendance>("gfAttendance", week, addDays(week, 6)) : [];
  const canCount = !!(await getAccess())?.can("gf-attendance");
  const q = (over: Partial<SP>) => {
    const base: Record<string, string | undefined> = { view: view === "template" ? "template" : undefined, week: view === "week" && week !== weekStart(now) ? week : undefined, area: area?.id, ...over };
    const p = new URLSearchParams(Object.entries(base).filter((e): e is [string, string] => !!e[1]));
    return `/gf/schedule${p.size ? `?${p}` : ""}`;
  };
  const back = q({});

  if (data.areas.length === 0) {
    return (
      <>
        <div className="page-head"><div><h1>Schedule</h1></div></div>
        <div className="card empty-state">
          <h2>No schedule yet</h2>
          <p className="muted">{user.role === "admin" ? <>Bring the weekly templates and instructors over from the sheets on <Link href="/gf/setup?tab=import">Setup</Link>.</> : "An admin needs to set up Group Fitness first."}</p>
        </div>
      </>
    );
  }

  // Every edit form picks from the same lists, so the page carries them once.
  const options: GfOptions = {
    types: data.types.map(({ id, name, areaId, active }) => ({ id, name, areaId, active })),
    instructors: data.instructors.map(({ id, name, areaIds, active }) => ({ id, name, areaIds, active })),
  };

  return (
    <GfOptionsProvider options={options}>
      <div className="page-head">
        <div>
          <h1>Schedule</h1>
          <div className="muted">{view === "week" ? weekLabel(week) : "The regular week, with the date each change starts"}</div>
        </div>
        <div className="row head-actions">
          <ViewSwitch items={[
            { href: `/gf/schedule${area ? `?area=${area.id}` : ""}`, label: "Week", active: view === "week" },
            { href: `/gf/schedule?view=template${area ? `&area=${area.id}` : ""}`, label: "Template", active: view === "template" },
          ]} />
          <details className="add">
            <summary className="btn primary">{view === "week" ? "+ Extra class" : "+ Weekly class"}</summary>
            <div className="card pop">
              {view === "week" ? (
                <>
                  <h3>Extra class</h3>
                  <p className="small muted">A one-off: a workshop, a pop-up or a makeup. The template doesn&apos;t change.</p>
                  <ExtraForm data={data} areas={shown} back={back} date={week <= now && now <= addDays(week, 6) ? now : week} />
                </>
              ) : (
                <>
                  <h3>Weekly class</h3>
                  <SlotForm areas={shown} back={back} />
                </>
              )}
            </div>
          </details>
        </div>
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.done && <div className="notice good">{sp.done}</div>}

      {mine.length > 1 && (
        <nav className="pills gf-areas" aria-label="Area">
          <Link href={q({ area: undefined, c: undefined })} className={!area ? "on" : ""}>All areas</Link>
          {mine.map((a) => <Link key={a.id} href={q({ area: a.id, c: undefined })} className={area?.id === a.id ? "on" : ""}><i className={`gf-dot a${data.areas.indexOf(a) % 6}`} />{a.name}</Link>)}
        </nav>
      )}

      {view === "week"
        ? <WeekView data={data} areas={shown} week={week} now={now} q={q} selected={sp.c} back={back} weeksAhead={settings.groupFitness!.weeksAhead} user={user} counts={new Map(attendance.map((a) => [a.id, a]))} canCount={canCount} />
        : <TemplateView data={data} areas={shown} now={now} q={q} edit={sp.edit} back={back} />}
    </GfOptionsProvider>
  );
}

function weekLabel(week: string) {
  const end = addDays(week, 6);
  const sameMonth = week.slice(0, 7) === end.slice(0, 7);
  return `Week of ${fmtDay(week, { month: "short", day: "numeric" })} – ${fmtDay(end, sameMonth ? { day: "numeric" } : { month: "short", day: "numeric" })}`;
}

// ------------------------------------------------------------------ week

function WeekView({ data, areas, week, now, q, selected, back, weeksAhead, user, counts, canCount }: {
  data: GfData; areas: GfArea[]; week: string; now: string; q: (o: Partial<SP>) => string; selected?: string; back: string; weeksAhead: number;
  user: Parameters<typeof canScheduleArea>[0]; counts: Map<string, GfAttendance>; canCount: boolean;
}) {
  const ids = new Set(areas.map((a) => a.id));
  const classes = classesBetween(data, week, addDays(week, 6)).filter((c) => ids.has(c.areaId));
  const days = Array.from({ length: 7 }, (_, i) => addDays(week, i));
  const sel = classes.find((c) => c.key === selected);
  const typeName = (id: string) => data.types.find((t) => t.id === id)?.name ?? "Class";
  const instName = (id?: string) => data.instructors.find((i) => i.id === id)?.name;
  const areaIdx = (id: string) => data.areas.findIndex((a) => a.id === id) % 6;
  const held = classes.filter((c) => !c.cancelled);
  const subs = held.filter((c) => c.regularId !== undefined && !c.extra).length;
  const open = held.filter((c) => !c.instructorId).length;
  const people = held.reduce((n, c) => n + (counts.get(c.key)?.count ?? 0), 0);
  const lastWeek = weekStart(addDays(now, weeksAhead * 7 - 1));

  return (
    <>
      <div className="gf-weekbar">
        <div className="row">
          <Link className="btn small" href={q({ week: addDays(week, -7), c: undefined })} aria-label="Previous week" scroll={false}>‹</Link>
          {week !== weekStart(now) && <Link className="btn small" href={q({ week: undefined, c: undefined })} scroll={false}>This week</Link>}
          <Link className="btn small" href={q({ week: addDays(week, 7), c: undefined })} aria-label="Next week" scroll={false}>›</Link>
        </div>
        <div className="stat-strip">
          <span><b>{held.length}</b> classes</span>
          <span><b>{subs}</b> {subs === 1 ? "sub" : "subs"}</span>
          <span><b>{classes.length - held.length}</b> cancelled</span>
          {people > 0 && <span><b>{people.toLocaleString("en-US")}</b> people</span>}
          {open > 0 && <span className="hot"><b>{open}</b> without an instructor</span>}
        </div>
      </div>
      {week > lastWeek && <p className="small muted">Instructors see {weeksAhead} weeks ahead in My classes; this week is past that.</p>}

      <div className={`gf-layout${sel ? " has-panel" : ""}`}>
        <div className="gf-week card flush">
          {days.map((d) => {
            const list = classes.filter((c) => c.date === d);
            return (
              <section key={d} className={`gf-day${d === now ? " today" : ""}${d < now ? " past" : ""}`}>
                <h3><span>{fmtDay(d, { weekday: "short" })}</span> <b>{fmtDay(d, { day: "numeric" })}</b></h3>
                {list.length === 0 && <p className="gf-none">No classes</p>}
                {list.map((c) => (
                  <Link key={c.key} href={q({ c: c.key === selected ? undefined : c.key })} scroll={false}
                    className={`gf-cls a${areaIdx(c.areaId)}${c.cancelled ? " off" : ""}${c.key === selected ? " on" : ""}`}>
                    <span className="t">{fmtTime(c.time)}</span>
                    <b>{typeName(c.classTypeId)}</b>
                    <span className="who">
                      {c.instructorId ? shortName(instName(c.instructorId)) : <em>No instructor</em>}
                      {c.regularId !== undefined && !c.cancelled && !c.extra && <i className="gf-tag sub">Sub</i>}
                      {c.extra && <i className="gf-tag">Extra</i>}
                      {c.cancelled && <i className="gf-tag off">Cancelled</i>}
                      {!c.cancelled && counts.get(c.key)?.count !== undefined && <span className="gf-n" title="People">{counts.get(c.key)!.count}</span>}
                    </span>
                  </Link>
                ))}
              </section>
            );
          })}
        </div>
        {sel && <ClassPanel c={sel} data={data} back={back} close={q({ c: undefined })} canEdit={canScheduleArea(user, sel.areaId)} q={q} count={counts.get(sel.key)?.count} canCount={canCount && sel.date <= now} />}
      </div>
    </>
  );
}

function ClassPanel({ c, data, back, close, canEdit, q, count, canCount }: { c: GfClass; data: GfData; back: string; close: string; canEdit: boolean; count?: number; canCount: boolean; q: (o: Partial<SP>) => string }) {
  const type = data.types.find((t) => t.id === c.classTypeId);
  const area = data.areas.find((a) => a.id === c.areaId);
  const inst = data.instructors.find((i) => i.id === c.instructorId);
  const regular = data.instructors.find((i) => i.id === c.regularId);
  const panelBack = `${back}${back.includes("?") ? "&" : "?"}c=${encodeURIComponent(c.key)}`;
  return (
    <aside key={c.key} className="card gf-panel" aria-label="Class">
      <div className="gf-panel-head">
        <div>
          <div className="small muted">{area?.name} · {fmtDay(c.date, { weekday: "long", month: "short", day: "numeric" })}</div>
          <h2>{type?.name ?? "Class"}</h2>
          <div className="muted">{fmtTime(c.time)}{c.minutes ? ` · ${c.minutes} min` : ""}</div>
        </div>
        <Link href={close} className="btn ghost small" aria-label="Close" scroll={false}>✕</Link>
      </div>
      <dl className="gf-facts">
        <div><dt>Teaching</dt><dd>{inst?.name ?? <span className="warn-text">Nobody yet</span>}</dd></div>
        {regular && <div><dt>Regular</dt><dd>{regular.name}</dd></div>}
        {c.cancelled && <div><dt>Status</dt><dd><span className="pill bad">Cancelled</span></dd></div>}
        {!c.cancelled && (count !== undefined || canCount) && (
          <div><dt>People</dt><dd>{count ?? <span className="muted">Not entered</span>}{canCount && <> · <Link href={`/gf/attendance?date=${c.date}#c-${c.key}`}>Attendance</Link></>}</dd></div>
        )}
        {c.note && <div><dt>Note</dt><dd>{c.note}</dd></div>}
        {c.change && <div><dt>Changed</dt><dd className="small muted">by {c.change.updatedBy}, {fmtDay(dayOf(c.change.updatedAt), { month: "short", day: "numeric" })}</dd></div>}
      </dl>
      {canEdit ? (
        <form action={changeClass} className="gf-panel-form">
          <input type="hidden" name="back" value={panelBack} />
          <input type="hidden" name="date" value={c.date} />
          {c.slotId && <input type="hidden" name="slotId" value={c.slotId} />}
          {c.change && <input type="hidden" name="changeId" value={c.change.id} />}
          {area && (
            <div className="field">
              <label htmlFor="gf-type">Class this day</label>
              <ClassTypeSelect id="gf-type" areas={[area]} value={c.classTypeId} />
            </div>
          )}
          <div className="field">
            <label htmlFor="gf-inst">Who teaches it this day</label>
            <InstructorSelect id="gf-inst" areaId={c.areaId} value={c.instructorId} />
          </div>
          <div className="form-grid two">
            <div className="field">
              <label htmlFor="gf-time">Time</label>
              <input id="gf-time" name="time" type="time" defaultValue={c.time} required />
            </div>
            <div className="field">
              <label htmlFor="gf-note">Note</label>
              <input id="gf-note" name="note" type="text" maxLength={200} defaultValue={c.note} placeholder="Optional" />
            </div>
          </div>
          <div className="row gf-panel-actions">
            <button className="btn primary small" type="submit" name="do" value="save">Save</button>
            {c.cancelled
              ? <button className="btn small" type="submit" name="do" value="restore">Put back on</button>
              : <button className="btn danger small" type="submit" name="do" value="cancel">Cancel class</button>}
            {c.change && <button className="btn ghost small" type="submit" name="do" value="reset">{c.extra ? "Remove extra class" : "Undo changes"}</button>}
          </div>
        </form>
      ) : <p className="small muted">This area isn&apos;t yours to schedule.</p>}
      {c.slotId && canEdit && (
        <p className="small"><Link href={q({ view: "template", week: undefined, c: undefined, edit: c.slotId }) + `#slot-${c.slotId}`}>Change it every week →</Link></p>
      )}
    </aside>
  );
}

function ExtraForm({ data, areas, back, date }: { data: GfData; areas: GfArea[]; back: string; date: string }) {
  return (
    <form action={addExtraClass}>
      <input type="hidden" name="back" value={back} />
      <div className="field">
        <label htmlFor="x-type">Class</label>
        <ClassTypeSelect id="x-type" areas={areas} />
      </div>
      <div className="form-grid">
        <div className="field"><label htmlFor="x-date">Date</label><input id="x-date" name="date" type="date" defaultValue={date} required /></div>
        <div className="field"><label htmlFor="x-time">Time</label><input id="x-time" name="time" type="time" required /></div>
        <div className="field"><label htmlFor="x-min">Minutes</label><input id="x-min" name="minutes" type="number" min={15} max={240} step={5} placeholder="Optional" /></div>
      </div>
      <div className="field">
        <label htmlFor="x-inst">Instructor</label>
        <InstructorSelect id="x-inst" areaId={areas.length === 1 ? areas[0].id : undefined} />
      </div>
      <div className="field"><label htmlFor="x-note">Note</label><input id="x-note" name="note" type="text" maxLength={200} placeholder="Optional" /></div>
      <button className="btn primary" type="submit">Add class</button>
    </form>
  );
}

// ------------------------------------------------------------------ template

function SlotForm({ areas, back, slot, now }: { areas: GfArea[]; back: string; slot?: GfSlot; now?: string }) {
  const k = slot?.id ?? "new";
  const start = slot && now ? (slot.from > now ? slot.from : weekStart(addDays(now, 7))) : weekStart(addDays(today(), 7));
  return (
    <form action={saveSlot}>
      <input type="hidden" name="back" value={back} />
      {slot && <input type="hidden" name="id" value={slot.id} />}
      <div className="field">
        <label htmlFor={`s-type-${k}`}>Class</label>
        <ClassTypeSelect id={`s-type-${k}`} areas={areas} value={slot?.classTypeId} />
      </div>
      <div className="form-grid">
        <div className="field">
          <label htmlFor={`s-day-${k}`}>Day</label>
          <select id={`s-day-${k}`} name="weekday" defaultValue={slot?.weekday ?? 1}>
            {WEEK_ORDER.map((d) => <option key={d} value={d}>{WEEKDAYS[d]}</option>)}
          </select>
        </div>
        <div className="field"><label htmlFor={`s-time-${k}`}>Time</label><input id={`s-time-${k}`} name="time" type="time" defaultValue={slot?.time} required /></div>
        <div className="field"><label htmlFor={`s-min-${k}`}>Minutes</label><input id={`s-min-${k}`} name="minutes" type="number" min={15} max={240} step={5} defaultValue={slot?.minutes} placeholder="Optional" /></div>
      </div>
      <div className="field">
        <label htmlFor={`s-inst-${k}`}>Instructor</label>
        <InstructorSelect id={`s-inst-${k}`} areaId={slot?.areaId} value={slot?.instructorId} />
      </div>
      <div className="field">
        <label htmlFor={`s-from-${k}`}>{slot ? "Change starts" : "First class"}</label>
        <input id={`s-from-${k}`} name="from" type="date" defaultValue={start} required />
        {slot && <p className="small muted" style={{ margin: "6px 0 0" }}>Weeks before this keep the current class.</p>}
      </div>
      <button className="btn primary" type="submit">{slot ? "Save change" : "Add to template"}</button>
    </form>
  );
}

function TemplateView({ data, areas, now, q, edit, back }: { data: GfData; areas: GfArea[]; now: string; q: (o: Partial<SP>) => string; edit?: string; back: string }) {
  const live = data.slots.filter((s) => !s.to || s.to >= now);
  const typeName = (id: string) => data.types.find((t) => t.id === id)?.name ?? "Class";
  const instName = (id?: string) => data.instructors.find((i) => i.id === id)?.name;
  return (
    <div className="gf-template">
      {areas.map((a) => {
        const slots = live.filter((s) => s.areaId === a.id);
        return (
          <section key={a.id} className="card flush section">
            <div className="card-head gf-area-head"><h2><i className={`gf-dot a${data.areas.indexOf(a) % 6}`} />{a.name}</h2><span className="muted small">{slots.filter((s) => s.from <= now).length} classes a week</span></div>
            {slots.length === 0 && <p className="empty" style={{ padding: "var(--s4) var(--s5)" }}>Nothing on the template yet.</p>}
            {WEEK_ORDER.map((d) => {
              const day = slots.filter((s) => s.weekday === d).sort((x, y) => x.time.localeCompare(y.time) || x.from.localeCompare(y.from));
              if (!day.length) return null;
              return (
                <div key={d} className="gf-tday">
                  <h3>{WEEKDAYS[d]}</h3>
                  <ul>
                    {day.map((s) => (
                      <li key={s.id} id={`slot-${s.id}`} className={s.id === edit ? "on" : ""}>
                        <span className="t">{fmtTime(s.time)}</span>
                        <b>{typeName(s.classTypeId)}</b>
                        <span className="who">{instName(s.instructorId) ?? <em>No instructor</em>}</span>
                        <span className="when small muted">
                          {s.from > now ? <span className="pill">From {fmtDay(s.from, { month: "short", day: "numeric" })}</span> : null}
                          {s.to ? <span className="pill">Until {fmtDay(s.to, { month: "short", day: "numeric" })}</span> : null}
                        </span>
                        <LazyDetails className="add" open={s.id === edit} summary={<summary className="btn small">Edit</summary>}>
                          <div className="card pop">
                            <h3>{typeName(s.classTypeId)}</h3>
                            <SlotForm areas={[a]} back={back} slot={s} now={now} />
                            <form action={endSlot} className="remove gf-end">
                              <input type="hidden" name="back" value={back} />
                              <input type="hidden" name="id" value={s.id} />
                              <label className="small muted" htmlFor={`end-${s.id}`}>Stop it from</label>
                              <input id={`end-${s.id}`} name="from" type="date" defaultValue={s.from > now ? s.from : weekStart(addDays(now, 7))} required />
                              <button className="btn danger small" type="submit">Take off template</button>
                            </form>
                          </div>
                        </LazyDetails>
                      </li>
                    ))}
                  </ul>
                </div>
              );
            })}
          </section>
        );
      })}
      <p className="small muted">Changes start on the date you pick, so past weeks and reports keep what really ran. To change one day only, use the <Link href={q({ view: undefined, edit: undefined })}>Week</Link> view.</p>
    </div>
  );
}
