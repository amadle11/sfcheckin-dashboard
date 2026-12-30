import Link from "next/link";
import { getAccess } from "@/lib/access";
import { notFound, redirect } from "next/navigation";
import { getSettings } from "@/lib/settings";
import { classesBetween, fmtTime, instructorFor, loadGf, weekStart } from "@/lib/gf";
import { addDays, fmtDay, today } from "@/lib/timeOff";

export const metadata = { title: "My classes · Signature Fitness" };

// An instructor's own view: the classes they teach, the ones someone is covering for them,
// and anything cancelled. Matched to them by the email on their instructor record (Setup).
export default async function MyClassesPage() {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can("gf-classes")) notFound();
  const { user } = access;
  const [data, settings] = await Promise.all([loadGf(), getSettings()]);
  const me = instructorFor(user, data.instructors);
  const now = today();
  const end = addDays(weekStart(now), settings.groupFitness!.weeksAhead * 7 - 1);

  const head = (
    <div className="page-head">
      <div>
        <h1>My classes</h1>
        <div className="muted">{me ? `${me.name} · next ${settings.groupFitness!.weeksAhead} weeks` : "Your teaching schedule"}</div>
      </div>
      {access.can("gf-schedule") && <Link className="btn" href="/gf/schedule">Full schedule</Link>}
    </div>
  );

  if (!me) {
    return (
      <>
        {head}
        <div className="card empty-state">
          <h2>You&apos;re not linked to an instructor yet</h2>
          <p className="muted">
            {access.can("gf-setup")
              ? <>Add your email ({user.email}) to your name on <Link href="/gf/setup?tab=instructors">Setup › Instructors</Link>.</>
              : <>Ask a manager to add {user.email} to your instructor profile.</>}
          </p>
        </div>
      </>
    );
  }

  const all = classesBetween(data, now, end).filter((c) => c.instructorId === me.id || c.regularId === me.id);
  const typeName = (id: string) => data.types.find((t) => t.id === id)?.name ?? "Class";
  const areaName = (id: string) => data.areas.find((a) => a.id === id)?.name ?? "";
  const instName = (id?: string) => data.instructors.find((i) => i.id === id)?.name;
  const teaching = all.filter((c) => c.instructorId === me.id && !c.cancelled);
  const thisWeek = teaching.filter((c) => c.date <= addDays(weekStart(now), 6));
  const weeks = [...new Set(all.map((c) => weekStart(c.date)))];

  return (
    <>
      {head}
      <div className="stat-strip">
        <span><b>{thisWeek.length}</b> this week</span>
        <span><b>{teaching.length}</b> in the next {settings.groupFitness!.weeksAhead} weeks</span>
        {teaching[0] && <span>Next: <b>{teaching[0].date === now ? "Today" : fmtDay(teaching[0].date)}</b> {fmtTime(teaching[0].time)}</span>}
      </div>

      {weeks.length === 0 && <div className="card empty-state"><p className="muted">Nothing on your schedule.</p></div>}
      <div className="gf-mine">
        {weeks.map((w) => (
          <section key={w} className="card gf-mweek">
            <h3>{w === weekStart(now) ? "This week" : w === addDays(weekStart(now), 7) ? "Next week" : `Week of ${fmtDay(w, { month: "short", day: "numeric" })}`}</h3>
            <ul>
              {all.filter((c) => weekStart(c.date) === w).map((c) => {
                const covered = c.instructorId !== me.id;
                return (
                  <li key={c.key} className={`${c.cancelled || covered ? "off" : ""}${c.date === now ? " today" : ""}`}>
                    <span className="d">{c.date === now ? "Today" : `${fmtDay(c.date, { weekday: "short" })} ${Number(c.date.slice(8))}`}</span>
                    <span className="t">{fmtTime(c.time)}</span>
                    <div>
                      <b>{typeName(c.classTypeId)}</b>
                      <div className="small muted">
                        {areaName(c.areaId)}{c.minutes ? ` · ${c.minutes} min` : ""}
                        {c.note && <> · {c.note}</>}
                      </div>
                    </div>
                    <span className="gf-state">
                      {c.cancelled ? <i className="gf-tag off">Cancelled</i>
                        : covered ? <i className="gf-tag">{instName(c.instructorId) ? `Covered by ${instName(c.instructorId)}` : "Needs a sub"}</i>
                        : c.regularId ? <i className="gf-tag sub">You&apos;re subbing</i>
                        : c.extra ? <i className="gf-tag">Extra</i> : null}
                    </span>
                  </li>
                );
              })}
            </ul>
          </section>
        ))}
      </div>
    </>
  );
}
