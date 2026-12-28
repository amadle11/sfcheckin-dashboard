"use client";
import Link from "next/link";
import { useEffect, useState } from "react";
import Avatars, { type Person } from "./Avatars";

// Top of Home: a greeting, then who's off as one small card. A calendar page shows the day and
// the names beside it; the days after it carry the initials of whoever is off. Pick a day and the
// page turns to it.

export type { Person };
export interface DayOut { date: string; dow: string; day: string; people: Person[]; today: boolean }
export interface Off { name: string; short: string; type: string; back: string }

function Clock({ initial }: { initial: string }) {
  const [t, setT] = useState(initial);
  useEffect(() => {
    const fmt = () => new Date().toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });
    setT(fmt());
    const id = setInterval(() => setT(fmt()), 15_000);
    return () => clearInterval(id);
  }, []);
  return <span className="clock" suppressHydrationWarning>{t}</span>;
}

const part = (ymd: string, opts: Intl.DateTimeFormatOptions) => new Date(`${ymd}T12:00:00Z`).toLocaleDateString("en-US", { ...opts, timeZone: "UTC" });

export default function HomeHero({ dateLabel, time, today, off, week, href, title }: {
  dateLabel: string;
  time: string;
  /** Today, YYYY-MM-DD. */
  today: string;
  /** null when this person can't see floor staff time off. */
  off: Off[] | null;
  week: DayOut[];
  href?: string;
  title?: string;
}) {
  // 0 is today, 1 to 7 the days after.
  const [pick, setPick] = useState(0);
  const head = (
    <div className="page-head">
      <div>
        <h1>{title ?? "Welcome"}</h1>
        <div className="muted">{dateLabel}, <Clock initial={time} /></div>
      </div>
    </div>
  );
  if (off === null) return head;

  const days = [
    { date: today, dow: "Today", day: part(today, { day: "numeric" }), people: off as Person[] },
    ...week,
  ];
  const shown = days[pick] ?? days[0];
  const n = shown.people.length;
  const when = pick === 0 ? "today" : part(shown.date, { weekday: "long" });

  return (
    <>
      {head}
      <section className="card offs" aria-label="Floor staff off">
        <div className="who-day" aria-live="polite">
          <span className={`leaf${pick === 0 ? " now" : ""}`} key={pick} aria-hidden>
            <i>{part(shown.date, { month: "short" })}</i>
            <b>{shown.day}</b>
          </span>
          <div className="who-names">
            <h2>{n ? `${n} off ${when}` : `Everyone's in ${when}`}</h2>
            {n === 0 ? <p>No floor staff are off.</p> : (
              <ul>
                {pick === 0
                  ? off.map((p) => <li key={p.name}><b>{p.short}</b> {p.type}, back {p.back}</li>)
                  : shown.people.map((p) => <li key={p.name}><b>{p.short}</b></li>)}
              </ul>
            )}
          </div>
        </div>
        <div className="who-week" role="group" aria-label="Today and the next 7 days">
          {days.map((d, i) => (
            <button
              key={d.date} type="button" className={i === pick ? "on" : ""} aria-pressed={i === pick}
              aria-label={`${i ? part(d.date, { weekday: "long", month: "short", day: "numeric" }) : "Today"}: ${d.people.length ? d.people.map((p) => p.name).join(", ") + " off" : "everyone in"}`}
              onClick={() => setPick(i)}
            >
              <span className="wd" data-day={d.day}>{d.dow}{i > 0 && <b> {d.day}</b>}</span>
              {/* On a phone there's room for one disc: initials for one person, a count for more. */}
              {d.people.length > 1 && <span className={`avs tally${i === 0 ? " red" : ""}`}><span className="av">{d.people.length}</span></span>}
              {d.people.length ? <Avatars people={d.people} max={d.people.length > 3 ? 2 : 3} tone={i === 0 ? "red" : undefined} /> : <span className="in">All in</span>}
            </button>
          ))}
        </div>
        {href && <Link className="who-link" href={href}>Floor Staff</Link>}
      </section>
    </>
  );
}
