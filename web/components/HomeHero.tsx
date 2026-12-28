"use client";
import Link from "next/link";
import { useEffect, useState } from "react";
import type { Person } from "./Avatars";

// Home: the loaded bar. One plate per day, today in red and the next seven in black steel, and
// the more people are off, the bigger the plate. The plates slide on as the page opens (CSS only,
// so it runs before the scripts arrive and stays still under reduced motion). Pick a plate to see
// who's off that day. Plate pictures are in /public/steel, one per size, all on the same bar.

export type { Person };
export interface DayOut { date: string; dow: string; day: string; people: Person[]; today: boolean }
export interface Off { name: string; short: string; type: string; back: string }

const SIZES = 5;
/** Widest radius is 1; everything in the scene is measured in it (see .bell in globals.css). */
const RADIUS = [0, 0.46, 0.6, 0.74, 0.87, 1];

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

/** One plate (or a collar when nobody is off), with the length of bar that runs out through it. */
function Plate({ count, red }: { count: number; red?: boolean }) {
  const size = Math.min(SIZES, count);
  return (
    <span className="plate" style={{ "--r": RADIUS[size] } as React.CSSProperties} aria-hidden>
      <span className="plate-in">
        {size
          ? <img className="plate-img" src={`/steel/plate-${red ? "red" : "steel"}-${size}.webp`} alt="" draggable={false} />
          : <img className="plate-img clip" src="/steel/clip.webp" alt="" draggable={false} />}
        <i className="plate-bar" />
      </span>
    </span>
  );
}

const offWords = (n: number) => (n === 0 ? "All in" : `${n} off`);
const dayName = (ymd: string, weekday: "short" | "long") => new Date(`${ymd}T12:00:00Z`).toLocaleDateString("en-US", { weekday, month: "short", day: "numeric", timeZone: "UTC" });
const longDow = (ymd: string) => dayName(ymd, "long");
const shortDow = (ymd: string) => dayName(ymd, "short");

export default function HomeHero({ dateLabel, time, off, week, href, title, tall }: {
  dateLabel: string;
  time: string;
  /** null when this person can't see floor staff time off. */
  off: Off[] | null;
  week: DayOut[];
  href?: string;
  title?: string;
  /** Nothing else on the page: the scene takes the whole screen. */
  tall?: boolean;
}) {
  // 0 is today, 1 to 7 the days after.
  const [pick, setPick] = useState(0);
  const day = pick > 0 ? week[pick - 1] : null;

  if (off === null) {
    return (
      <section className={`bell quiet${tall ? " tall" : ""}`}>
        <div className="bell-top">
          <div><h1>{title ?? "Welcome"}</h1><p className="bell-date">{dateLabel}, <Clock initial={time} /></p></div>
        </div>
        <div className="bell-stage" aria-hidden>
          <i className="bell-bar" />
          <div className="bell-days">
            {[5, 5, 4, 3, 1].map((s, i) => <span key={i} className="bell-day" style={{ "--i": i } as React.CSSProperties}><Plate count={s} red={i === 0} /></span>)}
          </div>
          <i className="bell-glint" />
        </div>
      </section>
    );
  }

  const slots = [
    { key: "today", dow: "Today", num: "", people: off as Person[], label: "Today" },
    ...week.map((d) => ({ key: d.date, dow: d.dow, num: d.day, people: d.people, label: longDow(d.date) })),
  ];

  return (
    <section className={`bell${tall ? " tall" : ""}`} aria-label="Floor staff off">
      <div className="bell-top">
        <div>
          <h1>{day ? (day.people.length ? `Off ${shortDow(day.date)}` : `All in ${shortDow(day.date)}`) : off.length ? "Off today" : "Everyone's in"}</h1>
          <p className="bell-date">{dateLabel}, <Clock initial={time} /></p>
        </div>
        {href && <Link className="btn" href={href}>Floor Staff</Link>}
      </div>

      <div className="bell-who" aria-live="polite" key={pick}>
        {day
          ? day.people.length ? <ul>{day.people.map((p) => <li key={p.name}><b>{p.short}</b></li>)}</ul> : <p>No floor staff are off.</p>
          : off.length ? <ul>{off.map((p) => <li key={p.name}><b>{p.short}</b><span>{p.type}</span><span>Back {p.back}</span></li>)}</ul>
          : <p>No floor staff are off today.</p>}
      </div>

      <div className="bell-stage" style={{ "--pick": pick } as React.CSSProperties}>
        <i className="bell-lamp" aria-hidden />
        <i className="bell-bar" aria-hidden />
        <div className="bell-days" role="group" aria-label="Today and the next 7 days">
          {slots.map((s, i) => (
            <button
              key={s.key} type="button" className={`bell-day${i === pick ? " on" : ""}${s.people.length ? "" : " none"}`}
              style={{ "--i": i } as React.CSSProperties} aria-pressed={i === pick}
              aria-label={`${s.label}: ${s.people.length ? s.people.map((p) => p.name).join(", ") + " off" : "everyone in"}`}
              onClick={() => setPick(i)}
            >
              <Plate count={s.people.length} red={i === 0} />
              <span className="bell-label">
                <b>{s.dow}{s.num && <i> {s.num}</i>}</b>
                <span>{offWords(s.people.length)}</span>
              </span>
            </button>
          ))}
        </div>
        <i className="bell-glint" aria-hidden />
      </div>
    </section>
  );
}
