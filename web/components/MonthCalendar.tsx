"use client";
import Link from "next/link";
import { useState } from "react";

export type ChipKind = "out" | "mine" | "pending" | "holiday" | "vacation" | "pto";

export interface DayChip {
  label: string;
  kind: ChipKind;
  title?: string;
}

const WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const KIND_WORD: Record<ChipKind, string> = {
  out: "Off", mine: "You", pending: "Waiting", holiday: "Holiday", vacation: "Approved", pto: "Approved",
};

const longDay = (ymd: string) =>
  new Date(`${ymd}T12:00:00Z`).toLocaleDateString("en-US", { weekday: "long", month: "long", day: "numeric", timeZone: "UTC" });

/**
 * A Monday-first month grid, like the sheet. Chips are what's on each day. Tapping a day lists
 * everything on it underneath, which is how phones (too narrow for names in the grid) see who's off.
 */
export default function MonthCalendar({
  month, label, weeks, today, chips, prevHref, nextHref, todayHref, maxChips = 4,
}: {
  month: string;
  label: string;
  weeks: string[][];
  today: string;
  chips: Record<string, DayChip[]>;
  prevHref: string;
  nextHref: string;
  todayHref: string;
  maxChips?: number;
}) {
  const inMonth = today.slice(0, 7) === month;
  const [picked, setPicked] = useState<string | null>(inMonth ? today : null);
  const list = picked ? chips[picked] ?? [] : [];

  return (
    <div className="cal">
      <div className="cal-head">
        <h2 className="cal-title">{label}</h2>
        <div className="row">
          <Link className="btn small icon" href={prevHref} aria-label="Previous month" scroll={false}>
            <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden><path d="m15 6-6 6 6 6" /></svg>
          </Link>
          {!inMonth && <Link className="btn small" href={todayHref} scroll={false}>Today</Link>}
          <Link className="btn small icon" href={nextHref} aria-label="Next month" scroll={false}>
            <svg viewBox="0 0 24 24" width="16" height="16" fill="none" stroke="currentColor" strokeWidth="2" aria-hidden><path d="m9 6 6 6-6 6" /></svg>
          </Link>
        </div>
      </div>
      <div className="cal-grid">
        {WEEKDAYS.map((d) => <div key={d} className="cal-dow" aria-hidden>{d}</div>)}
        {weeks.flat().map((day) => {
          const items = chips[day] ?? [];
          const people = items.filter((c) => c.kind !== "holiday");
          const shown = items.slice(0, maxChips);
          const extra = items.length - shown.length;
          const cls = ["cal-day", day.slice(0, 7) !== month && "other", day === today && "today", day < today && "past",
            items.some((c) => c.kind === "holiday") && "holiday", picked === day && "picked"].filter(Boolean).join(" ");
          return (
            <button
              key={day}
              type="button"
              className={cls}
              aria-pressed={picked === day}
              aria-label={`${longDay(day)}: ${people.length ? `${people.length} off` : "nobody off"}`}
              onClick={() => setPicked(day)}
            >
              <span className="cal-num">{Number(day.slice(8))}</span>
              {shown.map((c, i) => (
                <span key={i} className={`chip ${c.kind}`} title={c.title ?? c.label}>{c.label}</span>
              ))}
              {extra > 0 && <span className="chip more">+{extra} more</span>}
            </button>
          );
        })}
      </div>
      <div className="day-detail" aria-live="polite">
        {!picked ? (
          <p className="day-hint">Tap a day to see who&apos;s off.</p>
        ) : (
          <>
            <div className="day-detail-head">
              <b>{picked === today ? "Today" : longDay(picked)}</b>
              {picked === today && <span className="muted">{longDay(picked)}</span>}
            </div>
            {list.length === 0 ? (
              <p className="day-hint">Nobody is off.</p>
            ) : (
              <ul className="day-list">
                {list.map((c, i) => (
                  <li key={i}>
                    <i className={`chip ${c.kind}`} aria-hidden />
                    <span className="dl-name">{c.title ?? c.label}</span>
                    <span className={`dl-tag ${c.kind}`}>{KIND_WORD[c.kind]}</span>
                  </li>
                ))}
              </ul>
            )}
          </>
        )}
      </div>
    </div>
  );
}
