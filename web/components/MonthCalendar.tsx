import Link from "next/link";

export type ChipKind = "out" | "mine" | "pending" | "holiday" | "vacation" | "pto";

export interface DayChip {
  label: string;
  kind: ChipKind;
  title?: string;
}

const WEEKDAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];

/** A Monday-first month grid, like the sheet. Chips are what's on each day. */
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
  return (
    <div className="cal">
      <div className="cal-head">
        <h2 className="cal-title">{label}</h2>
        <div className="row">
          <Link className="btn small" href={prevHref} aria-label="Previous month">‹</Link>
          <Link className="btn small" href={todayHref}>Today</Link>
          <Link className="btn small" href={nextHref} aria-label="Next month">›</Link>
        </div>
      </div>
      <div className="cal-grid" role="grid">
        {WEEKDAYS.map((d) => <div key={d} className="cal-dow" role="columnheader">{d}</div>)}
        {weeks.flat().map((day) => {
          const list = chips[day] ?? [];
          const shown = list.slice(0, maxChips);
          const extra = list.length - shown.length;
          const cls = ["cal-day", day.slice(0, 7) !== month && "other", day === today && "today", day < today && "past", list.some((c) => c.kind === "holiday") && "holiday"]
            .filter(Boolean).join(" ");
          return (
            <div key={day} className={cls} role="gridcell">
              <div className="cal-num">{Number(day.slice(8))}</div>
              {shown.map((c, i) => (
                <div key={i} className={`chip ${c.kind}`} title={c.title ?? c.label}>{c.label}</div>
              ))}
              {extra > 0 && <div className="chip more" title={list.slice(maxChips).map((c) => c.title ?? c.label).join("\n")}>+{extra} more</div>}
            </div>
          );
        })}
      </div>
    </div>
  );
}
