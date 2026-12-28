"use client";
import { useState } from "react";
import { hourLabel } from "@/lib/dates";

const DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const LONG = ["Monday", "Tuesday", "Wednesday", "Thursday", "Friday", "Saturday", "Sunday"];
type HeatCell = { dow: number; hour: number; avg: number; total: number };

/**
 * Weekday × hour grid, shaded by check-ins: the average per such day, or the total in the range.
 * Pointing at or tapping a square reads it out; until then the busiest one is shown.
 */
export default function Heatmap({ cells }: { cells: HeatCell[] }) {
  const [by, setBy] = useState<"avg" | "total">("avg");
  const [pick, setPick] = useState<{ dow: number; hour: number } | null>(null);
  const hours = cells.map((c) => c.hour);
  const from = Math.min(...hours), to = Math.max(...hours);
  const span = cells.length ? Array.from({ length: to - from + 1 }, (_, i) => from + i) : [];
  const max = Math.max(...cells.map((c) => c[by]), 1);
  const at = (d: number, h: number) => cells.find((c) => c.dow === d && c.hour === h) ?? { dow: d, hour: h, avg: 0, total: 0 };
  const peak = cells.reduce<HeatCell | null>((a, b) => (!a || b[by] > a[by] ? b : a), null);
  const read = pick ? at(pick.dow, pick.hour) : peak;

  return (
    <div className="card section">
      <div className="card-head">
        <div>
          <h3>Busiest times</h3>
          {read && (
            <div className="small muted heat-read" aria-live="polite">
              {!pick && "Peak: "}<b>{LONG[read.dow]} {hourLabel(read.hour)}–{hourLabel((read.hour + 1) % 24)}</b> {read.avg.toFixed(1)} avg, {read.total.toLocaleString("en-US")} total
            </div>
          )}
        </div>
        <div className="pills small" role="group" aria-label="Show">
          <button type="button" className={by === "avg" ? "on" : ""} aria-pressed={by === "avg"} onClick={() => setBy("avg")}>Average</button>
          <button type="button" className={by === "total" ? "on" : ""} aria-pressed={by === "total"} onClick={() => setBy("total")}>Total</button>
        </div>
      </div>
      {!span.length ? <div className="empty">No check-ins in this range.</div> : (
        <div className="heat" style={{ ["--cols" as string]: span.length }} onPointerLeave={() => setPick(null)}>
          <span className="heat-d" />
          {span.map((h) => <span key={h} className="heat-h">{h % 2 === from % 2 ? hourLabel(h) : ""}</span>)}
          {DAYS.map((d, di) => (
            <div key={d} style={{ display: "contents" }}>
              <span className="heat-d">{d}</span>
              {span.map((h) => {
                const c = at(di, h);
                const here = read?.dow === di && read.hour === h;
                return (
                  <span key={h} className={`heat-c${here ? " on" : ""}`} style={{ ["--a" as string]: (c[by] / max).toFixed(3) }}
                    onPointerEnter={() => setPick({ dow: di, hour: h })} onClick={() => setPick({ dow: di, hour: h })} />
                );
              })}
            </div>
          ))}
        </div>
      )}
    </div>
  );
}
