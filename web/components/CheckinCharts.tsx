"use client";
import { useState } from "react";
import { Bars, Trend } from "./Charts";

type Rows = Record<string, string | number>[];

/** Check-ins over the range, by day or by month. Long ranges open on months. */
export default function CheckinTrend({ days, months, start }: { days: Rows; months: Rows; start: "day" | "month" }) {
  const [by, setBy] = useState(start);
  return (
    <div className="card section">
      <div className="card-head">
        <h3>{by === "day" ? "Daily check-ins" : "Monthly check-ins"}</h3>
        <div className="row">
          {by === "day" && days.length > 14 && <span className="legend-inline"><i className="sw red" />Check-ins <i className="sw ink" />7-day avg</span>}
          <div className="pills small" role="group" aria-label="Group by">
            <button type="button" className={by === "day" ? "on" : ""} aria-pressed={by === "day"} onClick={() => setBy("day")}>By day</button>
            <button type="button" className={by === "month" ? "on" : ""} aria-pressed={by === "month"} onClick={() => setBy("month")}>By month</button>
          </div>
        </div>
      </div>
      {by === "day"
        ? <Trend rows={days} x="day" y="checkins" avg={days.length > 14 ? "avg" : undefined} height={260} />
        : <Bars rows={months} x="month" y="checkins" highlight="max" height={260} />}
    </div>
  );
}
