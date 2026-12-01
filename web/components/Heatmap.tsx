const DAYS = ["Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun"];
const hourLabel = (h: number) => (h === 0 ? "12a" : h < 12 ? `${h}a` : h === 12 ? "12p" : `${h - 12}p`);

/** Weekday × hour grid shaded by average check-ins. Hours with no traffic on any day are dropped. */
export default function Heatmap({ cells }: { cells: { dow: number; hour: number; avg: number }[] }) {
  const hours = [...new Set(cells.filter((c) => c.avg >= 0.5).map((c) => c.hour))].sort((a, b) => a - b);
  if (!hours.length) return <div className="empty">No check-ins in this range.</div>;
  const from = hours[0], to = hours[hours.length - 1];
  const span = Array.from({ length: to - from + 1 }, (_, i) => from + i);
  const max = Math.max(...cells.map((c) => c.avg), 1);
  const at = (d: number, h: number) => cells.find((c) => c.dow === d && c.hour === h)?.avg ?? 0;
  return (
    <div className="heat" style={{ gridTemplateColumns: `40px repeat(${span.length}, minmax(22px, 1fr))` }}>
      <span />
      {span.map((h) => <span key={h} className="heat-h">{h % 2 === from % 2 ? hourLabel(h) : ""}</span>)}
      {DAYS.map((d, di) => (
        <div key={d} style={{ display: "contents" }}>
          <span className="heat-d">{d}</span>
          {span.map((h) => {
            const v = at(di, h);
            return <span key={h} className="heat-c" style={{ ["--a" as string]: (v / max).toFixed(3) }} title={`${d} ${hourLabel(h)}: ${v.toFixed(1)} avg`} />;
          })}
        </div>
      ))}
    </div>
  );
}
