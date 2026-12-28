"use client";
import { Area, Bar, Cell, ComposedChart, BarChart, CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

// Steel and red on black: older years fade back into the dark, the current year is brand red.
const YEAR_COLORS = ["#4d535d", "#7b8492", "#d5d8dd", "#f02d42"];
const STEEL = "#d5d8dd";
const RED = "#f02d42";
const TICK = { fill: "#8d929b" };
const GRID = "rgba(255,255,255,.06)";
const TIP = {
  contentStyle: { borderRadius: 10, border: "1px solid rgba(255,255,255,.12)", background: "#1c1e23", color: "#f1f2f4", fontSize: 12, padding: "8px 12px", boxShadow: "0 16px 40px -8px rgba(0,0,0,.8)" },
  itemStyle: { color: "#f1f2f4" },
  labelStyle: { fontWeight: 600, marginBottom: 2 },
  animationDuration: 250,
};
// Charts draw in over ~0.9s, or not at all when the person asks for reduced motion.
const motion = () => typeof window === "undefined" || !window.matchMedia("(prefers-reduced-motion: reduce)").matches;
type Height = number | `${number}%`;
const fmt = (v: number) => v.toLocaleString("en-US");

/** rows: [{ month: "Jan", "2025": 410, "2026": 455 }, ...] */
export function YearLines({ rows, years }: { rows: Record<string, string | number>[]; years: string[] }) {
  const colors = YEAR_COLORS.slice(-years.length);
  return (
    <ResponsiveContainer width="100%" height={300}>
      <LineChart data={rows} margin={{ top: 8, right: 16, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis interval="equidistantPreserveStart" dataKey="month" tickLine={false} axisLine={false} fontSize={12} tick={TICK} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={TICK} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} {...TIP} />
        <Legend iconType="plainline" wrapperStyle={{ fontSize: 12 }} />
        {years.map((y, i) => (
          <Line key={y} dataKey={y} stroke={colors[i]} strokeWidth={i === years.length - 1 ? 3 : 2} dot={{ r: 3, strokeWidth: 0, fill: colors[i] }} activeDot={{ r: 5 }} isAnimationActive={motion()} animationDuration={300} connectNulls={false} />
        ))}
      </LineChart>
    </ResponsiveContainer>
  );
}

export function Bars({ rows, x, y, height = 240, highlight }: { rows: Record<string, string | number>[]; x: string; y: string; height?: number; highlight?: "max" }) {
  const max = Math.max(...rows.map((r) => Number(r[y]) || 0));
  return (
    <ResponsiveContainer width="100%" height={height}>
      <BarChart data={rows} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
        <defs>
          <linearGradient id="sfSteel" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#8b929d" /><stop offset="100%" stopColor="#3a3f48" /></linearGradient>
          <linearGradient id="sfRed" x1="0" y1="0" x2="0" y2="1"><stop offset="0%" stopColor="#ff4256" /><stop offset="100%" stopColor="#a90f20" /></linearGradient>
        </defs>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis interval="equidistantPreserveStart" dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={TICK} />
        <YAxis allowDecimals={false} tickLine={false} axisLine={false} fontSize={12} tick={TICK} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} cursor={{ fill: "rgba(255,255,255,.05)" }} {...TIP} />
        <Bar dataKey={y} fill="url(#sfSteel)" maxBarSize={36} radius={[5, 5, 1, 1]} isAnimationActive={motion()} animationDuration={300}>
          {rows.map((r, i) => <Cell key={i} fill={highlight === "max" && Number(r[y]) === max ? "url(#sfRed)" : "url(#sfSteel)"} />)}
        </Bar>
      </BarChart>
    </ResponsiveContainer>
  );
}

/** Several series side by side per x value, e.g. joins vs ended per month. */
export function GroupedBars({ rows, x, series, height = 280 }: {
  rows: Record<string, string | number>[]; x: string; series: { key: string; label: string; color: string }[]; height?: number;
}) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <BarChart data={rows} margin={{ top: 8, right: 8, left: 0, bottom: 0 }} barGap={3}>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={TICK} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={TICK} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} cursor={{ fill: "rgba(255,255,255,.05)" }} {...TIP} />
        <Legend iconType="plainline" wrapperStyle={{ fontSize: 12 }} />
        {series.map((s) => <Bar key={s.key} maxBarSize={16} dataKey={s.key} name={s.label} fill={s.color} radius={[4, 4, 1, 1]} isAnimationActive={motion()} animationDuration={300} />)}
      </BarChart>
    </ResponsiveContainer>
  );
}

export function TrendLine({ rows, x, y, label, height = 220 }: { rows: Record<string, string | number>[]; x: string; y: string; label: string; height?: number }) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <LineChart data={rows} margin={{ top: 8, right: 16, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={TICK} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={TICK} tickFormatter={fmt} width={56} domain={["auto", "auto"]} />
        <Tooltip formatter={(v) => fmt(Number(v))} {...TIP} />
        <Line dataKey={y} name={label} stroke={STEEL} strokeWidth={2.5} dot={false} />
      </LineChart>
    </ResponsiveContainer>
  );
}

/** A filled trend line, e.g. check-ins per day. `avg` draws a second, smoothed line (7-day average). */
export function Trend({ rows, x, y, avg, height = 240, label = "Check-ins" }: {
  rows: Record<string, string | number>[]; x: string; y: string; avg?: string; height?: Height; label?: string;
}) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <ComposedChart data={rows} margin={{ top: 8, right: 8, left: 0, bottom: 0 }}>
        <defs>
          <linearGradient id="sfFill" x1="0" y1="0" x2="0" y2="1">
            <stop offset="0%" stopColor={RED} stopOpacity={0.22} />
            <stop offset="100%" stopColor={RED} stopOpacity={0} />
          </linearGradient>
        </defs>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={11} tick={TICK} minTickGap={24} />
        <YAxis tickLine={false} axisLine={false} fontSize={11} tick={TICK} tickFormatter={fmt} width={44} />
        <Tooltip formatter={(v) => fmt(Math.round(Number(v)))} cursor={{ stroke: "rgba(255,255,255,.3)", strokeDasharray: "3 3" }} {...TIP} />
        <Area dataKey={y} name={label} stroke={RED} strokeWidth={2} fill="url(#sfFill)" dot={false} activeDot={{ r: 4, strokeWidth: 2, stroke: "#fff" }} isAnimationActive={motion()} animationDuration={300} animationEasing="ease-out" />
        {avg && <Line dataKey={avg} name="7-day avg" stroke={STEEL} strokeWidth={2} dot={false} isAnimationActive={motion()} animationDuration={300} />}
      </ComposedChart>
    </ResponsiveContainer>
  );
}
