"use client";
import { Area, Bar, Cell, ComposedChart, BarChart, CartesianGrid, Legend, Line, LineChart, ResponsiveContainer, Tooltip, XAxis, YAxis } from "recharts";

// Signature Fitness palette: older years fade to silver, the current year is brand red.
const YEAR_COLORS = ["#c9c9c9", "#8e8f90", "#141414", "#ed1b2f"];
const INK = "#141416";
const RED = "#ed1b2f";
const GRID = "#efeff1";
const TIP = {
  contentStyle: { borderRadius: 12, border: "1px solid #e6e6e9", fontSize: 12, padding: "8px 12px", boxShadow: "0 12px 32px -8px rgba(16,16,20,.22)" },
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
        <XAxis dataKey="month" tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} {...TIP} />
        <Legend iconType="plainline" wrapperStyle={{ fontSize: 12 }} />
        {years.map((y, i) => (
          <Line key={y} dataKey={y} stroke={colors[i]} strokeWidth={i === years.length - 1 ? 3 : 2} dot={false} activeDot={{ r: 4 }} connectNulls={false} />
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
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} cursor={{ fill: "#f4f4f5" }} {...TIP} />
        <Bar dataKey={y} fill={INK} maxBarSize={36} radius={[5, 5, 1, 1]} isAnimationActive={motion()} animationDuration={800}>
          {rows.map((r, i) => <Cell key={i} fill={highlight === "max" && Number(r[y]) === max ? RED : INK} />)}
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
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} tickFormatter={fmt} width={48} />
        <Tooltip formatter={(v) => fmt(Number(v))} cursor={{ fill: "#f4f4f5" }} {...TIP} />
        <Legend iconType="plainline" wrapperStyle={{ fontSize: 12 }} />
        {series.map((s) => <Bar key={s.key} maxBarSize={16} dataKey={s.key} name={s.label} fill={s.color} radius={[4, 4, 1, 1]} isAnimationActive={motion()} animationDuration={800} />)}
      </BarChart>
    </ResponsiveContainer>
  );
}

export function TrendLine({ rows, x, y, label, height = 220 }: { rows: Record<string, string | number>[]; x: string; y: string; label: string; height?: number }) {
  return (
    <ResponsiveContainer width="100%" height={height}>
      <LineChart data={rows} margin={{ top: 8, right: 16, left: 0, bottom: 0 }}>
        <CartesianGrid stroke={GRID} vertical={false} />
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} />
        <YAxis tickLine={false} axisLine={false} fontSize={12} tick={{ fill: "#6b6b74" }} tickFormatter={fmt} width={56} domain={["auto", "auto"]} />
        <Tooltip formatter={(v) => fmt(Number(v))} {...TIP} />
        <Line dataKey={y} name={label} stroke={INK} strokeWidth={2.5} dot={false} />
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
        <XAxis dataKey={x} tickLine={false} axisLine={false} fontSize={11} tick={{ fill: "#6b6b74" }} minTickGap={24} />
        <YAxis tickLine={false} axisLine={false} fontSize={11} tick={{ fill: "#6b6b74" }} tickFormatter={fmt} width={44} />
        <Tooltip formatter={(v) => fmt(Math.round(Number(v)))} cursor={{ stroke: "#d4d4d8", strokeDasharray: "3 3" }} {...TIP} />
        <Area dataKey={y} name={label} stroke={RED} strokeWidth={2} fill="url(#sfFill)" dot={false} activeDot={{ r: 4, strokeWidth: 2, stroke: "#fff" }} isAnimationActive={motion()} animationDuration={900} animationEasing="ease-out" />
        {avg && <Line dataKey={avg} name="7-day avg" stroke={INK} strokeWidth={2} dot={false} isAnimationActive={motion()} animationDuration={900} />}
      </ComposedChart>
    </ResponsiveContainer>
  );
}
