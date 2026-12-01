// Date helpers in club time (America/New_York).

export const MONTHS = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"];

export function todayISO(): string {
  return new Date().toLocaleDateString("en-CA", { timeZone: "America/New_York" });
}

function shift(iso: string, days: number): string {
  const d = new Date(iso + "T12:00:00Z");
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

export const RANGES = {
  "7d": "7 days",
  "30d": "30 days",
  "90d": "90 days",
  ytd: "This year",
  "12m": "12 months",
  "last-year": "Last year",
} as const;
export type RangeKey = keyof typeof RANGES;

export function rangeDates(key: RangeKey): { start: string; end: string } {
  const today = todayISO();
  const y = Number(today.slice(0, 4));
  switch (key) {
    case "7d": return { start: shift(today, -6), end: today };
    case "30d": return { start: shift(today, -29), end: today };
    case "90d": return { start: shift(today, -89), end: today };
    case "ytd": return { start: `${y}-01-01`, end: today };
    case "last-year": return { start: `${y - 1}-01-01`, end: `${y - 1}-12-31` };
    case "12m": return { start: shift(today, -364), end: today };
  }
}

/** The period of the same length just before start–end, for "vs prior period". */
export function priorRange(start: string, end: string): { start: string; end: string } {
  const days = Math.round((Date.parse(end) - Date.parse(start)) / 86_400_000) + 1;
  return { start: shift(start, -days), end: shift(start, -1) };
}

export function shortDate(iso: string): string {
  return new Date(iso + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
}
