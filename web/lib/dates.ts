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

/** Date choices on Check-ins. They count back from the newest day of data, not from today. */
export const CHECKIN_RANGES = {
  "7d": "7 days",
  "30d": "30 days",
  "90d": "90 days",
  "6m": "6 months",
  "12m": "12 months",
  ytd: "This year",
  "last-year": "Last year",
  all: "All",
  custom: "Custom",
} as const;
export type CheckinRangeKey = keyof typeof CHECKIN_RANGES;

const ISO_DAY = /^\d{4}-\d{2}-\d{2}$/;
/** A real calendar day as YYYY-MM-DD, or null (2026-02-31 is null). */
export function isoDay(v: string | undefined): string | null {
  if (!v || !ISO_DAY.test(v)) return null;
  const t = Date.parse(v + "T12:00:00Z");
  return Number.isNaN(t) || new Date(t).toISOString().slice(0, 10) !== v ? null : v;
}

/** The days a choice covers, kept inside the data's first and last day. */
export function checkinRange(
  key: CheckinRangeKey, min: string, max: string, custom?: { from?: string; to?: string },
): { start: string; end: string; error?: string } {
  const y = Number(max.slice(0, 4));
  const from = (start: string, end = max) => {
    const s = start < min ? min : start;
    const e = end > max ? max : end;
    return { start: s, end: e < s ? s : e };
  };
  switch (key) {
    case "7d": return from(shift(max, -6));
    case "30d": return from(shift(max, -29));
    case "90d": return from(shift(max, -89));
    case "6m": return from(shift(max, -182));
    case "12m": return from(shift(max, -364));
    case "ytd": return from(`${y}-01-01`);
    case "last-year": return from(`${y - 1}-01-01`, `${y - 1}-12-31`);
    case "all": return { start: min, end: max };
    case "custom": {
      const start = isoDay(custom?.from) ?? min;
      const end = isoDay(custom?.to) ?? max;
      if (start > end) return { start: min, end: max, error: "The start date is after the end date, so this shows all dates." };
      if (start > max || end < min) return { start: min, end: max, error: "There are no check-ins for those dates, so this shows all dates." };
      return from(start, end);
    }
  }
}

/** The period of the same length just before start–end, for "vs prior period". */
export function priorRange(start: string, end: string): { start: string; end: string } {
  const days = Math.round((Date.parse(end) - Date.parse(start)) / 86_400_000) + 1;
  return { start: shift(start, -days), end: shift(start, -1) };
}

/** "Nov 28, 2026" */
export function longDate(iso: string): string {
  return new Date(iso.slice(0, 10) + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", day: "numeric", year: "numeric", timeZone: "UTC" });
}

/** Club-time "2026-11-28T17:04:00" as "Nov 28, 2026, 5:04 PM". */
export function dateTime(at: string): string {
  return `${longDate(at)}, ${clock(at)}`;
}

/** Club-time "2026-11-28T17:04:00" as "5:04 PM". */
export function clock(at: string): string {
  const h = Number(at.slice(11, 13));
  return `${h % 12 || 12}:${at.slice(14, 16)} ${h < 12 ? "AM" : "PM"}`;
}

export const hourLabel = (h: number) => (h === 0 ? "12a" : h < 12 ? `${h}a` : h === 12 ? "12p" : `${h - 12}p`);

export function shortDate(iso: string): string {
  return new Date(iso + "T12:00:00Z").toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "UTC" });
}
