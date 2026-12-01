// Date labels for the Athletics pages. ABC dates are club-local (Eastern), so they're parsed
// as local noon / local time and never shifted through UTC.

export const todayKey = () => new Date().toLocaleDateString("en-CA", { timeZone: "America/New_York" });

export function daysAgo(d: string | null): number | null {
  if (!d) return null;
  const a = new Date(todayKey() + "T12:00:00").getTime();
  const b = new Date(d.slice(0, 10) + "T12:00:00").getTime();
  return Math.round((a - b) / 86_400_000);
}

export function fmtDay(d: string | null, withYear = false): string {
  if (!d) return "";
  return new Date(d.slice(0, 10) + "T12:00:00").toLocaleDateString("en-US", {
    month: "short", day: "numeric", ...(withYear ? { year: "numeric" } : {}),
  });
}

export function relDay(d: string | null): string {
  const n = daysAgo(d);
  if (n == null) return "Never";
  if (n <= 0) return "Today";
  if (n === 1) return "Yesterday";
  if (n < 7) return new Date(d!.slice(0, 10) + "T12:00:00").toLocaleDateString("en-US", { weekday: "long" });
  return fmtDay(d, n > 300);
}

/** "6:42 AM" from a club-local YYYY-MM-DDTHH:MM:SS. */
export function fmtTime(at: string): string {
  const [h, m] = at.slice(11, 16).split(":").map(Number);
  return `${((h + 11) % 12) + 1}:${String(m).padStart(2, "0")} ${h < 12 ? "AM" : "PM"}`;
}

export const initials = (name: string) =>
  name.split(/\s+/).filter(Boolean).slice(0, 2).map((w) => w[0]!.toUpperCase()).join("") || "?";

export const validMemberId = (id: string) => /^[A-Za-z0-9_-]{1,64}$/.test(id);
