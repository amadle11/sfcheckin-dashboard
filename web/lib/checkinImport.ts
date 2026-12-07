import "server-only";
import { mkdtemp, rm, writeFile } from "fs/promises";
import { tmpdir } from "os";
import { join } from "path";
import { abcConfigured, checkinsForDay } from "./abc";
import { bigQueryClient, clearQueryCache } from "./bigquery";
import { todayISO } from "./dates";
import { isDev } from "./env";

// Loads yesterday's and today's check-ins from ABC into BigQuery, the same way the Python
// import does (ingest/abc_to_bigquery.py): each day's partition is replaced whole, so
// running it often never makes duplicates. Cloud Scheduler calls it every 15 minutes,
// because GitHub's scheduled import can skip many hours. Never logs member data.

const CLUB = process.env.ABC_CLUB || "8027";
const SCHEMA = [
  ["checkin_id", "STRING"], ["checkin_date", "DATE"], ["checkin_datetime", "DATETIME"], ["member_id", "STRING"],
  ["first_name", "STRING"], ["last_name", "STRING"], ["barcode", "STRING"], ["checkin_status", "STRING"],
  ["station", "STRING"], ["checkin_club", "STRING"], ["home_club", "STRING"], ["raw_json", "STRING"],
  ["loaded_at", "TIMESTAMP"],
].map(([name, type]) => ({ name, type }));

function shift(day: string, days: number) {
  const d = new Date(day + "T12:00:00Z");
  d.setUTCDate(d.getUTCDate() + days);
  return d.toISOString().slice(0, 10);
}

async function loadDay(day: string): Promise<number> {
  const loadedAt = new Date().toISOString();
  const rows = (await checkinsForDay(day))
    .map((c) => ({ c, ts: String(c.checkInTimestamp ?? "").slice(0, 19) }))
    .filter(({ ts }) => ts.startsWith(day))
    .map(({ c, ts }) => ({
      checkin_id: c.checkInId ?? null,
      checkin_date: day,
      checkin_datetime: ts.replace("T", " "),
      member_id: c.member?.memberId ?? null,
      first_name: null,
      last_name: null,
      barcode: null,
      checkin_status: c.checkInStatus ?? null,
      station: c.stationName ?? null,
      checkin_club: CLUB,
      home_club: c.member?.homeClub ?? null,
      raw_json: JSON.stringify(c),
      loaded_at: loadedAt,
    }));
  // Same as the Python import: a day ABC returns nothing for is left alone, never wiped.
  if (!rows.length) return 0;
  const dir = await mkdtemp(join(tmpdir(), "checkins-"));
  const file = join(dir, `${day}.json`);
  try {
    await writeFile(file, rows.map((r) => JSON.stringify(r)).join("\n"));
    const bq = await bigQueryClient();
    await bq.dataset("checkInData").table(`checkins_raw$${day.replaceAll("-", "")}`).load(file, {
      sourceFormat: "NEWLINE_DELIMITED_JSON",
      writeDisposition: "WRITE_TRUNCATE", // replace just this day
      schema: { fields: SCHEMA },
      timePartitioning: { type: "DAY", field: "checkin_date" },
    });
  } finally {
    await rm(file, { force: true });
    await rm(dir, { recursive: true, force: true });
  }
  return rows.length;
}

/** Check-ins loaded per day (club time), e.g. { "2026-12-01": 612, "2026-12-02": 540 }. */
export async function importRecentCheckins(): Promise<{ skipped?: string; days: Record<string, number> }> {
  if (isDev()) return { skipped: "dev copy: never writes to BigQuery", days: {} };
  if (!abcConfigured()) return { skipped: "ABC keys aren't set on the app", days: {} };
  const today = todayISO();
  const days: Record<string, number> = {};
  for (const day of [shift(today, -1), today]) days[day] = await loadDay(day);
  clearQueryCache();
  console.log(`[checkins] loaded ${JSON.stringify(days)}`);
  return { days };
}
