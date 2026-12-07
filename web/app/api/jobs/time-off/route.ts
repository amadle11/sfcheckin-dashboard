import { timingSafeEqual } from "crypto";
import { NextResponse } from "next/server";
import { getSettings } from "@/lib/settings";
import { isDev } from "@/lib/env";
import { runWeeklyReportIfDue } from "@/lib/timeOffReport";
import { runSheetSyncIfOn } from "@/lib/timeOffSheetSync";

export const dynamic = "force-dynamic";

// Called every hour by the scheduled import (GitHub Actions). Copies the old time-off sheet
// while that's on, then sends the weekly report when it's due. Safe to call often.
export async function POST(req: Request) {
  // The dev copy never runs scheduled jobs (no BigQuery writes, no emails on a timer).
  if (isDev()) return NextResponse.json({ error: "Scheduled jobs are off in the dev copy." }, { status: 403 });
  const { jobKey } = await getSettings();
  const given = (req.headers.get("authorization") || "").replace(/^Bearer\s+/i, "");
  const ok = !!jobKey && given.length === jobKey.length && timingSafeEqual(Buffer.from(given), Buffer.from(jobKey));
  if (!ok) return NextResponse.json({ error: "Not allowed" }, { status: 401 });
  try {
    const sheet = await runSheetSyncIfOn();
    return NextResponse.json({ sheet, report: await runWeeklyReportIfDue() });
  } catch (err) {
    console.error("[time-off] weekly report failed", err);
    return NextResponse.json({ error: "Weekly report failed. See the app logs." }, { status: 500 });
  }
}
