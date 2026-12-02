import { timingSafeEqual } from "crypto";
import { NextResponse } from "next/server";
import { getSettings } from "@/lib/settings";
import { runWeeklyReportIfDue } from "@/lib/timeOffReport";

export const dynamic = "force-dynamic";

// Called every hour by the scheduled import (GitHub Actions). Sends the weekly time-off
// report when it's due (day and hour set on Settings › Time off). Safe to call often.
export async function POST(req: Request) {
  const { jobKey } = await getSettings();
  const given = (req.headers.get("authorization") || "").replace(/^Bearer\s+/i, "");
  const ok = !!jobKey && given.length === jobKey.length && timingSafeEqual(Buffer.from(given), Buffer.from(jobKey));
  if (!ok) return NextResponse.json({ error: "Not allowed" }, { status: 401 });
  try {
    return NextResponse.json(await runWeeklyReportIfDue());
  } catch (err) {
    console.error("[time-off] weekly report failed", err);
    return NextResponse.json({ error: "Weekly report failed. See the app logs." }, { status: 500 });
  }
}
