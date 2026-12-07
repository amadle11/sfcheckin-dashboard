import { timingSafeEqual } from "crypto";
import { NextResponse } from "next/server";
import { getSettings } from "@/lib/settings";
import { isDev } from "@/lib/env";
import { importRecentCheckins } from "@/lib/checkinImport";

export const dynamic = "force-dynamic";

// Called every 15 minutes by Cloud Scheduler (set up by cloud-setup.sh) with the key from
// Settings › Scheduled jobs. Loads yesterday's and today's check-ins from ABC into BigQuery.
export async function POST(req: Request) {
  // The dev copy never runs scheduled jobs (no BigQuery writes, no emails on a timer).
  if (isDev()) return NextResponse.json({ error: "Scheduled jobs are off in the dev copy." }, { status: 403 });
  const { jobKey } = await getSettings();
  const given = (req.headers.get("authorization") || "").replace(/^Bearer\s+/i, "");
  const ok = !!jobKey && given.length === jobKey.length && timingSafeEqual(Buffer.from(given), Buffer.from(jobKey));
  if (!ok) return NextResponse.json({ error: "Not allowed" }, { status: 401 });
  try {
    return NextResponse.json(await importRecentCheckins());
  } catch (err) {
    console.error("[checkins] import failed", err);
    return NextResponse.json({ error: "Check-in import failed. See the app logs." }, { status: 500 });
  }
}
