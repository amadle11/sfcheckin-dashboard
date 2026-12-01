import { timingSafeEqual } from "crypto";
import { NextResponse } from "next/server";
import { getSettings } from "@/lib/settings";
import { sendNewMemberAlerts } from "@/lib/athleticsAlerts";

export const dynamic = "force-dynamic";

// Called by the ABC import (GitHub Actions) right after it refreshes members each morning.
// It sends the job key from App Settings › Scheduled jobs as a bearer token.
export async function POST(req: Request) {
  const { jobKey } = await getSettings();
  const given = (req.headers.get("authorization") || "").replace(/^Bearer\s+/i, "");
  const ok = !!jobKey && given.length === jobKey.length && timingSafeEqual(Buffer.from(given), Buffer.from(jobKey));
  if (!ok) return NextResponse.json({ error: "Not allowed" }, { status: 401 });
  try {
    const run = await sendNewMemberAlerts(new URL(req.url).origin);
    // Names stay out of the response: it ends up in public GitHub Actions logs.
    return NextResponse.json({ sent: run.sent, skipped: run.skipped ?? null });
  } catch (err) {
    console.error("[athletics] alert run failed", err);
    return NextResponse.json({ error: "Alert run failed. See the app logs." }, { status: 500 });
  }
}
