"use server";

import { revalidatePath } from "next/cache";
import { requirePage } from "@/lib/access";
import { clearQueryCache } from "@/lib/bigquery";

/** Forgets remembered results, so the page reads BigQuery again right now. */
export async function refreshCheckins() {
  await requirePage("checkin");
  clearQueryCache();
  revalidatePath("/checkin");
}
