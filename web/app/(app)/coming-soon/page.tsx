import { notFound, redirect } from "next/navigation";
import { getAccess } from "@/lib/access";

// What's coming now lives on Home.
export default async function ComingSoonPage() {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can("dashboard")) notFound();
  redirect("/");
}
