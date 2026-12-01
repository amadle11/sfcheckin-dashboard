import { notFound } from "next/navigation";
import { requirePage } from "@/lib/access";
import { PAGES } from "@/lib/pages";

// Placeholder for the areas built in later phases.
export default async function AreaPage({ params }: { params: Promise<{ key: string }> }) {
  const { key } = await params;
  const menu = PAGES.find((m) => m.href === `/area/${key}`);
  if (!menu) notFound();
  await requirePage(menu.key);
  return (
    <>
      <h1>{menu.label}</h1>
      <div className="card section coming">
        <span className="pill phase">Not built yet</span>
        <p className="small muted">The existing sheets stay the source for now.</p>
      </div>
    </>
  );
}
