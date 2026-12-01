import { notFound, redirect } from "next/navigation";
import { getAccess, isEnabled } from "@/lib/access";
import { COMING_SOON, pageByKey } from "@/lib/pages";

export const metadata = { title: "Coming soon · Signature Fitness" };

export default async function ComingSoonPage() {
  const access = await getAccess();
  if (!access) redirect("/signin");
  if (!access.can("dashboard")) notFound();
  const list = COMING_SOON.filter((c) => { const p = pageByKey(c.key); return !p || !isEnabled(p, access.settings); });
  return (
    <>
      <div className="page-head">
        <div>
          <h1>Coming soon</h1>
          <div className="muted">Planned for the app</div>
        </div>
      </div>
      <div className="soon-grid">
        {list.map((c) => (
          <div key={c.key} className="card soon-card">
            <span className="soon-dot" aria-hidden />
            <b>{c.label}</b>
            <span className="muted small">{c.note}</span>
          </div>
        ))}
      </div>
    </>
  );
}
