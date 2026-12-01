import Link from "next/link";
import { requirePage } from "@/lib/access";
import { store } from "@/lib/store";
import { canView, fmtDate } from "@/lib/projects";

export const metadata = { title: "Completed · Signature Fitness" };

export default async function CompletedPage() {
  const user = await requirePage("projects");
  const done = (await (await store()).listItems())
    .filter((i) => canView(user, i) && i.type === "project" && i.status === "done")
    .sort((a, b) => (b.completedAt ?? "").localeCompare(a.completedAt ?? ""));
  return (
    <>
      <div className="page-head">
        <div>
          <h1>Completed</h1>
          <div className="muted">{done.length} finished projects</div>
        </div>
        <Link className="btn" href="/projects">Open projects</Link>
      </div>
      <div className="card table-wrap">
        {done.length === 0 ? (
          <div className="empty">Nothing completed yet.</div>
        ) : (
          <table>
            <thead><tr><th>Project</th><th>Owners</th><th>Finished</th><th>Final note</th></tr></thead>
            <tbody>
              {done.map((i) => {
                const note = [...i.updates].reverse().find((u) => u.text)?.text;
                return (
                  <tr key={i.id}>
                    <td><Link href={`/projects/${i.id}`}><b>{i.title}</b></Link></td>
                    <td>{i.owners.join(", ")}</td>
                    <td style={{ whiteSpace: "nowrap" }}>{fmtDate(i.completedAt)}</td>
                    <td className="muted">{note ?? ""}</td>
                  </tr>
                );
              })}
            </tbody>
          </table>
        )}
      </div>
    </>
  );
}
