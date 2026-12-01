import Link from "next/link";
import { notFound } from "next/navigation";
import { requireMenu } from "@/lib/access";
import { getSettings } from "@/lib/settings";
import { store } from "@/lib/store";
import { athleticsMember, memberVisits } from "@/lib/athletics";
import { daysAgo, fmtDay, fmtTime, initials, relDay, validMemberId } from "@/lib/athleticsFormat";
import { Bars } from "@/components/Charts";
import { DataError } from "@/components/Kpi";
import { addNote, deleteNote, updateNote } from "../actions";

export const metadata = { title: "Athletics member · Signature Fitness" };

const TABS = [
  { key: "notes", label: "Notes" },
  { key: "checkins", label: "Check-ins" },
] as const;

export default async function AthleticsMemberPage({
  params, searchParams,
}: { params: Promise<{ memberId: string }>; searchParams: Promise<{ tab?: string }> }) {
  const user = await requireMenu("athletics");
  const memberId = decodeURIComponent((await params).memberId);
  if (!validMemberId(memberId)) notFound();
  const wanted = (await searchParams).tab;
  const tab = TABS.find((t) => t.key === wanted)?.key ?? "notes";
  const { athletics: a } = await getSettings();

  let m, visits;
  try {
    [m, visits] = await Promise.all([athleticsMember(a, memberId), memberVisits(memberId)]);
  } catch (err) {
    console.error("[athletics] BigQuery error", err);
    return (<><BackLink /><DataError what="this member" /></>);
  }
  if (!m) notFound();
  const notes = (await (await store()).listMemberNotes(memberId)).sort((x, y) => y.createdAt.localeCompare(x.createdAt));
  const joinedAgo = daysAgo(m.signDate);

  return (
    <>
      <BackLink />
      <header className="mhead">
        <span className={`avatar xl${joinedAgo != null && joinedAgo <= 14 ? " new" : ""}`} aria-hidden>{initials(m.name)}</span>
        <div className="mhead-main">
          <div className="eyebrow">Athletics member</div>
          <h1>{m.name}</h1>
          <div className="row" style={{ gap: 8, flexWrap: "wrap" }}>
            <span className="pill">{m.type}</span>
            <span className={`pill ${m.active ? "approved" : "cancelled"}`}>{m.status || (m.active ? "Active" : "Inactive")}</span>
            {m.term && <span className="small muted">{m.term}</span>}
          </div>
        </div>
      </header>

      <div className="mfacts card">
        <Fact label="Joined" value={fmtDay(m.signDate, true) || "Not set"} note={joinedAgo != null ? (joinedAgo <= 0 ? "today" : joinedAgo === 1 ? "yesterday" : `${joinedAgo} days ago`) : undefined} />
        <Fact label="Last in" value={relDay(m.lastCheckin)} note={m.lastCheckin && (daysAgo(m.lastCheckin) ?? 0) >= 7 ? fmtDay(m.lastCheckin, true) : undefined} />
        <Fact label="Last 30 days" value={String(m.visits30)} note={m.visits30 === 1 ? "check-in" : "check-ins"} />
        <Fact label="All time" value={m.totalCheckins.toLocaleString("en-US")} note={m.firstCheckin ? `since ${fmtDay(m.firstCheckin, true)}` : "check-ins"} />
        {m.sinceDate && m.sinceDate !== m.signDate && <Fact label="Member since" value={fmtDay(m.sinceDate, true)} />}
        {m.expirationDate && <Fact label="Agreement ends" value={fmtDay(m.expirationDate, true)} />}
        {m.entrySource && <Fact label="Joined through" value={m.entrySource} />}
      </div>

      <nav className="tabs section">
        {TABS.map((t) => (
          <Link key={t.key} href={`?tab=${t.key}`} className={tab === t.key ? "active" : ""}>
            {t.label}{t.key === "notes" && notes.length > 0 && <span className="count">{notes.length}</span>}
          </Link>
        ))}
      </nav>

      {tab === "notes" && (
        <div className="notes-layout">
          <form action={addNote} className="card note-new">
            <input type="hidden" name="memberId" value={m.memberId} />
            <label htmlFor="note-text"><h3>Add a note</h3></label>
            <textarea id="note-text" name="text" required maxLength={4000}
              placeholder="Goals, injuries, schedule, how they found us, anything worth remembering about this person." />
            <div className="row" style={{ justifyContent: "space-between" }}>
              <span className="small muted">Only people with Athletics access can see notes.</span>
              <button className="btn primary" type="submit">Save note</button>
            </div>
          </form>

          {notes.length === 0 ? (
            <div className="empty">No notes yet.</div>
          ) : (
            <ol className="notes">
              {notes.map((note) => {
                const canEdit = note.authorEmail === user.email || user.role === "admin";
                return (
                  <li key={note.id} className="note">
                    <div className="note-meta">
                      <b>{note.author}</b>
                      <span className="muted">
                        {new Date(note.createdAt).toLocaleString("en-US", { month: "short", day: "numeric", year: "numeric", hour: "numeric", minute: "2-digit", timeZone: "America/New_York" })}
                        {note.updatedAt && " · edited"}
                      </span>
                    </div>
                    <div className="note-text">{note.text}</div>
                    {canEdit && (
                      <details className="note-edit">
                        <summary>Edit</summary>
                        <form action={updateNote}>
                          <input type="hidden" name="id" value={note.id} />
                          <textarea name="text" defaultValue={note.text} required maxLength={4000} aria-label="Edit note" />
                          <div className="row">
                            <button className="btn primary small" type="submit">Save</button>
                            <button className="btn small ghost danger" type="submit" formAction={deleteNote}>Delete note</button>
                          </div>
                        </form>
                      </details>
                    )}
                  </li>
                );
              })}
            </ol>
          )}
        </div>
      )}

      {tab === "checkins" && (
        <div className="grid grid-2">
          <div className="card">
            <h3>Check-ins per week</h3>
            <p className="small muted" style={{ marginTop: -4 }}>Last 26 weeks, weeks start Monday</p>
            <Bars rows={visits.weeks.map((w) => ({ week: fmtDay(w.week), visits: w.visits }))} x="week" y="visits" height={220} />
          </div>
          <div className="card">
            <h3>Recent check-ins</h3>
            {visits.recent.length === 0 ? (
              <div className="empty">No check-ins in the last 12 months.</div>
            ) : (
              <div className="feed tall">
                {visits.recent.map((v, i) => (
                  <div key={i} className="feed-row static">
                    <span className="d">{relDay(v.at)}</span>
                    <span className="t">{fmtTime(v.at)}</span>
                  </div>
                ))}
              </div>
            )}
          </div>
        </div>
      )}
    </>
  );
}

function BackLink() {
  return <Link href="/athletics" className="back small">← All Athletics members</Link>;
}

function Fact({ label, value, note }: { label: string; value: string; note?: string }) {
  return (
    <div className="fact">
      <div className="label">{label}</div>
      <div className="value">{value}</div>
      {note && <div className="small muted">{note}</div>}
    </div>
  );
}
