import type { TimeOffRequest } from "@/lib/types";

const short = (iso?: string) =>
  iso ? new Date(iso).toLocaleDateString("en-US", { month: "short", day: "numeric", timeZone: "America/New_York" }) : "";

/**
 * Where a request stands, as three steps: Sent, then Waiting, then the decision. The current
 * step is named in words, so it never depends on color alone.
 */
export function StatusSteps({ req }: { req: TimeOffRequest }) {
  const who = req.decidedBy ? req.decidedBy.split(" ")[0] : "";
  const sent = req.source === "sheet" ? "From the sheet" : `Sent ${short(req.submittedAt)}`;
  const last =
    req.status === "approved" ? `Approved${who ? ` by ${who}` : ""} ${short(req.decidedAt)}`
    : req.status === "rejected" ? `Not approved${who ? ` by ${who}` : ""} ${short(req.decidedAt)}`
    : req.status === "cancelled" ? `Cancelled ${short(req.decidedAt)}`
    : "";
  return (
    <ol className={`steps ${req.status}`} aria-label="Request status">
      <li className="done">{sent}</li>
      {/* While it's waiting, the status pill beside it already says so. */}
      {req.status !== "pending" && <li className="done">{last}</li>}
    </ol>
  );
}

/** A calm, finished-looking empty state with a check mark. */
export function AllClear({ title, children }: { title: string; children?: React.ReactNode }) {
  return (
    <div className="all-clear">
      <span className="ac-mark" aria-hidden>
        <svg viewBox="0 0 24 24" width="20" height="20" fill="none" stroke="currentColor" strokeWidth="2.4" strokeLinecap="round" strokeLinejoin="round"><path d="m5 12.5 4.5 4.5L19 7.5" /></svg>
      </span>
      <div>
        <b>{title}</b>
        {children && <span>{children}</span>}
      </div>
    </div>
  );
}

/** A big number a manager can read across the front desk. */
export function BigStat({ label, value, note, href, hot }: { label: string; value: number; note?: React.ReactNode; href?: string; hot?: boolean }) {
  const body = (
    <>
      <span className="bs-label">{label}</span>
      <span className="bs-value">{value}</span>
      {note && <span className="bs-note">{note}</span>}
    </>
  );
  const cls = `big-stat${hot ? " hot" : ""}${href ? " link" : ""}`;
  return href ? <a className={cls} href={href}>{body}</a> : <div className={cls}>{body}</div>;
}
