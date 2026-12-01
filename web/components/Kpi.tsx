import Link from "next/link";

export function pct(now: number, before: number): number | null {
  if (!before) return null;
  return ((now - before) / before) * 100;
}

export const n = (v: number) => Math.round(v).toLocaleString("en-US");

export function Kpi({ label, value, change, note, href, accent }: {
  label: string; value: string; change?: number | null; note?: string; href?: string; accent?: boolean;
}) {
  const body = (
    <>
      <div className="label">{label}</div>
      <div className="value">{value}</div>
      <div className="delta">
        {change != null && <span className={change >= 0 ? "up" : "down"}>{change >= 0 ? "▲" : "▼"} {Math.abs(change).toFixed(1)}%</span>}
        {note && <span className="muted">{note}</span>}
      </div>
    </>
  );
  const cls = `card kpi${accent ? " accent" : ""}`;
  return href ? <Link href={href} className={`${cls} link`}>{body}</Link> : <div className={cls}>{body}</div>;
}

export function DataError({ what }: { what: string }) {
  return (
    <div className="card data-error">
      <b>Can&apos;t load {what}.</b> <span className="muted">BigQuery didn&apos;t answer. Try again in a minute.</span>
    </div>
  );
}
