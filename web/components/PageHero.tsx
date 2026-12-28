import Link from "next/link";

/** A page's header: title and one line about it, actions on the right, and its key numbers on one rail. */
export default function PageHero({ sub, title, actions, children }: {
  sub?: React.ReactNode;
  title: string;
  actions?: React.ReactNode;
  children?: React.ReactNode;
}) {
  return (
    <>
      <div className="page-head">
        <div>
          <h1>{title}</h1>
          {sub && <div className="muted">{sub}</div>}
        </div>
        {actions}
      </div>
      {children}
    </>
  );
}

/** One number on the rail. */
export function HeroStat({ label, value, foot, href, hot }: { label: string; value: React.ReactNode; foot?: React.ReactNode; href?: string; hot?: boolean }) {
  const body = (
    <>
      <span className="hs-label">{label}</span>
      <span className={`hs-num${typeof value === "number" ? "" : " txt"}`} {...(typeof value === "number" ? { "data-count": "" } : {})}>{value}</span>
      {foot && <span className="hs-foot">{foot}</span>}
    </>
  );
  const cls = `hstat${hot ? " hot" : ""}`;
  return href ? <Link className={cls} href={href}>{body}</Link> : <div className={cls}>{body}</div>;
}
