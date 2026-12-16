import { DotField } from "./HomeHero";

/** The dark header band used across the app: title, actions on the right, big numbers below. */
export default function PageHero({ eyebrow, title, actions, children }: {
  eyebrow?: React.ReactNode;
  title: string;
  actions?: React.ReactNode;
  children?: React.ReactNode;
}) {
  return (
    <section className="hero hero-compact" aria-label={title}>
      <DotField />
      <div className="hero-glow" aria-hidden />
      <div className="hero-beam" aria-hidden />
      <div className="hero-inner">
        <div className="ph-top">
          <div>
            {eyebrow && <div className="hero-eyebrow">{eyebrow}</div>}
            <h1 className="hero-title sm">{title}</h1>
          </div>
          {actions && <div className="ph-actions">{actions}</div>}
        </div>
        {children}
      </div>
    </section>
  );
}

/** One big number on a dark hero. */
export function HeroStat({ label, value, foot, href, hot }: { label: string; value: React.ReactNode; foot?: React.ReactNode; href?: string; hot?: boolean }) {
  const body = (
    <>
      <span className="hs-top"><span className="hs-label">{label}</span>{href && <span className="hs-go" aria-hidden>→</span>}</span>
      <span className={`hs-num${typeof value === "number" ? "" : " txt"}`} {...(typeof value === "number" ? { "data-count": "" } : {})}>{value}</span>
      {foot && <span className="hs-foot">{foot}</span>}
    </>
  );
  const cls = `hstat${hot ? " hot" : ""}`;
  return href ? <a className={cls} href={href}>{body}</a> : <div className={cls}>{body}</div>;
}
