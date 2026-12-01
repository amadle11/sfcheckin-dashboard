// Grey placeholders shown while a page's data loads, so a click answers right away.

export function SkeletonCards({ n = 4 }: { n?: number }) {
  return (
    <div className="skel-grid" aria-hidden>
      {Array.from({ length: n }, (_, i) => (
        <div key={i} className="card skel-card">
          <span className="skel skel-line short" />
          <span className="skel skel-line big" />
        </div>
      ))}
    </div>
  );
}

export function SkeletonBlock({ height = 240 }: { height?: number }) {
  return <div className="card skel" style={{ height }} aria-hidden />;
}

export function SkeletonRow({ title }: { title: string }) {
  return (
    <section className="ov-row" aria-busy>
      <div className="ov-head"><h2>{title}</h2></div>
      <SkeletonCards />
    </section>
  );
}

export default function PageSkeleton() {
  return (
    <div aria-busy aria-label="Loading">
      <div className="page-head">
        <div>
          <span className="skel skel-line title" />
          <span className="skel skel-line short" />
        </div>
      </div>
      <SkeletonCards />
      <div style={{ height: 16 }} />
      <SkeletonBlock />
    </div>
  );
}
