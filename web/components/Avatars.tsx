export interface Person { name: string; short: string }

const initials = (name: string) => name.split(/\s+/).map((w) => w[0]).slice(0, 2).join("").toUpperCase();

/** A small stack of initials, with "+3" when there are more people than fit. */
export default function Avatars({ people, max = 4, tone }: { people: Person[]; max?: number; tone?: "red" | "light" }) {
  const shown = people.slice(0, max);
  const extra = people.length - shown.length;
  return (
    <span className={`avs${tone ? ` ${tone}` : ""}`}>
      {shown.map((p) => <span key={p.name} className="av" title={p.name}>{initials(p.name)}</span>)}
      {extra > 0 && <span className="av more">+{extra}</span>}
    </span>
  );
}
