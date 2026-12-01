import Link from "next/link";

/** A pair (or more) of linked views of the same thing, e.g. Time Off Internal / External. */
export default function ViewSwitch({ items }: { items: { href: string; label: string; active: boolean }[] }) {
  return (
    <nav className="switch" aria-label="View">
      {items.map((i) => (
        <Link key={i.href} href={i.href} className={i.active ? "on" : ""} aria-current={i.active ? "page" : undefined}>{i.label}</Link>
      ))}
    </nav>
  );
}
