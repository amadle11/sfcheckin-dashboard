"use client";
import Link from "next/link";
import { useEffect, useState } from "react";

/**
 * A pair (or more) of linked views of the same thing, e.g. Week / Template. The view you press
 * lights up at once, while its page is still loading, so one press never looks like it did nothing.
 */
export default function ViewSwitch({ items }: { items: { href: string; label: string; active: boolean }[] }) {
  const current = items.find((i) => i.active)?.label;
  const [going, setGoing] = useState<string | null>(null);
  useEffect(() => { setGoing(null); }, [current]);
  const lit = going ?? current;
  return (
    <nav className="switch" aria-label="View" aria-busy={going !== null || undefined}>
      {items.map((i) => (
        <Link
          key={i.label} href={i.href} className={i.label === lit ? "on" : ""} aria-current={i.active ? "page" : undefined}
          onClick={(e) => { if (!i.active && !e.metaKey && !e.ctrlKey && !e.shiftKey) setGoing(i.label); }}
        >{i.label}</Link>
      ))}
    </nav>
  );
}
