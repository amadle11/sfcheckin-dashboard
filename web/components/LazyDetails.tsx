"use client";
import { useEffect, useRef, useState } from "react";

/** A <details> that only builds its contents once it's opened, for pages with a hundred edit forms. */
export default function LazyDetails({ className, open = false, summary, children }: {
  className?: string; open?: boolean; summary: React.ReactNode; children: React.ReactNode;
}) {
  const [opened, setOpened] = useState(open);
  const box = useRef<HTMLDetailsElement>(null);
  // Pressed before the page finished loading: the browser opened it already, so fill it in now.
  useEffect(() => { if (box.current?.open) setOpened(true); }, []);
  return (
    <details ref={box} className={className} open={open} onToggle={(e) => { if (e.currentTarget.open) setOpened(true); }}>
      {summary}
      {(opened || open) && children}
    </details>
  );
}
