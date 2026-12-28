"use client";
import { useState } from "react";

/** A <details> that only builds its contents once it's opened, for pages with a hundred edit forms. */
export default function LazyDetails({ className, open = false, summary, children }: {
  className?: string; open?: boolean; summary: React.ReactNode; children: React.ReactNode;
}) {
  const [opened, setOpened] = useState(open);
  return (
    <details className={className} open={open} onToggle={(e) => { if (e.currentTarget.open) setOpened(true); }}>
      {summary}
      {(opened || open) && children}
    </details>
  );
}
