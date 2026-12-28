"use client";
import { useEffect, useRef } from "react";

/** A row of links that scrolls sideways on a phone and starts with the chosen one in view. */
export default function Strip({ className, label, children }: { className: string; label: string; children: React.ReactNode }) {
  const ref = useRef<HTMLElement>(null);
  useEffect(() => {
    const el = ref.current;
    const on = el?.querySelector<HTMLElement>(".on, .active");
    if (el && on) el.scrollLeft += on.getBoundingClientRect().left - el.getBoundingClientRect().left - (el.clientWidth - on.offsetWidth) / 2;
  });
  return <nav ref={ref} className={className} aria-label={label}>{children}</nav>;
}
