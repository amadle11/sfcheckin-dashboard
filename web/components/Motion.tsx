"use client";
import { useEffect } from "react";

// The edge of a panel near the pointer catches the light, on computers with a mouse. That is the
// only motion that needs a script; the rest is CSS (globals.css). Numbers never count up and
// scrolling is the browser's own: this is a working tool, so nothing makes people wait.

const LIT = ".card, .hstats, .proj-card";

/** React marks the DOM nodes it has hydrated; touching them before that makes hydration warnings. */
const hydrated = (el: Element) => Object.keys(el).some((k) => k.startsWith("__reactFiber$"));

export default function Motion() {
  useEffect(() => {
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches || !window.matchMedia("(pointer: fine)").matches) return;
    const light = (e: PointerEvent) => {
      const el = (e.target as Element | null)?.closest?.(LIT) as HTMLElement | null;
      if (!el || !hydrated(el)) return;
      const r = el.getBoundingClientRect();
      el.style.setProperty("--mx", `${e.clientX - r.left}px`);
      el.style.setProperty("--my", `${e.clientY - r.top}px`);
    };
    document.addEventListener("pointermove", light, { passive: true });
    return () => document.removeEventListener("pointermove", light);
  }, []);
  return null;
}
