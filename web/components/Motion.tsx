"use client";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";

// The app's quiet motion. The entrance itself is CSS (globals.css), so pages never wait for a
// script. Numbers never count up: a number on screen is always the real one. This file adds two
// extras, each of which can fail without anyone noticing:
//
// - The edge of a panel near the pointer catches the light, on computers with a mouse.
// - Smooth scrolling (Lenis), also only with a mouse or trackpad.
//
// The one big moment is the barbell on Home; see HomeHero.tsx. Reduced motion turns all of it off.

const LIT = ".card, .hstats, .proj-card";

type LenisT = import("lenis").default;

/** React marks the DOM nodes it has hydrated; changing text before that makes hydration warnings. */
const hydrated = (el: Element) => Object.keys(el).some((k) => k.startsWith("__reactFiber$"));

export default function Motion() {
  const path = usePathname();
  const lenis = useRef<LenisT | null>(null);

  useEffect(() => {
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    let gone = false;
    const fine = window.matchMedia("(pointer: fine)").matches;
    const light = (e: PointerEvent) => {
      const el = (e.target as Element | null)?.closest?.(LIT) as HTMLElement | null;
      if (!el || !hydrated(el)) return;
      const r = el.getBoundingClientRect();
      el.style.setProperty("--mx", `${e.clientX - r.left}px`);
      el.style.setProperty("--my", `${e.clientY - r.top}px`);
    };
    // Sections that stream in make the page taller. Tell the scroller at once, so it never stops
    // short of the real bottom.
    let frame = 0;
    const observer = new ResizeObserver(() => {
      cancelAnimationFrame(frame);
      frame = requestAnimationFrame(() => lenis.current?.resize());
    });
    // Pressing the mouse ends the glide, so what you press is still under the pointer.
    const hold = () => lenis.current?.scrollTo(window.scrollY, { immediate: true, force: true });
    if (fine) {
      observer.observe(document.body);
      document.addEventListener("pointerdown", hold, { capture: true, passive: true });
      document.addEventListener("pointermove", light, { passive: true });
      import("lenis")
        .then(({ default: Lenis }) => {
          if (!gone) lenis.current = new Lenis({ autoRaf: true, lerp: 0.22, allowNestedScroll: true, anchors: true });
        })
        .catch(() => undefined);
    }

    return () => {
      gone = true;
      cancelAnimationFrame(frame);
      observer.disconnect();
      document.removeEventListener("pointerdown", hold, true);
      document.removeEventListener("pointermove", light);
      lenis.current?.destroy();
      lenis.current = null;
    };
  }, []);

  // New page: start at the top without a smooth glide.
  useEffect(() => {
    if (!window.location.hash) lenis.current?.scrollTo(0, { immediate: true, force: true });
  }, [path]);

  return null;
}
