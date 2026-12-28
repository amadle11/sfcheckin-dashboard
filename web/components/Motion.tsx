"use client";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";

// The app's quiet motion. The entrance itself is CSS (globals.css), so pages never wait for a
// script. This file adds three extras, each of which can fail without anyone noticing:
//
// - Key numbers settle into place, counting up from about 70% (a scale coming to rest).
// - The edge of a panel near the pointer catches the light, on computers with a mouse.
// - Smooth scrolling (Lenis), also only with a mouse or trackpad.
//
// The one big moment is the barbell on Home; see HomeHero.tsx. Reduced motion turns all of it off.

const COUNTS = ".kpi .value, .stat .value, [data-count]";
const LIT = ".card, .hstats, .proj-card";
/** Past this, the page has been readable for a while and a moving number would only distract. */
const LATE = 2500;

type LenisT = import("lenis").default;

/** React marks the DOM nodes it has hydrated; changing text before that makes hydration warnings. */
const hydrated = (el: Element) => Object.keys(el).some((k) => k.startsWith("__reactFiber$"));

/** Number text like "3,874", "6.0", "12.5%" or "$1,200" split so the number part can count. */
function parseCount(text: string) {
  const m = /^(\D*?)(-?\d[\d,]*(?:\.\d+)?)(\D*)$/.exec(text.trim());
  if (!m) return null;
  const value = Number(m[2].replace(/,/g, ""));
  if (!Number.isFinite(value)) return null;
  return { before: m[1], value, decimals: (m[2].split(".")[1] ?? "").length, commas: m[2].includes(","), after: m[3] };
}

function settle(el: Element) {
  if (el.childNodes.length !== 1 || el.firstChild?.nodeType !== Node.TEXT_NODE) return;
  const node = el.firstChild as Text;
  const final = node.nodeValue ?? "";
  const p = parseCount(final);
  if (!p || Math.abs(p.value) < 10) return;
  const fmt = (v: number) =>
    p.before + v.toLocaleString("en-US", { useGrouping: p.commas, minimumFractionDigits: p.decimals, maximumFractionDigits: p.decimals }) + p.after;
  const from = p.value * 0.7;
  const t0 = performance.now();
  let written = final;
  const step = (now: number) => {
    // React changed the number while we were counting: stop and leave React's value.
    if (node.nodeValue !== written) return;
    const t = Math.min(1, Math.max(0, (now - t0) / 700));
    written = t < 1 ? fmt(from + (p.value - from) * (1 - (1 - t) ** 4)) : final;
    node.nodeValue = written;
    if (t < 1) requestAnimationFrame(step);
  };
  requestAnimationFrame(step);
}

export default function Motion() {
  const path = usePathname();
  const lenis = useRef<LenisT | null>(null);

  useEffect(() => {
    if (window.matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    let gone = false;
    const seen = new WeakSet<Element>();
    const count = (root: Element, tries = 0) => {
      let waiting = false;
      for (const el of [...(root.matches(COUNTS) ? [root] : []), ...root.querySelectorAll(COUNTS)]) {
        if (seen.has(el)) continue;
        if (!hydrated(el)) { waiting = true; continue; }
        seen.add(el);
        settle(el);
      }
      if (waiting && tries < 10) setTimeout(() => !gone && count(root, tries + 1), 50);
    };
    if (performance.now() < LATE) count(document.body);
    // New pages, and data that streams in after its placeholder.
    const observer = new MutationObserver((records) => {
      for (const r of records) r.addedNodes.forEach((n) => { if (n.nodeType === 1) count(n as Element); });
    });
    observer.observe(document.body, { childList: true, subtree: true });

    const fine = window.matchMedia("(pointer: fine)").matches;
    const light = (e: PointerEvent) => {
      const el = (e.target as Element | null)?.closest?.(LIT) as HTMLElement | null;
      if (!el || !hydrated(el)) return;
      const r = el.getBoundingClientRect();
      el.style.setProperty("--mx", `${e.clientX - r.left}px`);
      el.style.setProperty("--my", `${e.clientY - r.top}px`);
    };
    if (fine) {
      document.addEventListener("pointermove", light, { passive: true });
      import("lenis")
        .then(({ default: Lenis }) => {
          if (!gone) lenis.current = new Lenis({ autoRaf: true, lerp: 0.14, allowNestedScroll: true, anchors: true });
        })
        .catch(() => undefined);
    }

    return () => {
      gone = true;
      observer.disconnect();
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
