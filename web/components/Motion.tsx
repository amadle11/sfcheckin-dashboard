"use client";
import { usePathname } from "next/navigation";
import { useEffect, useRef } from "react";

// The app's motion layer. Everything here is an extra: pages render and work the same if GSAP
// or Lenis fail to load, if JavaScript is slow, or if the person asks for reduced motion.
//
// - Entrance: blocks in <main> rise in with a short stagger when they first appear (first load,
//   route changes, and data that streams in after a skeleton).
// - Count-up: KPI numbers count from zero the first time they show (React Bits "CountUp").
// - Spotlight: cards follow the pointer with a soft brand glow (React Bits "SpotlightCard").
// - Smooth scroll: Lenis on computers with a mouse or trackpad, never on touch screens.

const BLOCKS = [
  ".page-head", ".hero-compact", ".tabs", ".range-note", ".ov-head", ".notice", ".card", ".proj-card", ".soon-card", ".mline", ".back", ".mhead",
].join(",");
const COUNTS = ".kpi .value, .stat .value, [data-count]";
const SPOT = ".kpi, .stat, .proj-card, .soon-card, .spot";

type Gsap = typeof import("gsap").gsap;
type LenisT = import("lenis").default;

/** React marks the DOM nodes it has hydrated; animating before that makes hydration warnings. */
function hydrated(el: Element) {
  return Object.keys(el).some((k) => k.startsWith("__reactFiber$"));
}

function reveal() {
  document.documentElement.classList.remove("pre");
}

/** Number text like "3,874", "6.0", "12.5%" or "$1,200" split so the number part can count. */
function parseCount(text: string) {
  const m = /^(\D*?)(-?\d[\d,]*(?:\.\d+)?)(\D*)$/.exec(text.trim());
  if (!m) return null;
  const value = Number(m[2].replace(/,/g, ""));
  if (!Number.isFinite(value)) return null;
  const decimals = (m[2].split(".")[1] ?? "").length;
  return { before: m[1], value, decimals, commas: m[2].includes(","), after: m[3] };
}

function countUp(gsap: Gsap, el: Element, delay: number) {
  if (el.childNodes.length !== 1 || el.firstChild?.nodeType !== Node.TEXT_NODE) return;
  const node = el.firstChild as Text;
  const final = node.nodeValue ?? "";
  const p = parseCount(final);
  if (!p || p.value === 0) return;
  const fmt = (v: number) =>
    p.before +
    (p.commas
      ? v.toLocaleString("en-US", { minimumFractionDigits: p.decimals, maximumFractionDigits: p.decimals })
      : v.toFixed(p.decimals)) +
    p.after;
  const state = { v: 0 };
  let written = fmt(0);
  node.nodeValue = written;
  const tween = gsap.to(state, {
    v: p.value,
    duration: Math.min(1.4, 0.7 + Math.log10(Math.abs(p.value) + 1) * 0.15),
    delay,
    ease: "power3.out",
    onUpdate() {
      // React changed the number while we were counting: stop and leave React's value.
      if (node.nodeValue !== written) return void tween.kill();
      written = fmt(state.v);
      node.nodeValue = written;
    },
    onComplete() {
      if (node.nodeValue === written) node.nodeValue = final;
    },
  });
}

export default function Motion() {
  const path = usePathname();
  const lenis = useRef<LenisT | null>(null);

  useEffect(() => {
    const reduce = window.matchMedia("(prefers-reduced-motion: reduce)").matches;
    if (reduce) return reveal();

    let gone = false;
    let observer: MutationObserver | null = null;
    const seen = new WeakSet<Element>();

    // Spotlight works without GSAP: it only sets two CSS variables.
    const onMove = (e: PointerEvent) => {
      if (e.pointerType !== "mouse") return;
      const el = (e.target as Element | null)?.closest?.(SPOT) as HTMLElement | null;
      if (!el) return;
      const r = el.getBoundingClientRect();
      el.style.setProperty("--mx", `${e.clientX - r.left}px`);
      el.style.setProperty("--my", `${e.clientY - r.top}px`);
    };
    document.addEventListener("pointermove", onMove, { passive: true });

    const smooth = window.matchMedia("(pointer: fine) and (min-width: 901px)").matches;

    Promise.all([import("gsap"), smooth ? import("lenis").catch(() => null) : Promise.resolve(null)])
      .then(([{ gsap }, lenisMod]) => {
        if (gone) return;
        const main = document.querySelector("main.main");

        const animate = (roots: Element[], first: boolean, tries = 0) => {
          const blocks: Element[] = [];
          const waiting: Element[] = [];
          for (const root of roots) {
            const found = [...(root.matches(BLOCKS) ? [root] : []), ...root.querySelectorAll(BLOCKS)];
            for (const el of found) {
              if (seen.has(el) || el.closest(".pop, details:not([open]), .user-menu")) continue;
              // Never touch markup React hasn't hydrated yet; try again in a moment.
              if (!hydrated(el)) { if (!waiting.includes(root)) waiting.push(root); continue; }
              // Animate the outer block only, so a card inside a card doesn't move twice.
              const outer = el.parentElement?.closest(BLOCKS);
              if (outer && blocks.includes(outer)) { seen.add(el); continue; }
              seen.add(el);
              blocks.push(el);
            }
          }
          if (waiting.length && tries < 40) setTimeout(() => !gone && animate(waiting, first, tries + 1), 50);
          if (!blocks.length) return;
          // Rows of a long list come in as one block after the first eighteen.
          const lead = blocks.slice(0, 18);
          const rest = blocks.slice(18);
          const clear = "transform,opacity,translate,rotate,scale";
          gsap.fromTo(lead, { opacity: 0, y: 14 }, {
            opacity: 1, y: 0, duration: 0.55, ease: "power3.out", stagger: first ? 0.045 : 0.03, clearProps: clear,
          });
          if (rest.length) gsap.fromTo(rest, { opacity: 0 }, { opacity: 1, duration: 0.4, delay: 0.3, clearProps: clear });
          lead.forEach((b, i) => b.querySelectorAll(COUNTS).forEach((c) => countUp(gsap, c, 0.08 + i * 0.045)));
        };

        if (main) {
          observer = new MutationObserver((records) => {
            const added: Element[] = [];
            for (const r of records) r.addedNodes.forEach((n) => { if (n.nodeType === 1) added.push(n as Element); });
            if (added.length) animate(added, false);
          });
          observer.observe(main, { childList: true, subtree: true });
          // First paint: wait (briefly) for React to hydrate the page, then bring it in.
          let waited = 0;
          const start = () => {
            if (gone) return;
            const first = main.querySelector(BLOCKS);
            if (first && !hydrated(first) && waited < 900) { waited += 30; return void setTimeout(start, 30); }
            animate([...main.children], true);
            reveal();
          };
          start();
        } else {
          reveal();
        }

        if (lenisMod && !lenis.current) {
          const Lenis = lenisMod.default;
          lenis.current = new Lenis({ autoRaf: true, lerp: 0.12, allowNestedScroll: true, anchors: true });
        }
      })
      .catch(() => reveal());

    return () => {
      gone = true;
      observer?.disconnect();
      document.removeEventListener("pointermove", onMove);
      lenis.current?.destroy();
      lenis.current = null;
      reveal();
    };
  }, []);

  // New page: start at the top without a smooth glide.
  useEffect(() => {
    if (!window.location.hash) lenis.current?.scrollTo(0, { immediate: true, force: true });
  }, [path]);

  return null;
}
