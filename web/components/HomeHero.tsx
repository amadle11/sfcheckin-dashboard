"use client";
import { useEffect, useRef, useState } from "react";

// Home's command-center hero. Everything is server data passed in; this file only adds motion:
// a pointer-reactive dot field (React Bits "DotGrid" idea, plain canvas), a split-letter headline
// rise and number count-ups (GSAP), and a live clock. With reduced motion, a failed GSAP load or
// no JavaScript, the same markup simply shows still and complete.

export interface Person { name: string; short: string }
export interface DayOut { date: string; dow: string; day: string; people: Person[]; today: boolean }

const initials = (name: string) => name.split(/\s+/).map((w) => w[0]).slice(0, 2).join("").toUpperCase();

export function Avatars({ people, max = 4, tone }: { people: Person[]; max?: number; tone?: "red" | "light" }) {
  const shown = people.slice(0, max);
  const extra = people.length - shown.length;
  return (
    <span className={`avs${tone ? ` ${tone}` : ""}`}>
      {shown.map((p, i) => (
        <span key={p.name} className="av" title={p.name} style={{ "--i": i } as React.CSSProperties}>{initials(p.name)}</span>
      ))}
      {extra > 0 && <span className="av more" style={{ "--i": shown.length } as React.CSSProperties}>+{extra}</span>}
    </span>
  );
}

/** Dots that light up red and lean away from the pointer. Draws once and stays still on touch screens. */
export function DotField() {
  const ref = useRef<HTMLCanvasElement>(null);
  useEffect(() => {
    const canvas = ref.current;
    const ctx = canvas?.getContext("2d");
    if (!canvas || !ctx) return;
    const reduce = matchMedia("(prefers-reduced-motion: reduce)").matches;
    const fine = matchMedia("(pointer: fine)").matches;
    const GAP = 22;
    let w = 0, h = 0, dpr = 1, raf = 0, mx = -999, my = -999, tx = -999, ty = -999, energy = 0;

    const size = () => {
      const r = canvas.getBoundingClientRect();
      dpr = Math.min(2, window.devicePixelRatio || 1);
      w = r.width; h = r.height;
      canvas.width = w * dpr; canvas.height = h * dpr;
      ctx.setTransform(dpr, 0, 0, dpr, 0, 0);
      draw();
    };
    const draw = () => {
      ctx.clearRect(0, 0, w, h);
      for (let y = GAP / 2; y < h; y += GAP) {
        for (let x = GAP / 2; x < w; x += GAP) {
          const dx = x - mx, dy = y - my;
          const d = Math.sqrt(dx * dx + dy * dy);
          const k = Math.max(0, 1 - d / 150) * energy;
          const push = k * 7;
          const px = d ? x + (dx / d) * push : x, py = d ? y + (dy / d) * push : y;
          ctx.fillStyle = k > 0.02 ? `rgba(237,27,47,${0.18 + k * 0.75})` : "rgba(255,255,255,0.11)";
          ctx.beginPath();
          ctx.arc(px, py, 1.1 + k * 1.6, 0, Math.PI * 2);
          ctx.fill();
        }
      }
    };
    const tick = () => {
      mx += (tx - mx) * 0.18; my += (ty - my) * 0.18;
      draw();
      if (Math.abs(tx - mx) > 0.3 || Math.abs(ty - my) > 0.3 || (energy > 0 && tx < -900)) {
        if (tx < -900) energy = Math.max(0, energy - 0.06);
        raf = requestAnimationFrame(tick);
      } else raf = 0;
    };
    const kick = () => { if (!raf) raf = requestAnimationFrame(tick); };
    const host = canvas.parentElement!;
    const move = (e: PointerEvent) => {
      const r = canvas.getBoundingClientRect();
      tx = e.clientX - r.left; ty = e.clientY - r.top;
      if (mx < -900) { mx = tx; my = ty; }
      energy = 1;
      kick();
    };
    const leave = () => { tx = -999; ty = -999; kick(); };
    size();
    const ro = new ResizeObserver(size);
    ro.observe(canvas);
    if (fine && !reduce) {
      host.addEventListener("pointermove", move, { passive: true });
      host.addEventListener("pointerleave", leave);
    }
    return () => {
      ro.disconnect();
      cancelAnimationFrame(raf);
      host.removeEventListener("pointermove", move);
      host.removeEventListener("pointerleave", leave);
    };
  }, []);
  return <canvas ref={ref} className="hero-dots" aria-hidden />;
}

function Clock({ initial }: { initial: string }) {
  const [t, setT] = useState(initial);
  useEffect(() => {
    const fmt = () => new Date().toLocaleTimeString("en-US", { hour: "numeric", minute: "2-digit", timeZone: "America/New_York" });
    setT(fmt());
    const id = setInterval(() => setT(fmt()), 15_000);
    return () => clearInterval(id);
  }, []);
  return <span className="hero-clock" suppressHydrationWarning>{t}</span>;
}

export interface Off { name: string; short: string; type: string; back: string }

/** Rotating ring of text around the brand mark (still under reduced motion). */
function Badge() {
  const txt = "SIGNATURE FITNESS • FLOOR STAFF • ";
  return (
    <span className="ob-badge" aria-hidden>
      <svg viewBox="0 0 120 120">
        <defs><path id="ob-ring" d="M60,60 m-46,0 a46,46 0 1,1 92,0 a46,46 0 1,1 -92,0" /></defs>
        <text><textPath href="#ob-ring" textLength="282" lengthAdjust="spacing">{txt}</textPath></text>
      </svg>
      <img src="/sfLogo-dark.png" alt="" />
    </span>
  );
}

/** Home: who on the floor team is off today and over the next week. Nothing else. */
export default function HomeHero({ dateLabel, time, off, week, href, title }: {
  dateLabel: string;
  time: string;
  /** null when this person can't see floor staff time off. */
  off: Off[] | null;
  week: DayOut[];
  href?: string;
  title?: string;
}) {
  const root = useRef<HTMLElement>(null);

  useEffect(() => {
    const el = root.current;
    if (!el || matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    let alive = true;
    let undo: (() => void) | undefined;
    Promise.all([import("gsap"), import("gsap/SplitText")])
      .then(([{ gsap }, { SplitText }]) => {
        if (!alive) return;
        gsap.registerPlugin(SplitText);
        const h = el.querySelector(".ob-title");
        const split = h ? new SplitText(h, { type: "words,chars", mask: "words" }) : null;
        const tl = gsap.timeline({ defaults: { ease: "power4.out" } });
        tl.from(el.querySelectorAll(".ob-top"), { y: 8, opacity: 0, duration: 0.5 })
          .from(split?.chars ?? [], { yPercent: 105, duration: 0.9, stagger: 0.025 }, 0.05)
          .from(el.querySelectorAll(".ob-count"), { scale: 0.6, opacity: 0, duration: 0.6 }, 0.35)
          .from(el.querySelectorAll(".ob-row, .ob-day"), { y: 14, opacity: 0, duration: 0.6, stagger: 0.04 }, 0.4);
        undo = () => { tl.kill(); split?.revert(); };
      })
      .catch(() => undefined);
    return () => { alive = false; undo?.(); };
  }, []);

  const none = off !== null && off.length === 0;
  return (
    <section className="ob" ref={root} aria-label="Floor staff off today">
      <DotField />
      <div className="hero-glow" aria-hidden />
      <div className="ob-inner">
        <div className="ob-top">
          <span className="hero-eyebrow"><span className="live-dot" aria-hidden />{dateLabel}<i aria-hidden>·</i><Clock initial={time} /></span>
          {href && <a className="ob-pill" href={href}>Floor Staff <span aria-hidden>→</span></a>}
        </div>
        <div className="ob-head">
          <h1 className="ob-title">{off === null ? (title ?? "Welcome") : none ? "Everyone's in" : "Off today"}</h1>
          {off && off.length > 0 && <span className="ob-count" aria-label={`${off.length} people`}>{off.length}</span>}
          <Badge />
        </div>
        {off && off.length > 0 && (
          <ul className="ob-list">
            {off.map((p) => (
              <li key={p.name} className="ob-row">
                <span className="ob-name">{p.short}</span>
                <span className="ob-meta"><b>{p.type}</b><span>Back {p.back}</span></span>
              </li>
            ))}
          </ul>
        )}
        {none && <p className="ob-sub">No floor staff are off today.</p>}
        {off && (
          <div className="ob-week">
            <div className="ob-label">Next 7 days</div>
            <div className="ob-days">
              {week.map((d) => (
                <div key={d.date} className={`ob-day${d.people.length ? " has" : ""}`} title={d.people.map((p) => p.name).join(", ") || "All in"}>
                  <span className="ob-dow">{d.dow} <i>{d.day}</i></span>
                  <span className="ob-n">{d.people.length}</span>
                  <span className="ob-who">{d.people.length ? d.people.slice(0, 3).map((p) => p.short).join(", ") + (d.people.length > 3 ? ` +${d.people.length - 3}` : "") : "All in"}</span>
                </div>
              ))}
            </div>
          </div>
        )}
      </div>
    </section>
  );
}
