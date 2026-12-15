"use client";
import Link from "next/link";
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

export default function HomeHero({
  greeting, firstName, dateLabel, time, manage, waiting, outToday, week,
}: {
  greeting: string;
  firstName: string;
  dateLabel: string;
  time: string;
  manage: boolean;
  waiting: (Person & { when: string })[];
  outToday: Person[];
  week: DayOut[];
}) {
  const root = useRef<HTMLElement>(null);
  const outWeek = [...new Map(week.flatMap((d) => d.people).map((p) => [p.name, p])).values()];
  const peak = Math.max(1, ...week.map((d) => d.people.length));

  useEffect(() => {
    const el = root.current;
    if (!el || matchMedia("(prefers-reduced-motion: reduce)").matches) return;
    let alive = true;
    let undo: (() => void) | undefined;
    Promise.all([import("gsap"), import("gsap/SplitText")])
      .then(([{ gsap }, { SplitText }]) => {
        if (!alive) return;
        gsap.registerPlugin(SplitText);
        const h = el.querySelector(".hero-title");
        const split = h ? new SplitText(h, { type: "words,chars", mask: "words" }) : null;
        const tl = gsap.timeline({ defaults: { ease: "power4.out" } });
        tl.from(el.querySelectorAll(".hero-eyebrow"), { y: 10, opacity: 0, duration: 0.5 })
          .from(split?.chars ?? [], { yPercent: 110, duration: 0.9, stagger: 0.018 }, 0.05)
          .from(el.querySelectorAll(".hero-sum"), { y: 12, opacity: 0, duration: 0.6 }, 0.35)
          .from(el.querySelectorAll(".hstat"), { y: 28, opacity: 0, duration: 0.8, stagger: 0.08 }, 0.4);
        el.querySelectorAll<HTMLElement>("[data-n]").forEach((n, i) => {
          const end = Number(n.dataset.n);
          if (!end) return;
          const s = { v: 0 };
          n.textContent = "0";
          gsap.to(s, { v: end, duration: 1.1, delay: 0.5 + i * 0.08, ease: "power3.out", onUpdate: () => { n.textContent = String(Math.round(s.v)); } });
        });
        undo = () => { tl.kill(); split?.revert(); };
      })
      .catch(() => undefined);
    return () => { alive = false; undo?.(); };
  }, []);

  const parts: React.ReactNode[] = [];
  if (manage) {
    parts.push(waiting.length
      ? <Link key="w" href="/time-off/manage#approvals" className="sum-chip hot">{waiting.length} request{waiting.length === 1 ? "" : "s"} waiting on you</Link>
      : <span key="w" className="sum-chip ok">No requests waiting</span>);
    parts.push(outToday.length
      ? <span key="o" className="sum-chip">{outToday.map((p) => p.short).join(", ")} {outToday.length === 1 ? "is" : "are"} off today</span>
      : <span key="o" className="sum-chip">Everyone&apos;s in today</span>);
  }

  return (
    <section className="hero" ref={root} aria-label="Today">
      <DotField />
      <div className="hero-glow" aria-hidden />
      <div className="hero-beam" aria-hidden />
      <img className="hero-mark" src="/sfLogo-dark.png" alt="" aria-hidden />
      <div className="hero-inner">
        <div className="hero-eyebrow">
          <span className="live-dot" aria-hidden />{dateLabel}<i aria-hidden>·</i><Clock initial={time} />
        </div>
        <h1 className="hero-title">{`${greeting}, ${firstName}.`}</h1>
        {parts.length > 0 && <p className="hero-sum">{parts}</p>}

        {manage && (
          <div className="hstats">
            <Link href="/time-off/manage#approvals" className={`hstat${waiting.length ? " hot" : ""}`}>
              <span className="hs-top"><span className="hs-label">Waiting for approval</span><span className="hs-go" aria-hidden>→</span></span>
              <span className="hs-num" data-n={waiting.length}>{waiting.length}</span>
              <span className="hs-foot">{waiting.length ? <Avatars people={[...new Map(waiting.map((p) => [p.name, p])).values()]} tone="red" /> : <span className="hs-note">All caught up</span>}</span>
            </Link>
            <div className="hstat">
              <span className="hs-top"><span className="hs-label">Out today</span></span>
              <span className="hs-num" data-n={outToday.length}>{outToday.length}</span>
              <span className="hs-foot">{outToday.length ? <Avatars people={outToday} tone="light" /> : <span className="hs-note">Full team</span>}</span>
            </div>
            <div className="hstat">
              <span className="hs-top"><span className="hs-label">Out next 7 days</span></span>
              <span className="hs-num" data-n={outWeek.length}>{outWeek.length}</span>
              <span className="hs-foot">
                <span className="spark" aria-label={week.map((d) => `${d.dow} ${d.people.length}`).join(", ")}>
                  {week.map((d, i) => (
                    <span key={d.date} className={`sb${d.today ? " now" : ""}`} style={{ "--h": `${Math.max(8, (d.people.length / peak) * 100)}%`, "--i": i } as React.CSSProperties}>
                      <i />
                      <b>{d.dow.slice(0, 1)}</b>
                    </span>
                  ))}
                </span>
              </span>
            </div>
          </div>
        )}
      </div>
    </section>
  );
}
