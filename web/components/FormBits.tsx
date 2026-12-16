"use client";
import { useEffect, useRef, useState } from "react";
import { useFormStatus } from "react-dom";

// Small client helpers for server-action forms. Each one only adds feedback on top of a plain
// form: with JavaScript off or slow, the form still posts the same fields to the same action.

const toDate = (ymd: string) => new Date(`${ymd}T12:00:00Z`);
const days = (a: string, b: string) => Math.round((toDate(b).getTime() - toDate(a).getTime()) / 86_400_000) + 1;
const ok = (v: string) => /^\d{4}-\d{2}-\d{2}$/.test(v);

/**
 * A submit button that says what it's doing and can't be pressed twice while it saves,
 * so a slow connection never sends a request twice.
 */
export function SubmitButton({ children, pending, className = "btn primary", formAction, ...rest }: {
  children: React.ReactNode;
  pending: string;
  className?: string;
  formAction?: (form: FormData) => void | Promise<void>;
} & Omit<React.ButtonHTMLAttributes<HTMLButtonElement>, "formAction" | "type">) {
  const status = useFormStatus();
  // Only the button that was pressed shows its own "…ing" label; the rest just wait.
  const [pressed, setPressed] = useState(false);
  useEffect(() => { if (!status.pending) setPressed(false); }, [status.pending]);
  const mine = status.pending && pressed;
  return (
    <button {...rest} type="submit" formAction={formAction} onClick={(e) => { setPressed(true); rest.onClick?.(e); }} className={`${className}${mine ? " is-busy" : ""}`} disabled={status.pending || rest.disabled} aria-busy={mine || undefined}>
      {mine ? <><span className="spin" aria-hidden />{pending}</> : children}
    </button>
  );
}

/**
 * A button that asks once more before it acts ("Tap again to reject"), for steps that email
 * someone. The second tap within 4 seconds submits; otherwise it quietly resets.
 */
export function ConfirmButton({ children, confirm, pending, className = "btn", formAction }: {
  children: React.ReactNode;
  confirm: string;
  pending: string;
  className?: string;
  formAction?: (form: FormData) => void | Promise<void>;
}) {
  const [armed, setArmed] = useState(false);
  const status = useFormStatus();
  const timer = useRef<ReturnType<typeof setTimeout> | null>(null);
  useEffect(() => () => { if (timer.current) clearTimeout(timer.current); }, []);
  const [pressed, setPressed] = useState(false);
  useEffect(() => { if (!status.pending) setPressed(false); }, [status.pending]);
  const mine = status.pending && pressed;
  return (
    <button
      type="submit"
      formAction={formAction}
      className={`${className}${armed ? " is-armed" : ""}${mine ? " is-busy" : ""}`}
      disabled={status.pending}
      aria-live="polite"
      onClick={(e) => {
        if (armed) { setPressed(true); return; } // second tap: let the form submit
        e.preventDefault();
        setArmed(true);
        timer.current = setTimeout(() => setArmed(false), 4000);
      }}
    >
      {mine ? <><span className="spin" aria-hidden />{pending}</> : armed ? confirm : children}
    </button>
  );
}

/**
 * The staff request form. First day / last day stay in step (moving the first day past the last
 * one moves the last one with it), and the button says how many days are being asked for.
 * Posts the same fields as before (start, end, type, note) to the same server action.
 */
export function RequestForm({ action, types, min, start: s0 }: {
  action: (form: FormData) => void | Promise<void>;
  types: string[];
  min: string;
  start: string;
}) {
  const [start, setStart] = useState(s0);
  const [end, setEnd] = useState(s0);
  const n = ok(start) && ok(end) && end >= start ? days(start, end) : 0;
  const nice = (v: string) => toDate(v).toLocaleDateString("en-US", { weekday: "short", month: "short", day: "numeric", timeZone: "UTC" });
  return (
    <form action={action} className="req-form">
      <div className="form-grid two">
        <div className="field">
          <label htmlFor="start">First day off</label>
          <input
            id="start" name="start" type="date" required min={min} value={start}
            onChange={(e) => {
              const v = e.target.value;
              setStart(v);
              if (ok(v) && (!ok(end) || end < v)) setEnd(v);
            }}
          />
        </div>
        <div className="field">
          <label htmlFor="end">Last day off</label>
          <input id="end" name="end" type="date" min={ok(start) ? start : min} value={end} onChange={(e) => setEnd(e.target.value)} />
        </div>
      </div>
      <p className="range-sum" aria-live="polite">
        {n > 0 ? (start === end ? nice(start) : <>{nice(start)} <span aria-hidden>→</span><span className="sr-only">to</span> {nice(end)}</>) : "Pick your first and last day off."}
      </p>
      <div className="field">
        <span className="label" id="type-label">Type</span>
        <div className="seg seg-fill" role="radiogroup" aria-labelledby="type-label">
          {types.map((t, i) => (
            <label key={t}><input type="radio" name="type" value={t} defaultChecked={i === 0} /><span>{t}</span></label>
          ))}
        </div>
      </div>
      <div className="field">
        <label htmlFor="note">Note for your manager <span className="muted">(optional)</span></label>
        <textarea id="note" name="note" rows={2} placeholder="e.g. Covering with Sandra" />
      </div>
      <SubmitButton className="btn primary wide" pending="Sending…" disabled={n === 0}>
        {n > 0 ? <>Send request <span className="btn-meta">{n} day{n === 1 ? "" : "s"}</span></> : "Send request"}
      </SubmitButton>
    </form>
  );
}
