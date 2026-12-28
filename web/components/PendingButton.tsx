"use client";
import { useFormStatus } from "react-dom";

/** A submit button that says what's happening while a slow server action runs. */
export default function PendingButton({ children, pending, className }: { children: React.ReactNode; pending: string; className?: string }) {
  const { pending: busy } = useFormStatus();
  return <button className={className} type="submit" disabled={busy} aria-busy={busy}>{busy ? pending : children}</button>;
}
