"use client";
import { usePathname, useSearchParams } from "next/navigation";
import { useEffect, useRef, useState } from "react";

const ROWS = ".tabs, .pills, .seg-links, .switch, .side-nav";
/** If a page never answers, the tabs go back to showing where you really are. */
const GIVE_UP = 10_000;

const clear = () => {
  document.querySelectorAll("[data-going]").forEach((el) => el.removeAttribute("data-going"));
};

/**
 * A big page can arrive in pieces, and React then sometimes stops waiting for the last piece: the
 * page is here, but nothing changes until the next press. Any small update makes React look again,
 * so one follows each press a few times. The gaps double so a slow phone can finish drawing.
 */
const NUDGES = [250, 500, 1000, 2000, 4000, 8000];
/** A save can take a while on the server (copying a sheet, about 20 seconds), so these go on longer. */
const SAVE_NUDGES = [...NUDGES, 12000, 16000, 20000, 25000, 30000, 40000, 60000];

/**
 * Tabs answer the first press. The tab you press lights up and the old content dims right away,
 * while the server is still putting the new page together. It only sets data attributes, which
 * React doesn't manage, and globals.css does the rest.
 */
export default function TabFeedback() {
  const path = usePathname();
  const search = useSearchParams().toString();

  const [, nudge] = useState(0);
  const nudges = useRef<ReturnType<typeof setTimeout>[]>([]);

  useEffect(() => {
    clear();
  }, [path, search]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const press = (e: MouseEvent) => {
      if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      const link = (e.target as Element | null)?.closest?.<HTMLAnchorElement>("a[href]");
      if (!link || link.target === "_blank" || link.href === window.location.href) return;
      nudges.current.forEach(clearTimeout);
      nudges.current = NUDGES.map((ms) => setTimeout(() => nudge((n) => n + 1), ms));

      const row = link.closest(ROWS);
      if (!row) return;
      clear();
      link.setAttribute("data-going", "");
      row.setAttribute("data-going", "");
      clearTimeout(timer);
      timer = setTimeout(clear, GIVE_UP);
    };
    const save = () => {
      nudges.current.forEach(clearTimeout);
      nudges.current = SAVE_NUDGES.map((ms) => setTimeout(() => nudge((n) => n + 1), ms));
    };
    document.addEventListener("click", press, true);
    document.addEventListener("submit", save, true);
    return () => { clearTimeout(timer); nudges.current.forEach(clearTimeout); document.removeEventListener("click", press, true); document.removeEventListener("submit", save, true); };
  }, []);

  return null;
}
