"use client";
import { usePathname, useSearchParams } from "next/navigation";
import { useEffect } from "react";

const ROWS = ".tabs, .pills, .seg-links, .switch, .side-nav";
/** If a page never answers, the tabs go back to showing where you really are. */
const GIVE_UP = 10_000;

const clear = () => {
  document.querySelectorAll("[data-going]").forEach((el) => el.removeAttribute("data-going"));
};

/**
 * Tabs answer the first press. The tab you press lights up and the old content dims right away,
 * while the server is still putting the new page together. It only sets data attributes, which
 * React doesn't manage, and globals.css does the rest.
 */
export default function TabFeedback() {
  const path = usePathname();
  const search = useSearchParams().toString();

  useEffect(clear, [path, search]);

  useEffect(() => {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const press = (e: MouseEvent) => {
      if (e.button !== 0 || e.metaKey || e.ctrlKey || e.shiftKey || e.altKey) return;
      const link = (e.target as Element | null)?.closest?.<HTMLAnchorElement>("a[href]");
      const row = link?.closest(ROWS);
      if (!link || !row || link.target === "_blank" || link.href === window.location.href) return;
      clear();
      link.setAttribute("data-going", "");
      row.setAttribute("data-going", "");
      clearTimeout(timer);
      timer = setTimeout(clear, GIVE_UP);
    };
    document.addEventListener("click", press, true);
    return () => { clearTimeout(timer); document.removeEventListener("click", press, true); };
  }, []);

  return null;
}
