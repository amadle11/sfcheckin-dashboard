"use client";
import { useMemo, useState } from "react";
import { dateTime } from "@/lib/dates";

// A table people can sort, search and save as a spreadsheet file. On a phone each row becomes
// two lines: the main column and one number on top, the rest underneath with small labels.

type Cell = string | number | null;
export type DataRow = Record<string, Cell>;

export interface Column {
  key: string;
  label: string;
  /** "at" is a club-time stamp such as 2026-11-28T17:04:00. */
  kind?: "text" | "num" | "at" | "pct";
  /** What an empty cell says. */
  blank?: string;
  /** Where the cell goes on a phone; everything else sits underneath with its label. */
  phone?: "main" | "side";
  /** Said after the number on a phone, where there is no column heading. */
  unit?: string;
}

const right = (c: Column) => c.kind === "num" || c.kind === "pct";

function show(c: Column, v: Cell): string {
  if (v == null || v === "") return c.blank ?? "–";
  if (c.kind === "num") return Number(v).toLocaleString("en-US");
  if (c.kind === "pct") return `${Number(v) >= 0 ? "+" : ""}${Number(v).toFixed(1)}%`;
  if (c.kind === "at") return dateTime(String(v));
  return String(v);
}

/** Quoted for CSV. Text that a spreadsheet would run as a formula gets a leading apostrophe. */
function csvCell(c: Column, v: Cell): string {
  if (v == null || v === "") return c.blank ? `"${c.blank}"` : "";
  if (c.kind === "num") return String(v);
  if (c.kind === "pct") return `${Number(v).toFixed(1)}%`;
  const s = c.kind === "at" ? String(v).replace("T", " ") : String(v);
  return `"${(/^[=+\-@\t\r]/.test(s) ? "'" + s : s).replace(/"/g, '""')}"`;
}

function compare(a: Cell, b: Cell, c: Column): number {
  const none = (v: Cell) => v == null || v === "";
  if (none(a) || none(b)) return none(a) === none(b) ? 0 : none(a) ? 1 : -1; // empty cells last, both ways
  return right(c) ? Number(a) - Number(b) : String(a).localeCompare(String(b), "en-US", { numeric: true, sensitivity: "base" });
}

export default function DataTable({ title, note, columns, rows, file, search, page = 25, sortable = true }: {
  title: string;
  note?: string;
  columns: Column[];
  rows: DataRow[];
  /** Name of the downloaded file, without .csv. */
  file: string;
  /** Placeholder of the search box; leave out for short tables. */
  search?: string;
  page?: number;
  sortable?: boolean;
}) {
  const [sort, setSort] = useState<{ key: string; dir: 1 | -1 } | null>(null);
  const [q, setQ] = useState("");
  const [shown, setShown] = useState(page);

  const list = useMemo(() => {
    const needle = q.trim().toLowerCase();
    const hits = needle ? rows.filter((r) => columns.some((c) => show(c, r[c.key]).toLowerCase().includes(needle))) : rows;
    const col = sort && columns.find((c) => c.key === sort.key);
    if (!col) return hits;
    return [...hits].sort((a, b) => {
      const x = a[col.key], y = b[col.key];
      const empty = x == null || x === "" || y == null || y === "";
      return compare(x, y, col) * (empty ? 1 : sort.dir);
    });
  }, [rows, columns, q, sort]);

  function sortBy(c: Column) {
    const first: 1 | -1 = right(c) || c.kind === "at" ? -1 : 1;
    setSort((s) => (s?.key !== c.key ? { key: c.key, dir: first } : s.dir === first ? { key: c.key, dir: first === 1 ? -1 : 1 } : null));
  }

  function download() {
    const lines = [columns.map((c) => `"${c.label}"`).join(","), ...list.map((r) => columns.map((c) => csvCell(c, r[c.key])).join(","))];
    // The mark at the start tells Excel the file is UTF-8, so accented names survive.
    const url = URL.createObjectURL(new Blob(["\ufeff" + lines.join("\r\n")], { type: "text/csv;charset=utf-8" }));
    const a = document.createElement("a");
    a.href = url;
    a.download = `${file}.csv`;
    a.click();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  return (
    <div className="card dt">
      <div className="card-head">
        <div>
          <h3>{title}</h3>
          {note && <div className="small muted">{note}</div>}
        </div>
        <div className="row dt-tools">
          {search && (
            <input type="search" value={q} placeholder={search} aria-label={search}
              onChange={(e) => { setQ(e.target.value); setShown(page); }} />
          )}
          <button type="button" className="btn small" onClick={download} disabled={!list.length}>Download</button>
        </div>
      </div>
      {!list.length ? <div className="empty">Nothing matches “{q}”.</div> : (
        <div className="dt-scroll">
          <table className="dense">
            <thead>
              <tr>
                {columns.map((c) => {
                  const on = sort?.key === c.key;
                  return (
                    <th key={c.key} className={right(c) ? "num" : ""} aria-sort={on ? (sort.dir === 1 ? "ascending" : "descending") : undefined}>
                      {sortable ? (
                        <button type="button" className={`dt-sort${on ? " on" : ""}`} onClick={() => sortBy(c)}>
                          {c.label}<i aria-hidden>{on ? (sort.dir === 1 ? "▲" : "▼") : ""}</i>
                        </button>
                      ) : c.label}
                    </th>
                  );
                })}
              </tr>
            </thead>
            <tbody>
              {list.slice(0, shown).map((r, i) => (
                <tr key={i}>
                  {columns.map((c) => {
                    const v = r[c.key];
                    const tone = c.kind === "pct" && v != null ? (Number(v) >= 0 ? " up" : " down") : "";
                    return (
                      <td key={c.key} data-label={c.label} data-unit={c.unit} className={`${right(c) ? "num" : ""} dt-${c.phone ?? "meta"}${tone}`}>{show(c, v)}</td>
                    );
                  })}
                </tr>
              ))}
            </tbody>
          </table>
        </div>
      )}
      {list.length > shown && (
        <div className="dt-more">
          <span className="small muted">{shown.toLocaleString("en-US")} of {list.length.toLocaleString("en-US")}</span>
          <button type="button" className="btn small" onClick={() => setShown((s) => s + 100)}>Show more</button>
        </div>
      )}
    </div>
  );
}
