"use client";
import { useState } from "react";

export interface PickerPage { key: string; label: string; section: string; grants?: string; off?: boolean }
export interface PickerRole { key: string; label: string; pages: string[] | "all" }

/**
 * Role plus the pages a person can open. Picking a role fills in its usual pages; the boxes
 * can then be changed one by one. Admins always see everything, so their boxes are locked.
 */
export default function AccessPicker({ roles, pages, role: startRole, granted, lockRole }: {
  roles: PickerRole[]; pages: PickerPage[]; role: string; granted: string[]; lockRole?: boolean;
}) {
  const [role, setRole] = useState(startRole);
  const [on, setOn] = useState<Set<string>>(new Set(granted));
  const isAdmin = role === "admin";
  const sections = [...new Set(pages.map((p) => p.section))];

  function pickRole(next: string) {
    setRole(next);
    const preset = roles.find((r) => r.key === next)?.pages;
    if (preset && preset !== "all") setOn(new Set(preset));
  }
  function toggle(key: string, checked: boolean) {
    const next = new Set(on);
    if (checked) next.add(key);
    else next.delete(key);
    // The internal calendar always comes with the external one.
    if (key === "time-off-manage" && checked) next.add("time-off");
    if (key === "time-off" && !checked) next.delete("time-off-manage");
    setOn(next);
  }

  return (
    <>
      <input type="hidden" name="pagesField" value="1" />
      <div className="field">
        <label>Role</label>
        <div className="seg">
          {roles.map((r) => (
            <label key={r.key}>
              <input type="radio" name="role" value={r.key} checked={role === r.key} onChange={() => pickRole(r.key)} disabled={lockRole && r.key !== role} />
              <span>{r.label}</span>
            </label>
          ))}
        </div>
      </div>
      <div className="field">
        <label>Pages</label>
        <div className={`access-grid${isAdmin ? " locked" : ""}`}>
          {sections.map((s) => (
            <fieldset key={s}>
              <legend>{s}</legend>
              {pages.filter((p) => p.section === s).map((p) => (
                <label key={p.key} className={p.off ? "off" : ""}>
                  <input type="checkbox" name="pages" value={p.key} checked={isAdmin || on.has(p.key)} disabled={isAdmin}
                    onChange={(e) => toggle(p.key, e.target.checked)} />
                  <span><b>{p.label}</b>{p.grants && <small>{p.grants}</small>}{p.off && <small>Module off</small>}</span>
                </label>
              ))}
            </fieldset>
          ))}
        </div>
        {isAdmin && <p className="small muted" style={{ margin: "6px 0 0" }}>Admins see every page, plus People and Settings.</p>}
      </div>
    </>
  );
}
