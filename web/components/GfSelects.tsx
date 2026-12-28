"use client";
import { createContext, useContext } from "react";

export interface GfOptions {
  types: { id: string; name: string; areaId: string; active: boolean }[];
  instructors: { id: string; name: string; areaIds: string[]; active: boolean }[];
}

const Options = createContext<GfOptions>({ types: [], instructors: [] });

/** Holds the class and instructor lists once, so 120 edit forms on a page don't each carry a copy. */
export function GfOptionsProvider({ options, children }: { options: GfOptions; children: React.ReactNode }) {
  return <Options.Provider value={options}>{children}</Options.Provider>;
}

/** Class picker, grouped by area when there's more than one. */
export function ClassTypeSelect({ id, areas, value }: { id: string; areas: { id: string; name: string }[]; value?: string }) {
  const { types } = useContext(Options);
  return (
    <select id={id} name="classTypeId" defaultValue={value ?? ""} required>
      <option value="" disabled>Pick a class</option>
      {areas.map((a) => {
        const mine = types.filter((t) => t.areaId === a.id && (t.active || t.id === value));
        return mine.length ? <optgroup key={a.id} label={a.name}>{mine.map((t) => <option key={t.id} value={t.id}>{t.name}</option>)}</optgroup> : null;
      })}
    </select>
  );
}

/** Instructor picker: the area's own instructors first, then everyone else who's active. */
export function InstructorSelect({ name = "instructorId", id, areaId, value, blank = "No instructor yet" }: {
  name?: string; id?: string; areaId?: string; value?: string; blank?: string;
}) {
  const { instructors } = useContext(Options);
  const active = instructors.filter((i) => i.active || i.id === value);
  const mine = areaId ? active.filter((i) => i.areaIds.includes(areaId)) : [];
  const rest = active.filter((i) => !mine.includes(i));
  return (
    <select name={name} id={id} defaultValue={value ?? ""}>
      <option value="">{blank}</option>
      {mine.length > 0 ? (
        <>
          <optgroup label="Teaches here">{mine.map((i) => <option key={i.id} value={i.id}>{i.name}</option>)}</optgroup>
          {rest.length > 0 && <optgroup label="Everyone else">{rest.map((i) => <option key={i.id} value={i.id}>{i.name}</option>)}</optgroup>}
        </>
      ) : rest.map((i) => <option key={i.id} value={i.id}>{i.name}</option>)}
    </select>
  );
}
