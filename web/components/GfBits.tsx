import type { GfInstructor } from "@/lib/types";

/** Instructor picker: the area's own instructors first, then everyone else who's active. */
export function InstructorSelect({ name = "instructorId", id, instructors, areaId, value, blank = "No instructor yet" }: {
  name?: string; id?: string; instructors: GfInstructor[]; areaId?: string; value?: string; blank?: string;
}) {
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

/** "Jessica Speers" → "Jessica S." for tight spots. */
export const shortName = (name?: string) => {
  if (!name) return "";
  const [a, ...b] = name.split(" ");
  return b.length ? `${a} ${b[b.length - 1][0]}.` : a;
};
