import Link from "next/link";
import { requirePage } from "@/lib/access";
import { getSettings } from "@/lib/settings";
import { dayOf, loadGf } from "@/lib/gf";
import { gfFirstDates, SHEET_START } from "@/lib/groupFitness";
import { addDays, fmtDay, today } from "@/lib/timeOff";
import type { GfArea, GfClassType, GfInstructor } from "@/lib/types";
import PendingButton from "@/components/PendingButton";
import { runImport, runLogImport, saveArea, saveClassType, saveGfSettings, saveInstructor } from "../actions";

export const metadata = { title: "Group Fitness setup · Signature Fitness" };

const TABS = [
  { key: "instructors", label: "Instructors" },
  { key: "classes", label: "Classes" },
  { key: "areas", label: "Areas" },
  { key: "import", label: "Sheets" },
] as const;

const money = (n: number) => `$${n % 1 ? n.toFixed(2) : n}`;

export default async function GfSetupPage({ searchParams }: { searchParams: Promise<{ tab?: string; done?: string; error?: string }> }) {
  await requirePage("gf-setup");
  const sp = await searchParams;
  const [data, settings] = await Promise.all([loadGf(), getSettings()]);
  const empty = data.areas.length === 0;
  const tab = TABS.find((t) => t.key === sp.tab)?.key ?? (empty ? "import" : "instructors");
  const gf = settings.groupFitness!;
  // The page still works without the attendance sheet; the column just says so.
  const ran = tab === "classes" ? await gfFirstDates().catch((err) => { console.error("[gf setup] first dates", err); return null; }) : null;

  return (
    <>
      <div className="page-head">
        <div>
          <h1>Setup</h1>
          <div className="muted">{data.instructors.filter((i) => i.active).length} instructors · {data.types.filter((t) => t.active).length} classes · {data.areas.length} areas</div>
        </div>
      </div>
      {sp.error && <div className="notice">{sp.error}</div>}
      {sp.done && <div className="notice good">{sp.done}</div>}

      <nav className="tabs">
        {TABS.map((t) => <Link key={t.key} href={`?tab=${t.key}`} className={tab === t.key ? "active" : ""}>{t.label}</Link>)}
      </nav>

      {tab === "instructors" && <Instructors data={data.instructors} areas={data.areas} />}
      {tab === "classes" && <Classes types={data.types} areas={data.areas} ran={ran} />}
      {tab === "areas" && <Areas areas={data.areas} />}
      {tab === "import" && (
        <div className="grid-2 gf-sheets">
          <div className="card">
            <h2>Copy the weekly template</h2>
            <p className="muted small">
              Reads the Studio, CrossFit and Yoga template tabs and the pay rates. Instructors and classes are matched by name, so running it again
              adds what&apos;s new without doubles. From today the week matches the sheet, so a template change made only here is undone.
            </p>
            {gf.importResult && <p className="small"><b>Last copy:</b> {gf.importResult} {gf.importedAt && <span className="muted">({fmtDay(dayOf(gf.importedAt), { month: "short", day: "numeric" })})</span>}</p>}
            <form action={runImport}><PendingButton className="btn primary" pending="Copying… about 20 seconds">{empty ? "Copy from sheets" : "Copy again"}</PendingButton></form>
          </div>
          <div className="card">
            <h2>Copy the class log</h2>
            <p className="muted small">
              Reads each day&apos;s subs, cancellations, extra classes and headcounts, the CrossFit sign-ins and who still has to be charged. Anything entered here is kept.
            </p>
            {gf.logResult && <p className="small"><b>Last copy:</b> {gf.logResult} {gf.logImportedAt && <span className="muted">({fmtDay(dayOf(gf.logImportedAt), { month: "short", day: "numeric" })})</span>}</p>}
            {empty ? <p className="small muted">Copy the weekly template first.</p> : <form action={runLogImport}><PendingButton className="btn primary" pending="Copying… about 20 seconds">{gf.logResult ? "Copy again" : "Copy class log"}</PendingButton></form>}
          </div>
          <form action={saveGfSettings} className="card">
            <h2>Settings</h2>
            <div className="field"><label htmlFor="g-sheet">Group Fitness Numbers sheet</label><input id="g-sheet" type="text" name="sheetId" defaultValue={gf.sheetId} required /></div>
            <div className="field"><label htmlFor="g-sum">Group Fitness Summary sheet (pay rates)</label><input id="g-sum" type="text" name="summarySheetId" defaultValue={gf.summarySheetId} required /></div>
            <div className="field"><label htmlFor="g-weeks">Weeks ahead instructors see</label><input id="g-weeks" name="weeksAhead" type="number" min={1} max={26} defaultValue={gf.weeksAhead} /></div>
            <button className="btn" type="submit">Save</button>
          </form>
        </div>
      )}
    </>
  );
}

function AreaChecks({ areas, on, k }: { areas: GfArea[]; on: string[]; k: string }) {
  return (
    <div className="checks">
      {areas.map((a) => (
        <label key={a.id} className="inline"><input type="checkbox" name="areaIds" value={a.id} defaultChecked={on.includes(a.id)} id={`${k}-${a.id}`} /> {a.name}</label>
      ))}
    </div>
  );
}

function InstructorForm({ i, areas }: { i?: GfInstructor; areas: GfArea[] }) {
  const k = i?.id ?? "new";
  const rate = i?.rates[0];
  return (
    <form action={saveInstructor}>
      {i && <input type="hidden" name="id" value={i.id} />}
      <div className="form-grid two">
        <div className="field"><label htmlFor={`i-name-${k}`}>Name</label><input id={`i-name-${k}`} type="text" name="name" defaultValue={i?.name} required maxLength={60} /></div>
        <div className="field"><label htmlFor={`i-pay-${k}`}>Payroll name</label><input id={`i-pay-${k}`} type="text" name="payrollName" defaultValue={i?.payrollName} maxLength={80} placeholder="Last, First" /></div>
      </div>
      <div className="field">
        <label htmlFor={`i-email-${k}`}>Sign-in email</label>
        <input id={`i-email-${k}`} name="email" type="email" defaultValue={i?.email} placeholder="Links them to My classes" />
      </div>
      <div className="field"><label>Teaches in</label><AreaChecks areas={areas} on={i?.areaIds ?? []} k={`i-${k}`} /></div>
      <div className="form-grid">
        <div className="field"><label htmlFor={`i-rate-${k}`}>Per class ($)</label><input id={`i-rate-${k}`} name="perClass" type="number" min={0} step="0.01" defaultValue={rate?.perClass} /></div>
        <div className="field"><label htmlFor={`i-head-${k}`}>Per person ($)</label><input id={`i-head-${k}`} name="perHead" type="number" min={0} step="0.01" defaultValue={rate?.perHead} placeholder="0" /></div>
        <div className="field"><label htmlFor={`i-from-${k}`}>New rate from</label><input id={`i-from-${k}`} name="rateFrom" type="date" defaultValue={today()} /></div>
      </div>
      <div className="row form-foot">
        {i && <label className="inline"><input type="checkbox" name="active" value="off" defaultChecked={!i.active} /> Inactive</label>}
        <button className="btn primary" type="submit">{i ? "Save" : "Add"}</button>
      </div>
    </form>
  );
}

function Instructors({ data, areas }: { data: GfInstructor[]; areas: GfArea[] }) {
  const areaName = (id: string) => areas.find((a) => a.id === id)?.name ?? "";
  const row = (i: GfInstructor) => (
    <tr key={i.id} className={i.active ? "" : "inactive"}>
      <td><b>{i.name}</b>{i.payrollName && <div className="small muted">{i.payrollName}</div>}</td>
      <td><div className="tags">{i.areaIds.map((a) => <span key={a} className="tag">{areaName(a)}</span>)}</div></td>
      <td className="small">{i.rates[0] ? <>{money(i.rates[0].perClass)}{i.rates[0].perHead ? ` + ${money(i.rates[0].perHead)}/person` : ""}</> : <span className="muted">No rate</span>}</td>
      <td className="small">{i.email ?? <span className="muted">Not linked</span>}</td>
      <td className="actions-cell">
        <details className="add">
          <summary className="btn small">Edit</summary>
          <div className="card pop wide"><h3>{i.name}</h3><InstructorForm i={i} areas={areas} /></div>
        </details>
      </td>
    </tr>
  );
  const active = data.filter((i) => i.active);
  const inactive = data.filter((i) => !i.active);
  return (
    <>
      <div className="row gf-tab-head">
        <p className="small muted">Linking an email lets that person sign in and see My classes. Give them access on People too.</p>
        <details className="add">
          <summary className="btn primary">+ Instructor</summary>
          <div className="card pop wide"><h3>New instructor</h3><InstructorForm areas={areas} /></div>
        </details>
      </div>
      <div className="card table-wrap flush">
        <table className="people">
          <thead><tr><th>Name</th><th>Areas</th><th>Pay</th><th>Sign-in</th><th></th></tr></thead>
          <tbody>{active.map(row)}</tbody>
        </table>
        {active.length === 0 && <p className="empty" style={{ padding: "var(--s4) var(--s5)" }}>No instructors yet.</p>}
      </div>
      {inactive.length > 0 && (
        <details className="card table-wrap flush section paused-group">
          <summary>Inactive <span className="muted">{inactive.length}</span></summary>
          <table className="people"><tbody>{inactive.map(row)}</tbody></table>
        </details>
      )}
    </>
  );
}

function ClassForm({ t, areas }: { t?: GfClassType; areas: GfArea[] }) {
  const k = t?.id ?? "new";
  return (
    <form action={saveClassType}>
      {t && <input type="hidden" name="id" value={t.id} />}
      <div className="form-grid two">
        <div className="field"><label htmlFor={`c-name-${k}`}>Name</label><input id={`c-name-${k}`} type="text" name="name" defaultValue={t?.name} required maxLength={60} /></div>
        <div className="field">
          <label htmlFor={`c-area-${k}`}>Area</label>
          <select id={`c-area-${k}`} name="areaId" defaultValue={t?.areaId ?? areas[0]?.id}>{areas.map((a) => <option key={a.id} value={a.id}>{a.name}</option>)}</select>
        </div>
      </div>
      <div className="form-grid two">
        <div className="field"><label htmlFor={`c-group-${k}`}>Report as</label><input id={`c-group-${k}`} type="text" name="reportGroup" defaultValue={t?.reportGroup} maxLength={40} placeholder="Same as name" /></div>
        <div className="field"><label htmlFor={`c-first-${k}`}>First class</label><input id={`c-first-${k}`} name="firstDate" type="date" defaultValue={t?.firstDate} /></div>
      </div>
      <div className="row form-foot">
        {t && <label className="inline"><input type="checkbox" name="active" value="off" defaultChecked={!t.active} /> Retired</label>}
        <button className="btn primary" type="submit">{t ? "Save" : "Add"}</button>
      </div>
    </form>
  );
}

/** The date set under Edit, otherwise the first day the class ran on the attendance sheet. */
function FirstClass({ t, ran }: { t: GfClassType; ran: Record<string, string> | null }) {
  const day = (d: string) => fmtDay(d, { month: "short", day: "numeric", year: "numeric" });
  if (t.firstDate) return <>{day(t.firstDate)}</>;
  if (!ran) return <span className="muted">Can&apos;t load the sheet</span>;
  const first = ran[t.name.trim().replace(/\s+/g, " ").toLowerCase()];
  if (!first) return <span className="muted">Not on the sheet yet</span>;
  // In the sheet's first week we can't tell a new class from one that was already running.
  return <>{day(first)}{first < addDays(SHEET_START, 7) && <span className="muted"> or earlier</span>}</>;
}

function Classes({ types, areas, ran }: { types: GfClassType[]; areas: GfArea[]; ran: Record<string, string> | null }) {
  return (
    <>
      <div className="row gf-tab-head">
        <p className="small muted">&ldquo;Report as&rdquo; is the name a class goes by in reports. It&apos;s the class&apos;s own name until you group it, e.g. Spin x Sculpt under Cycling. &ldquo;First class&rdquo; comes from the attendance sheet, which starts May 29, 2025, unless you set a date under Edit.</p>
        {areas.length > 0 && (
          <details className="add">
            <summary className="btn primary">+ Class</summary>
            <div className="card pop wide"><h3>New class</h3><ClassForm areas={areas} /></div>
          </details>
        )}
      </div>
      {areas.map((a) => {
        const list = types.filter((t) => t.areaId === a.id);
        return (
          <div key={a.id} className="card table-wrap flush section">
            <table className="people classes">
              <thead><tr><th>{a.name} <span className="muted">{list.filter((t) => t.active).length}</span></th><th>Report as</th><th>First class</th><th></th></tr></thead>
              <tbody>
                {list.map((t) => (
                  <tr key={t.id} className={t.active ? "" : "inactive"}>
                    <td><b>{t.name}</b>{!t.active && <span className="pill" style={{ marginLeft: 8 }}>Retired</span>}{t.reportGroup && <div className="small muted as">Reported as {t.reportGroup}</div>}</td>
                    <td className="small">{t.reportGroup ?? <span className="muted">{t.name}</span>}</td>
                    <td className="small"><FirstClass t={t} ran={ran} /></td>
                    <td className="actions-cell">
                      <details className="add">
                        <summary className="btn small">Edit</summary>
                        <div className="card pop wide"><h3>{t.name}</h3><ClassForm t={t} areas={areas} /></div>
                      </details>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        );
      })}
    </>
  );
}

function Areas({ areas }: { areas: GfArea[] }) {
  return (
    <div className="card gf-areas-list">
      {areas.map((a) => (
        <form key={a.id} action={saveArea} className="row">
          <input type="hidden" name="id" value={a.id} />
          <input type="text" name="name" defaultValue={a.name} required maxLength={40} aria-label="Area name" />
          <label className="inline small"><input type="checkbox" name="signIn" defaultChecked={a.signIn} /> Name sign-in</label>
          <label className="inline small"><input type="checkbox" name="active" value="off" defaultChecked={!a.active} /> Hidden</label>
          <button className="btn small" type="submit">Save</button>
        </form>
      ))}
      <form action={saveArea} className="row">
        <input type="text" name="name" required maxLength={40} placeholder="New area, e.g. Boxing" aria-label="New area" />
        <button className="btn primary small" type="submit">Add</button>
      </form>
    </div>
  );
}
