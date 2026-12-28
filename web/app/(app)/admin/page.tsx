import { grantedPages, isEnabled, requirePage } from "@/lib/access";
import { store } from "@/lib/store";
import { getSettings } from "@/lib/settings";
import { mailEnabled } from "@/lib/notify";
import { GRANTABLE, ROLES, ROLE_LABEL, ROLE_ORDER, SECTIONS, roleOf, type PageKey } from "@/lib/pages";
import type { AppUser } from "@/lib/types";
import AccessPicker, { type PickerPage } from "@/components/AccessPicker";
import { loadGf } from "@/lib/gf";
import type { GfArea } from "@/lib/types";
import { removeUser, saveUser } from "./actions";

export const metadata = { title: "People · Signature Fitness" };

const sectionLabel = (key: string) => SECTIONS.find((s) => s.key === key)?.label ?? key;

function UserForm({ user, self, pages, canEmail, areas }: { user?: AppUser; self?: boolean; pages: PickerPage[]; canEmail: boolean; areas: GfArea[] }) {
  const role = user ? roleOf(user) : "floor";
  const granted = user ? [...grantedPages(user)] : ["time-off"];
  return (
    <form action={saveUser} className="person-form">
      <div className="form-grid two">
        <div className="field">
          <label htmlFor={`name-${user?.email ?? "new"}`}>Name</label>
          <input id={`name-${user?.email ?? "new"}`} name="name" type="text" defaultValue={user?.name} required maxLength={60} />
        </div>
        <div className="field">
          <label htmlFor={`email-${user?.email ?? "new"}`}>Email</label>
          {user ? (
            <><input type="hidden" name="email" value={user.email} /><input id={`email-${user.email}`} type="email" value={user.email} disabled /></>
          ) : (
            <input id="email-new" name="email" type="email" required placeholder="name@example.com" />
          )}
        </div>
      </div>
      <AccessPicker roles={ROLES} pages={pages} role={role} granted={granted} lockRole={self} />
      {areas.length > 0 && (
        <div className="field">
          <input type="hidden" name="gfAreasField" value="1" />
          <label>Group Fitness areas</label>
          <div className="checks">
            {areas.map((a) => (
              <label key={a.id} className="inline"><input type="checkbox" name="gfAreas" value={a.id} defaultChecked={user?.gfAreas?.includes(a.id)} /> {a.name}</label>
            ))}
          </div>
          <p className="small muted" style={{ margin: "6px 0 0" }}>Limits what they schedule and which numbers they see. None ticked means every area.</p>
        </div>
      )}
      <div className="row form-foot">
        {user && !self && (
          <label className="inline">
            <input type="checkbox" name="active" value="off" defaultChecked={user?.active === false} /> Paused
          </label>
        )}
        {canEmail && (
          <label className="inline">
            <input type="checkbox" name="invite" defaultChecked={!user} /> Email {user ? "a sign-in link" : "them an invite"}
          </label>
        )}
        <button className="btn primary" type="submit">{user ? "Save" : "Add"}</button>
      </div>
    </form>
  );
}

export default async function PeoplePage({ searchParams }: { searchParams: Promise<{ done?: string; who?: string; error?: string; edit?: string }> }) {
  const me = await requirePage("admin");
  const sp = await searchParams;
  const [users, settings, canEmail, gf] = await Promise.all([(await store()).listUsers(), getSettings(), mailEnabled(), loadGf()]);
  const areas = gf.areas.filter((a) => a.active);
  const pages: PickerPage[] = GRANTABLE.filter((p) => isEnabled(p, settings)).map((p) => ({
    key: p.key, label: p.label === "Floor Staff" ? (p.key === "time-off-manage" ? "Floor Staff · Manage" : "Floor Staff · Staff view") : p.label,
    section: sectionLabel(p.section), grants: p.grants,
  }));
  const byName = (a: AppUser, b: AppUser) => a.name.localeCompare(b.name);
  const groups = ROLE_ORDER.map((r) => ({ role: r, people: users.filter((u) => u.active && roleOf(u) === r).sort(byName) })).filter((g) => g.people.length);
  const paused = users.filter((u) => !u.active).sort(byName);
  const done = sp.done ?? "";
  const doneMsg = done === "removed" ? "Removed." : done
    ? `${sp.who ?? "Person"} ${done.startsWith("added") ? "added" : "saved"}.${done.endsWith("-invited") ? " Invite sent." : done.endsWith("-nomail") ? " The email didn't send; check Settings › Email." : ""}`
    : "";

  return (
    <>
      <div className="page-head">
        <div>
          <h1>People</h1>
          <div className="muted">{users.filter((u) => u.active).length} active · {users.filter((u) => u.role === "admin").length} admins · pages can be set by role or per person</div>
        </div>
        <details className="add">
          <summary className="btn primary">+ Add person</summary>
          <div className="card pop wide">
            <h3>New person</h3>
            <UserForm pages={pages} canEmail={canEmail} areas={areas} />
          </div>
        </details>
      </div>

      {sp.error && <div className="notice">{sp.error}</div>}
      {doneMsg && <div className="notice good">{doneMsg}</div>}

      <div className="card table-wrap flush">
        <table className="people">
          <thead><tr><th>Name</th><th>Role</th><th>Pages</th><th>Status</th><th></th></tr></thead>
          {groups.map((g) => (
            <tbody key={g.role}>
              <tr className="group-row"><th colSpan={5}>{g.role === "staff" ? "Staff" : ROLE_LABEL[g.role]}{g.role === "admin" ? "s" : ""} <span className="muted">{g.people.length}</span></th></tr>
              {g.people.map((u) => <PersonRow key={u.email} u={u} me={me.email} pages={pages} canEmail={canEmail} areas={areas} />)}
            </tbody>
          ))}
        </table>
      </div>
      {paused.length > 0 && (
        <details className="card table-wrap flush section paused-group">
          <summary>Paused <span className="muted">{paused.length}</span></summary>
          <table className="people">
            <tbody>{paused.map((u) => <PersonRow key={u.email} u={u} me={me.email} pages={pages} canEmail={canEmail} areas={areas} />)}</tbody>
          </table>
        </details>
      )}
    </>
  );
}

function PersonRow({ u, me, pages, canEmail, areas }: { u: AppUser; me: string; pages: PickerPage[]; canEmail: boolean; areas: GfArea[] }) {
  const g = grantedPages(u);
  const role = roleOf(u);
  return (
    <tr className={u.active ? "" : "inactive"}>
      <td><b>{u.name}</b><div className="small muted">{u.email}</div></td>
      <td><span className={`role ${role}`}>{ROLE_LABEL[role]}</span></td>
      <td>
        <div className="tags">
          {u.role === "admin" ? <span className="tag all">All pages</span> :
            pages.filter((p) => g.has(p.key as PageKey)).map((p) => <span key={p.key} className="tag">{p.label}</span>)}
          {u.role !== "admin" && !!u.gfAreas?.length && areas.filter((a) => u.gfAreas!.includes(a.id)).map((a) => <span key={a.id} className="tag area">{a.name}</span>)}
        </div>
      </td>
      <td className="small">{u.active ? (u.invitedAt ? <span className="muted">Invited</span> : "Active") : <span className="pill">Paused</span>}</td>
      <td className="actions-cell">
        <details className="add">
          <summary className="btn small">Edit</summary>
          <div className="card pop wide">
            <h3>{u.name}</h3>
            <UserForm user={u} self={u.email === me} pages={pages} canEmail={canEmail} areas={areas} />
            {u.email !== me && (
              <form action={removeUser} className="remove">
                <input type="hidden" name="email" value={u.email} />
                <button className="btn danger small" type="submit">Remove access</button>
              </form>
            )}
          </div>
        </details>
      </td>
    </tr>
  );
}
