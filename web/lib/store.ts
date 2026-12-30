import "server-only";
import { promises as fs } from "fs";
import path from "path";
import { randomUUID } from "crypto";
import { Firestore } from "@google-cloud/firestore";
import type { AppSettings, AppUser, Holiday, Item, MemberAlert, MemberNote, StaffMember, TimeOffRequest } from "./types";
import { SEED_ITEMS } from "./seed";

// Users and projects live here. Production uses Firestore in the sigfit
// Google Cloud project; local development uses a JSON file.

export interface Store {
  getUser(email: string): Promise<AppUser | null>;
  listUsers(): Promise<AppUser[]>;
  saveUser(user: AppUser): Promise<void>;
  deleteUser(email: string): Promise<void>;
  listItems(): Promise<Item[]>;
  getItem(id: string): Promise<Item | null>;
  saveItem(item: Item): Promise<void>;

  listTimeOff(): Promise<TimeOffRequest[]>;
  getTimeOff(id: string): Promise<TimeOffRequest | null>;
  saveTimeOff(req: TimeOffRequest): Promise<void>;
  deleteTimeOff(id: string): Promise<void>;
  listHolidays(): Promise<Holiday[]>;
  saveHoliday(h: Holiday): Promise<void>;
  deleteHoliday(date: string): Promise<void>;
  listStaff(): Promise<StaffMember[]>;
  saveStaff(m: StaffMember): Promise<void>;
  deleteStaff(id: string): Promise<void>;

  listMemberNotes(memberId: string): Promise<MemberNote[]>;
  getMemberNote(id: string): Promise<MemberNote | null>;
  saveMemberNote(n: MemberNote): Promise<void>;
  deleteMemberNote(id: string): Promise<void>;
  listMemberAlerts(): Promise<MemberAlert[]>;
  saveMemberAlert(a: MemberAlert): Promise<void>;

  getSettings(): Promise<Partial<AppSettings> | null>;
  saveSettings(s: AppSettings): Promise<void>;

  // Group Fitness: areas, class types, instructors, the weekly template and one-day changes.
  gfList<T>(c: GfCollection): Promise<T[]>;
  gfSave(c: GfCollection, id: string, value: object): Promise<void>;
  gfDelete(c: GfCollection, id: string): Promise<void>;
  /** Records dated from `start` to `end`, inclusive. */
  gfRange<T>(c: GfCollection, start: string, end: string): Promise<T[]>;
  /** Records with someone still to charge or check, however old. */
  gfOpen<T>(c: GfCollection): Promise<T[]>;
  gfSaveMany(c: GfCollection, records: { id: string }[]): Promise<void>;
  /** Reads, changes and saves one record in one step, so two people signing in at once both count. Null deletes it. */
  gfUpdate<T extends object>(c: GfCollection, id: string, change: (old: T | null) => T | null): Promise<void>;

  // One-time sign-in links (Auth.js email provider). The token is already hashed by Auth.js.
  createVerificationToken(t: VerificationToken): Promise<void>;
  useVerificationToken(identifier: string, token: string): Promise<VerificationToken | null>;
}

export interface VerificationToken {
  identifier: string;
  token: string;
  expires: string; // ISO
}

export type GfCollection = "gfAreas" | "gfClassTypes" | "gfInstructors" | "gfSlots" | "gfChanges" | "gfAttendance";
type Collection =
  | "users" | "items" | "timeOff" | "holidays" | "staff" | "settings" | "verificationTokens" | "memberNotes" | "memberAlerts"
  | GfCollection;
const tokenKey = (identifier: string, token: string) => `${identifier}:${token}`.replace(/\//g, "_");

export const newId = () => randomUUID();

// ---------------------------------------------------------------- file store

type FileData = Partial<Record<Collection, Record<string, unknown>>>;

class FileStore implements Store {
  private file = path.resolve(process.env.DATA_FILE || ".data/store.json");
  private chain: Promise<unknown> = Promise.resolve();

  private async read(): Promise<FileData> {
    try {
      return JSON.parse(await fs.readFile(this.file, "utf8"));
    } catch {
      return {};
    }
  }

  private write(mutate: (d: FileData) => void): Promise<void> {
    const next = this.chain.then(async () => {
      const data = await this.read();
      mutate(data);
      await fs.mkdir(path.dirname(this.file), { recursive: true });
      await fs.writeFile(this.file, JSON.stringify(data, null, 2));
    });
    this.chain = next.catch(() => undefined);
    return next;
  }

  private async all<T>(c: Collection): Promise<T[]> {
    return Object.values((await this.read())[c] ?? {}) as T[];
  }
  private async one<T>(c: Collection, id: string): Promise<T | null> {
    return (((await this.read())[c] ?? {})[id] as T) ?? null;
  }
  private put(c: Collection, id: string, value: unknown) {
    return this.write((d) => void ((d[c] ??= {})[id] = value));
  }
  private del(c: Collection, id: string) {
    return this.write((d) => void delete (d[c] ?? {})[id]);
  }

  getUser(email: string) { return this.one<AppUser>("users", email.toLowerCase()); }
  listUsers() { return this.all<AppUser>("users"); }
  saveUser(user: AppUser) { return this.put("users", user.email, user); }
  deleteUser(email: string) { return this.del("users", email.toLowerCase()); }
  listItems() { return this.all<Item>("items"); }
  getItem(id: string) { return this.one<Item>("items", id); }
  saveItem(item: Item) { return this.put("items", item.id, item); }

  listTimeOff() { return this.all<TimeOffRequest>("timeOff"); }
  getTimeOff(id: string) { return this.one<TimeOffRequest>("timeOff", id); }
  saveTimeOff(r: TimeOffRequest) { return this.put("timeOff", r.id, r); }
  deleteTimeOff(id: string) { return this.del("timeOff", id); }
  listHolidays() { return this.all<Holiday>("holidays"); }
  saveHoliday(h: Holiday) { return this.put("holidays", h.date, h); }
  deleteHoliday(date: string) { return this.del("holidays", date); }
  listStaff() { return this.all<StaffMember>("staff"); }
  saveStaff(m: StaffMember) { return this.put("staff", m.id, m); }
  deleteStaff(id: string) { return this.del("staff", id); }
  async listMemberNotes(memberId: string) {
    return (await this.all<MemberNote>("memberNotes")).filter((n) => n.memberId === memberId);
  }
  getMemberNote(id: string) { return this.one<MemberNote>("memberNotes", id); }
  saveMemberNote(n: MemberNote) { return this.put("memberNotes", n.id, n); }
  deleteMemberNote(id: string) { return this.del("memberNotes", id); }
  listMemberAlerts() { return this.all<MemberAlert>("memberAlerts"); }
  saveMemberAlert(a: MemberAlert) { return this.put("memberAlerts", a.memberId, a); }
  getSettings() { return this.one<Partial<AppSettings>>("settings", "app"); }
  saveSettings(v: AppSettings) { return this.put("settings", "app", v); }
  gfList<T>(c: GfCollection) { return this.all<T>(c); }
  gfSave(c: GfCollection, id: string, value: object) { return this.put(c, id, value); }
  gfDelete(c: GfCollection, id: string) { return this.del(c, id); }
  async gfRange<T>(c: GfCollection, start: string, end: string) {
    return (await this.all<T & { date: string }>(c)).filter((r) => r.date >= start && r.date <= end);
  }
  async gfOpen<T>(c: GfCollection) { return (await this.all<T & { open?: boolean }>(c)).filter((r) => r.open); }
  gfSaveMany(c: GfCollection, records: { id: string }[]) {
    return this.write((d) => { for (const r of records) (d[c] ??= {})[r.id] = r; });
  }
  gfUpdate<T extends object>(c: GfCollection, id: string, change: (old: T | null) => T | null) {
    return this.write((d) => {
      const next = change(((d[c] ?? {})[id] as T) ?? null);
      if (next) (d[c] ??= {})[id] = next;
      else delete (d[c] ?? {})[id];
    });
  }

  createVerificationToken(t: VerificationToken) { return this.put("verificationTokens", tokenKey(t.identifier, t.token), t); }
  async useVerificationToken(identifier: string, token: string) {
    const key = tokenKey(identifier, token);
    const t = await this.one<VerificationToken>("verificationTokens", key);
    if (t) await this.del("verificationTokens", key);
    return t;
  }
}

// ----------------------------------------------------------- firestore store

class FirestoreStore implements Store {
  // Created on first use, so local development (STORE=file) never needs Google credentials.
  // A static import: a dynamic import() of this CommonJS package hides Firestore under .default.
  private db?: Firestore;
  private dbPromise = Promise.resolve().then(
    () =>
      (this.db ??= new Firestore({
        projectId: process.env.FIRESTORE_PROJECT || process.env.BQ_PROJECT || "sigfit",
        databaseId: process.env.FIRESTORE_DATABASE || "(default)",
        ignoreUndefinedProperties: true,
      })),
  );

  private async col(name: Collection) {
    return (await this.dbPromise).collection(name);
  }
  private async all<T>(c: Collection): Promise<T[]> {
    const snap = await (await this.col(c)).get();
    return snap.docs.map((d) => d.data() as T);
  }
  private async one<T>(c: Collection, id: string): Promise<T | null> {
    const snap = await (await this.col(c)).doc(id).get();
    return snap.exists ? (snap.data() as T) : null;
  }
  private async put(c: Collection, id: string, value: object) {
    await (await this.col(c)).doc(id).set(value);
  }
  private async del(c: Collection, id: string) {
    await (await this.col(c)).doc(id).delete();
  }

  getUser(email: string) { return this.one<AppUser>("users", email.toLowerCase()); }
  listUsers() { return this.all<AppUser>("users"); }
  saveUser(user: AppUser) { return this.put("users", user.email, user); }
  deleteUser(email: string) { return this.del("users", email.toLowerCase()); }
  listItems() { return this.all<Item>("items"); }
  getItem(id: string) { return this.one<Item>("items", id); }
  saveItem(item: Item) { return this.put("items", item.id, item); }

  listTimeOff() { return this.all<TimeOffRequest>("timeOff"); }
  getTimeOff(id: string) { return this.one<TimeOffRequest>("timeOff", id); }
  saveTimeOff(r: TimeOffRequest) { return this.put("timeOff", r.id, r); }
  deleteTimeOff(id: string) { return this.del("timeOff", id); }
  listHolidays() { return this.all<Holiday>("holidays"); }
  saveHoliday(h: Holiday) { return this.put("holidays", h.date, h); }
  deleteHoliday(date: string) { return this.del("holidays", date); }
  listStaff() { return this.all<StaffMember>("staff"); }
  saveStaff(m: StaffMember) { return this.put("staff", m.id, m); }
  deleteStaff(id: string) { return this.del("staff", id); }
  async listMemberNotes(memberId: string) {
    const snap = await (await this.col("memberNotes")).where("memberId", "==", memberId).get();
    return snap.docs.map((d) => d.data() as MemberNote);
  }
  getMemberNote(id: string) { return this.one<MemberNote>("memberNotes", id); }
  saveMemberNote(n: MemberNote) { return this.put("memberNotes", n.id, n); }
  deleteMemberNote(id: string) { return this.del("memberNotes", id); }
  listMemberAlerts() { return this.all<MemberAlert>("memberAlerts"); }
  saveMemberAlert(a: MemberAlert) { return this.put("memberAlerts", a.memberId, a); }
  getSettings() { return this.one<Partial<AppSettings>>("settings", "app"); }
  saveSettings(v: AppSettings) { return this.put("settings", "app", v); }
  gfList<T>(c: GfCollection) { return this.all<T>(c); }
  gfSave(c: GfCollection, id: string, value: object) { return this.put(c, id, value); }
  gfDelete(c: GfCollection, id: string) { return this.del(c, id); }
  async gfRange<T>(c: GfCollection, start: string, end: string) {
    const snap = await (await this.col(c)).where("date", ">=", start).where("date", "<=", end).get();
    return snap.docs.map((d) => d.data() as T);
  }
  async gfOpen<T>(c: GfCollection) {
    const snap = await (await this.col(c)).where("open", "==", true).get();
    return snap.docs.map((d) => d.data() as T);
  }
  async gfSaveMany(c: GfCollection, records: { id: string }[]) {
    const col = await this.col(c);
    const db = await this.dbPromise;
    for (let i = 0; i < records.length; i += 400) {
      const batch = db.batch();
      for (const r of records.slice(i, i + 400)) batch.set(col.doc(r.id), r);
      await batch.commit();
    }
  }
  async gfUpdate<T extends object>(c: GfCollection, id: string, change: (old: T | null) => T | null) {
    const ref = (await this.col(c)).doc(id);
    await (await this.dbPromise).runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      const next = change(snap.exists ? (snap.data() as T) : null);
      if (next) tx.set(ref, next);
      else tx.delete(ref);
    });
  }

  createVerificationToken(t: VerificationToken) { return this.put("verificationTokens", tokenKey(t.identifier, t.token), t); }
  async useVerificationToken(identifier: string, token: string) {
    // A transaction so a link can only be used once, even if clicked twice at the same moment.
    const db = await this.dbPromise;
    const ref = db.collection("verificationTokens").doc(tokenKey(identifier, token));
    return db.runTransaction(async (tx) => {
      const snap = await tx.get(ref);
      if (!snap.exists) return null;
      tx.delete(ref);
      return snap.data() as VerificationToken;
    });
  }
}

// ------------------------------------------------------------------ singleton

const g = globalThis as unknown as { __sfStore?: Store; __sfSeeded?: Promise<void> };

export async function store(): Promise<Store> {
  if (!g.__sfStore) {
    g.__sfStore = process.env.STORE === "file" ? new FileStore() : new FirestoreStore();
  }
  g.__sfSeeded ??= seed(g.__sfStore);
  await g.__sfSeeded;
  return g.__sfStore;
}

/** First run only: add the starting projects so the board isn't empty. */
async function seed(s: Store) {
  const items = await s.listItems();
  if (items.length > 0) return;
  const now = new Date().toISOString();
  for (const [i, seedItem] of SEED_ITEMS.entries()) {
    await s.saveItem({
      id: newId(),
      description: "",
      visibility: "team",
      createdBy: "system",
      createdAt: now,
      updatedAt: now,
      watchers: [],
      updates: [],
      rank: i,
      ...seedItem,
    });
  }
}
