"use server";

import { revalidatePath } from "next/cache";
import { redirect } from "next/navigation";
import { requirePage } from "@/lib/access";
import { newId, store } from "@/lib/store";
import { validMemberId } from "@/lib/athleticsFormat";

const MAX = 4000;
const text = (form: FormData) => String(form.get("text") ?? "").replace(/\r\n/g, "\n").trim().slice(0, MAX);
const page = (memberId: string) => `/athletics/${encodeURIComponent(memberId)}`;

export async function addNote(form: FormData) {
  const user = await requirePage("athletics");
  const memberId = String(form.get("memberId") ?? "");
  if (!validMemberId(memberId)) redirect("/athletics");
  const body = text(form);
  if (body) {
    await (await store()).saveMemberNote({
      id: newId(), memberId, text: body, author: user.name, authorEmail: user.email, createdAt: new Date().toISOString(),
    });
    revalidatePath(page(memberId));
  }
  redirect(page(memberId) + "?tab=notes");
}

/** Only the person who wrote a note, or an admin, can change or remove it. */
async function ownNote(form: FormData) {
  const user = await requirePage("athletics");
  const s = await store();
  const note = await s.getMemberNote(String(form.get("id") ?? ""));
  if (!note) redirect("/athletics");
  if (note.authorEmail !== user.email && user.role !== "admin") redirect(page(note.memberId) + "?tab=notes");
  return { s, note };
}

export async function updateNote(form: FormData) {
  const { s, note } = await ownNote(form);
  const body = text(form);
  if (body && body !== note.text) await s.saveMemberNote({ ...note, text: body, updatedAt: new Date().toISOString() });
  revalidatePath(page(note.memberId));
  redirect(page(note.memberId) + "?tab=notes");
}

export async function deleteNote(form: FormData) {
  const { s, note } = await ownNote(form);
  await s.deleteMemberNote(note.id);
  revalidatePath(page(note.memberId));
  redirect(page(note.memberId) + "?tab=notes");
}
