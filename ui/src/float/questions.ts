import type { Agent } from "@paperclipai/shared";
import { clearPendingSend, pendingSendKeyFor, readPendingSend, writePendingSend, type PendingSend } from "@/lib/pending-send";

/**
 * A question from Search to the agent it was written to. It stays his, also when the person's main agent changes before
 * it's sent. `unsure`: the server hasn't answered, so it may have it: the connection broke, the page went away, or another
 * tab is sending it now. Sent again it has the same id, so the server takes it once.
 */
export type Question = { text: string; id: string; to: Pick<Agent, "id" | "companyId" | "name" | "urlKey">; sending: boolean; unsure: boolean };

type Kept = Pick<Question, "text" | "to" | "unsure">;
const isKept = (value: unknown): value is Kept => {
  const { text, to, unsure } = (value ?? {}) as Partial<Kept>;
  return typeof text === "string" && typeof unsure === "boolean" && typeof to?.id === "string" && typeof to.companyId === "string" && typeof to.name === "string";
};

/**
 * Each question is a pending send of its own in this browser: it outlives a reload, goes only when it's sent or discarded,
 * and is put away for its owner when somebody signs out (`account-browser-data.ts`). Without storage it lives as long as the page.
 */
const PREFIX = "paperclip:float-question:";
const unstored = new Map<string, PendingSend<Kept>>();
/** The questions on their way from this tab, each with the moment its record was written. */
const sendingHere = new Map<string, number>();
/** Of the questions on their way here, those that another tab has meanwhile sent. */
const sentElsewhere = new Set<string>();
let tabs: BroadcastChannel | undefined;
/** The person's other tabs hear which question was sent: only its id, and only they can tell sent from discarded. */
function otherTabs() {
  if (tabs || typeof BroadcastChannel === "undefined") return tabs;
  tabs = new BroadcastChannel("paperclip:float-question-sent");
  tabs.onmessage = ({ data }) => { if (sendingHere.has(data)) sentElsewhere.add(data); };
  return tabs;
}

const NONE: readonly Question[] = [];
const seen = new Map<string, readonly Question[]>();
const listeners = new Set<() => void>();
const changed = () => { seen.clear(); for (const listener of listeners) listener(); };
const onStorage = (event: StorageEvent) => { if (event.key === null || event.key.startsWith(PREFIX)) changed(); };

export function subscribeToQuestions(listener: () => void) {
  if (!listeners.size) window.addEventListener("storage", onStorage);
  listeners.add(listener);
  seen.clear();
  return () => {
    listeners.delete(listener);
    if (!listeners.size) window.removeEventListener("storage", onStorage);
  };
}

const keyOf = (companyId: string, userId: string, id: string) => pendingSendKeyFor(`${PREFIX}${companyId}:${id}`, userId);
function storedKeys(): string[] {
  try { return Object.keys(localStorage); } catch { return []; }
}

/** The questions of this person in this organization that aren't sent, and the one on its way; the newest first. */
export function questionsOf(companyId: string | null, userId: string | null): readonly Question[] {
  if (!companyId || !userId) return NONE;
  const whose = `${companyId}:${userId}`;
  const known = seen.get(whose);
  if (known) return known;
  const keys = new Set([...storedKeys(), ...unstored.keys()].filter((key) => key.startsWith(`${PREFIX}${companyId}:`) && key.endsWith(`:${userId}`)));
  const list = [...keys]
    .flatMap((key) => unstored.get(key) ?? readPendingSend(key, isKept) ?? [])
    .sort((a, b) => b.createdAt - a.createdAt)
    .map(({ idempotencyKey: id, payload: { text, to, unsure } }): Question => ({ text, id, to, sending: sendingHere.has(id), unsure }));
  seen.set(whose, list);
  return list;
}

/** Kept before it's sent, so that nothing can take it away meanwhile but the person. */
export function beginQuestion(userId: string, question: Question) {
  otherTabs();
  sentElsewhere.delete(question.id);
  sendingHere.set(question.id, Date.now());
  write(userId, { ...question, sending: true });
}

/**
 * It couldn't be sent from here. While it was on its way the person may have sent or discarded it in another tab: then it's
 * settled, and a late answer doesn't bring it back.
 */
export function failQuestion(userId: string, question: Question): "kept" | "sent" | "discarded" {
  const { id, to } = question;
  const key = keyOf(to.companyId, userId, id);
  const begun = sendingHere.get(id);
  sendingHere.delete(id);
  const sent = sentElsewhere.delete(id);
  const record = unstored.get(key) ?? readPendingSend(key, isKept);
  // A record of another moment is another tab's, which is sending it now: what becomes of it is told there.
  if (record?.createdAt === begun) write(userId, { ...question, sending: false }); else changed();
  return record ? "kept" : sent ? "sent" : "discarded";
}

function write(userId: string, { text, id, to, sending, unsure }: Question) {
  const key = keyOf(to.companyId, userId, id);
  // Of the agent only what finds him again: the rest of him isn't the browser's to keep.
  const record = { idempotencyKey: id, createdAt: (sending && sendingHere.get(id)) || Date.now(), payload: { text, to: { id: to.id, companyId: to.companyId, name: to.name, urlKey: to.urlKey }, unsure: sending || unsure } };
  if (writePendingSend(key, record)) unstored.delete(key); else unstored.set(key, record);
  changed();
}

/** It was sent, or the person doesn't want it any more. */
export function dropQuestion(userId: string, { id, to }: Question, why: "sent" | "discarded") {
  const key = keyOf(to.companyId, userId, id);
  if (why === "sent") otherTabs()?.postMessage(id);
  sendingHere.delete(id);
  unstored.delete(key);
  clearPendingSend(key);
  changed();
}
