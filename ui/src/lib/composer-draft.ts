/**
 * Per-task composer draft persistence, shared by the chat composers.
 *
 * Ordinary task drafts use localStorage; agent chat drafts use tab-scoped
 * sessionStorage under the caller-provided key. All
 * access is guarded so disabled or full storage never throws into React.
 * Empty drafts remove the text key. Uploaded receipt metadata has a separate,
 * versioned task-keyed record; legacy text drafts remain plain strings.
 */

import { BROWSER_DATA_OWNER_KEY, SIGNED_OUT_OWNER, heldRecoveryOwner } from "./account-browser-data";

/** Debounce before a keystroke lands in browser storage. */
export const DRAFT_DEBOUNCE_MS = 800;

// Chat drafts and uncertain submissions belong to this browser tab. Sharing a
// submission fence across tabs prevents intentional concurrent conversation turns.
function draftStorage(draftKey: string): Storage {
  return draftKey.startsWith("paperclip:agent-chat-draft:") ? sessionStorage : localStorage;
}

/**
 * Another account's record that storage refused to park stays at its shared
 * key (`account-browser-data.ts`). Only its owner may read it; nobody else may
 * write over it (`mayWriteDraft` still sees the raw send fence).
 *
 * Every storage access here is guarded: when storage is denied (even reading
 * `localStorage` throws), nothing is held and the callers' own guarded reads
 * fall back as they did before this check.
 */
function heldElsewhere(storage: Storage, key: string, owner?: string): boolean {
  try {
    const holder = owner ?? heldRecoveryOwner(storage, key);
    const current = storage.getItem(BROWSER_DATA_OWNER_KEY);
    return holder !== null && current !== null && holder !== current;
  } catch { return false; }
}

/**
 * The browser-data owner (`BROWSER_DATA_OWNER_KEY` of the draft's storage
 * area) each draft was last read for in this tab: the editor's verified owner.
 * A delayed save or clear (debounce, unmount, page hide) writes only while
 * that account still owns the data. Once another tab or this one hands the
 * browser to another account, parking has removed the first account's send
 * fence, and its editor text must not land in the next account's shared draft.
 * The next read binds the draft to the new owner.
 */
const draftReadOwners = new Map<string, string | null>();

function storedDataOwner(draftKey: string): string | null {
  try { return draftStorage(draftKey).getItem(BROWSER_DATA_OWNER_KEY); } catch { return null; }
}

/** True when this tab last read `draftKey` for an account that no longer owns this browser's data. */
export function draftOwnerChangedSinceRead(draftKey: string): boolean {
  const owner = draftReadOwners.get(draftKey);
  if (owner === undefined || owner === null || owner === SIGNED_OUT_OWNER) return false;
  return storedDataOwner(draftKey) !== owner;
}

function draftHeldElsewhere(draftKey: string): boolean {
  let storage: Storage;
  try { storage = draftStorage(draftKey); } catch { return false; }
  if (heldElsewhere(storage, draftKey) || heldElsewhere(storage, `${draftKey}:submission:v1`)) return true;
  const owner = readDraftSubmission(draftKey)?.requestOwner;
  return owner !== undefined && owner !== "detached" && heldElsewhere(storage, draftKey, owner);
}

// A restored message (a Pi Stop hands back what the agent hadn't taken) must outlive a tab-scoped chat draft.
const restoredKey = (draftKey: string) => `${draftKey}:restored:v1`;
export function saveRestoredDraft(draftKey: string, value: string) {
  try { if (draftStorage(draftKey) !== localStorage) localStorage.setItem(restoredKey(draftKey), value); } catch { /* storage unavailable */ }
}

export interface RestoredCommentDraft {
  id: string;
  body: string;
}

// Custody is per message: a stale tab's whole-draft save/clear cannot touch it.
const stoppedPrefix = (draftKey: string) => `${draftKey}:stopped-comment:v1:`;
const stoppedKey = (draftKey: string, id: string) => `${stoppedPrefix(draftKey)}${encodeURIComponent(id)}`;
const includedKey = (draftKey: string) => `${draftKey}:included-stopped:v1`;
const stoppedOrderKey = (draftKey: string) => `${draftKey}:stopped-order:v1`;
const includedComments = new Map<string, string[]>();
// What the person had typed below the returned block when it was placed.
const typedBelow = new Map<string, string>();

function readStoppedOrder(draftKey: string): string[] {
  try {
    const ids: unknown = JSON.parse(localStorage.getItem(stoppedOrderKey(draftKey)) ?? "null");
    return Array.isArray(ids) ? [...new Set(ids.filter((id): id is string => typeof id === "string"))] : [];
  } catch { return []; }
}

// A later receipt may supply the full order, including IDs whose source comments
// were already deleted after a successful restore. It cannot introduce text.
function mergeStoppedOrder(existing: readonly string[], received: readonly string[]): string[] {
  const receivedIds = new Set(received);
  const first = existing.findIndex(id => receivedIds.has(id));
  return first < 0 ? [...existing, ...receivedIds]
    : [...existing.slice(0, first), ...receivedIds, ...existing.slice(first).filter(id => !receivedIds.has(id))];
}

/** True when this browser's box took the returned message (its durable per-message record). */
export function hasStoppedCommentDraft(draftKey: string, id: string): boolean {
  try { return readStoppedBody(draftKey, id) !== undefined; } catch { return false; }
}

/** True when this tab's own box holds the returned message: a Stop here put it in, or the draft was opened with it. */
export function boxHasStoppedComment(draftKey: string, id: string): boolean {
  return includedComments.get(draftKey)?.includes(id) === true;
}

function readStoppedRow(draftKey: string, id: string): { body: string; inThread: boolean } | undefined {
  if (heldElsewhere(localStorage, stoppedKey(draftKey, id))) return undefined;
  const row = JSON.parse(localStorage.getItem(stoppedKey(draftKey, id)) ?? "null");
  return row?.id === id && typeof row.body === "string" ? { body: row.body, inThread: row.inThread === true } : undefined;
}

const readStoppedBody = (draftKey: string, id: string) => readStoppedRow(draftKey, id)?.body;

/** `inThread`: the server still has the message, so a tab that leaves it out of its box shows it in the thread.
 * Without it this copy is the only one, and every tab's draft takes it in. */
const stoppedRow = (id: string, body: string, inThread: boolean) => JSON.stringify({ id, body, ...(inThread ? { inThread } : {}) });

/** The server no longer has these messages: a send that fails now leaves their copies here as the only ones. */
export function keepOnlyStoppedCopies(draftKey: string, ids: readonly string[]) {
  for (const id of ids) {
    try {
      const body = readStoppedBody(draftKey, id);
      if (body !== undefined) localStorage.setItem(stoppedKey(draftKey, id), stoppedRow(id, body, false));
    } catch { /* The copy itself is still there. */ }
  }
}

// The drafts this page has read. Only the first read takes in a message that another tab's box has and the thread
// shows, and only into a box with nothing of the person's own: never while they may be writing in it.
const openedDrafts = new Set<string>();

function hasOwnWords(draftKey: string, text: string, returned: readonly string[], pending: ComposerDraftSubmission | null): boolean {
  return loadDraftAttachments(draftKey).some(file => !pending?.submittedAttachmentIds?.includes(file.attachmentId)) ||
    (text.trim() !== "" && text.trim() !== returned.map(id => readStoppedBody(draftKey, id) ?? "").join("\n\n").trim());
}

/** Place returns by what the box holds when they arrive. Earlier returns still
 * whole at the top keep the sent order. If they were edited but the text typed
 * below them is intact, new returns go between the two; otherwise above everything.
 * `at` is where in the old body the new returns went, for the editor's caret. */
function mergeStoppedDraft(draftKey: string, body: string, existing: string[], order: string[], added: ReadonlyMap<string, string>, typed: string, offset = 0): { body: string; typed: string; at?: number } {
  if (order.length === existing.length && order.every((id, i) => id === existing[i])) return { body, typed };
  const copy = (id: string) => added.get(id) ?? readStoppedBody(draftKey, id) ?? "";
  const fresh = (ids: string[]) => ids.filter(id => !existing.includes(id)).map(copy).filter(Boolean).join("\n\n");
  const rest = body.slice(offset), block = existing.map(copy).join("\n\n");
  const whole = existing.length > 0 && existing.every(copy) && (rest === block || rest.startsWith(`${block}\n`));
  const edited = !whole && existing.length > 0 && typed.trim() && rest.endsWith(`\n${typed}`)
    ? rest.slice(0, -typed.length).replace(/\n{1,2}$/, "") : "";
  if (edited.trim()) {
    const first = Math.max(0, order.findIndex(id => existing.includes(id)));
    const later = fresh(order.slice(first));
    const next = [fresh(order.slice(0, first)), edited, later, typed];
    return { body: body.slice(0, offset) + next.filter(Boolean).join("\n\n"), typed, at: offset + (later ? edited.length : 0) };
  }
  const top = whole ? order.map(copy).filter(Boolean).join("\n\n") : fresh(order);
  const below = whole ? rest.slice(block.length).replace(/^\n{1,2}/, "") : rest;
  // One run of new returns among intact earlier ones goes after the earlier ones above it.
  const isNew = order.map(id => !existing.includes(id)), first = isNew.indexOf(true);
  const run = first >= 0 && isNew.slice(first, isNew.lastIndexOf(true) + 1).every(Boolean);
  const at = !whole ? offset : run ? offset + order.slice(0, first).map(copy).filter(Boolean).join("\n\n").length : undefined;
  return { body: body.slice(0, offset) + [top, below].filter(Boolean).join("\n\n"), typed: below, ...(at === undefined ? {} : { at }) };
}

function saveIncludedComments(draftKey: string, body: string, ids = includedComments.get(draftKey) ?? [], typed = typedBelow.get(draftKey) ?? "") {
  // Keep the typed text only while it still ends a draft with returns: never a discarded or sent copy.
  if (!ids.length || !body.endsWith(typed)) typed = "";
  typedBelow.set(draftKey, typed);
  draftStorage(draftKey).setItem(includedKey(draftKey), JSON.stringify(typed ? { body, ids, typed } : { body, ids }));
}

/** Only an explicit discard or a confirmed send can release these IDs. Returns them. */
export function discardStoppedCommentDrafts(draftKey: string, ids = includedComments.get(draftKey) ?? []): readonly string[] {
  for (const id of ids) {
    try { localStorage.removeItem(stoppedKey(draftKey, id)); } catch { /* Retain on failure. */ }
  }
  includedComments.set(draftKey, (includedComments.get(draftKey) ?? []).filter(id => !ids.includes(id)));
  try {
    const remaining = readStoppedOrder(draftKey).filter(id => localStorage.getItem(stoppedKey(draftKey, id)) !== null);
    if (remaining.length) localStorage.setItem(stoppedOrderKey(draftKey), JSON.stringify(remaining));
    else localStorage.removeItem(stoppedOrderKey(draftKey));
  } catch { /* The receipt copies are independent of their order hint. */ }
  return ids;
}

export function retireResubmittedDrafts(draftKey: string, body: string, resent: ReadonlySet<string>): string | null {
  const included = includedComments.get(draftKey) ?? [];
  const retired = included.filter(id => resent.has(id));
  if (!retired.length) return null;
  try {
    const storage = draftStorage(draftKey);
    if (storage.getItem(`${draftKey}:submission:v1`) !== null) return null;
    const copies = included.map(id => readStoppedBody(draftKey, id));
    if (copies.some(text => !text)) return null;
    const block = copies.join("\n\n");
    if (body !== block && !body.startsWith(`${block}\n\n`)) return null;
    const rest = body.slice(block.length + 2);
    const keep = included.filter(id => !resent.has(id));
    const next = [...copies.filter((_, i) => !resent.has(included[i]!)), rest].filter(Boolean).join("\n\n");
    storage.setItem(draftKey, next);
    saveIncludedComments(draftKey, next, keep, rest);
    discardStoppedCommentDrafts(draftKey, retired);
    return next;
  } catch {
    return null;
  }
}

/** Only this positive receipt says that the box has a returned comment, so that the thread may leave it out. */
export function restoreStoppedCommentDrafts(
  draftKey: string,
  body: string,
  comments: readonly RestoredCommentDraft[],
  orderedIds: readonly string[] = comments.map(comment => comment.id),
  inThread = false,
): { body: string; commentIds: string[]; insertedAt?: number } | null {
  try {
    // Do not replace a send whose delivery is still uncertain. Read directly so
    // unavailable storage cannot masquerade as an absent submission fence.
    if (draftStorage(draftKey).getItem(`${draftKey}:submission:v1`) !== null) return null;
    if (comments.some(comment => !comment.id || !comment.body)) return null;
    const included = includedComments.get(draftKey) ?? [];
    const added = new Map<string, string>();
    for (const comment of comments) {
      const key = stoppedKey(draftKey, comment.id);
      const value = stoppedRow(comment.id, comment.body, inThread);
      if (localStorage.getItem(key) !== null && readStoppedBody(draftKey, comment.id) !== comment.body) return null;
      localStorage.setItem(key, value);
      if (localStorage.getItem(key) !== value) return null;
      added.set(comment.id, comment.body);
    }
    // The full receipt also orders copies already acknowledged by another tab.
    const durable = [...new Set([...orderedIds, ...added.keys()])].filter(id => {
      const text = added.get(id) ?? readStoppedBody(draftKey, id);
      if (!text) return false;
      added.set(id, text);
      return true;
    });
    const order = mergeStoppedOrder(readStoppedOrder(draftKey), durable);
    const storedOrder = JSON.stringify(order);
    localStorage.setItem(stoppedOrderKey(draftKey), storedOrder);
    if (localStorage.getItem(stoppedOrderKey(draftKey)) !== storedOrder) return null;
    const ids = mergeStoppedOrder(included, durable);
    const { body: next, typed, at } = mergeStoppedDraft(draftKey, body, included, ids, added, typedBelow.get(draftKey) ?? "");
    draftStorage(draftKey).setItem(draftKey, next);
    saveIncludedComments(draftKey, next, ids, typed);
    includedComments.set(draftKey, ids);
    return { body: next, commentIds: comments.map((comment) => comment.id), ...(at === undefined ? {} : { insertedAt: at }) };
  } catch {
    // No acknowledgment on ANY storage failure. The source stays in the thread.
    return null;
  }
}

/** Two texts for one box, the older one above. A blank one leaves no empty lines. */
export function textAbove(older: string, newer: string): string {
  return !newer.trim() ? older : !older.trim() ? newer : `${older}\n\n${newer}`;
}

export function loadDraft(draftKey: string): string {
  return loadDraftIfAvailable(draftKey) ?? "";
}

/** Distinguish an empty stored draft from unavailable browser storage. */
export function loadDraftIfAvailable(draftKey: string): string | null {
  draftReadOwners.set(draftKey, storedDataOwner(draftKey));
  if (draftHeldElsewhere(draftKey)) return "";
  let body: string | null = null;
  try { body = draftStorage(draftKey).getItem(draftKey); } catch { /* Try durable recovery independently. */ }
  if (body === null) {
    try { body = heldElsewhere(localStorage, restoredKey(draftKey)) ? "" : localStorage.getItem(restoredKey(draftKey)) ?? ""; } catch { /* Do not mask a usable session draft. */ }
  }
  const pending = loadDraftSubmission(draftKey);
  let included: string[] = [], typed = "";
  try {
    const snapshot = JSON.parse(draftStorage(draftKey).getItem(includedKey(draftKey)) ?? "null");
    if (snapshot?.body === body && Array.isArray(snapshot.ids) && snapshot.ids.every((id: unknown) => typeof id === "string")) {
      included = snapshot.ids;
      if (typeof snapshot.typed === "string") typed = snapshot.typed;
    }
  } catch { /* Missing identity hints may duplicate, never discard text. */ }
  const submitted = new Set(pending?.stoppedCommentIds ?? []);
  const offset = pending?.nextDraftOffset;
  // With no known next draft, leave the copies parked until confirmation clears
  // the send fence. Otherwise insert only into the suffix that confirmation keeps.
  if (!pending || (offset !== undefined && offset < (body?.length ?? 0))) {
    try {
      const existing = included.filter(id => !submitted.has(id));
      const ids = new Set(existing);
      const added = new Map<string, string>();
      const prefix = stoppedPrefix(draftKey);
      const takesFromThread = !openedDrafts.has(draftKey) && !hasOwnWords(draftKey, (body ?? "").slice(offset), existing, pending);
      openedDrafts.add(draftKey);
      for (let i = 0; i < localStorage.length; i++) {
        const key = localStorage.key(i);
        if (!key?.startsWith(prefix)) continue;
        const id = decodeURIComponent(key.slice(prefix.length));
        if (submitted.has(id) || ids.has(id) || key !== stoppedKey(draftKey, id)) continue;
        const row = readStoppedRow(draftKey, id);
        if (row?.body && (takesFromThread || !row.inThread)) added.set(id, row.body);
      }
      const received = readStoppedOrder(draftKey).filter(id => ids.has(id) || added.has(id));
      const order = mergeStoppedOrder([...ids], [...new Set([...received, ...added.keys()])]);
      if (order.length) {
        ({ body, typed } = mergeStoppedDraft(draftKey, body ?? "", existing, order, added, typed, offset));
        included = [...included.filter(id => submitted.has(id)), ...order];
      }
    } catch { /* Receipt failure must not block the ordinary draft. */ }
  }
  includedComments.set(draftKey, included);
  typedBelow.set(draftKey, typed);
  if (body !== null) {
    try {
      draftStorage(draftKey).setItem(draftKey, body);
      saveIncludedComments(draftKey, body);
    } catch { /* The per-message copies remain recoverable. */ }
  }
  return body;
}

/** A conflicting tab keeps its own recoverable buffer without replacing the
 * shared draft or acquiring another tab's pending receipt. */
export function loadDraftRecoveryKey(draftKey: string): string | null {
  const key = `paperclip:agent-chat-draft:recovered:${draftKey}`;
  try {
    return sessionStorage.getItem(`${key}:recovery:v1`) === draftKey ? key : null;
  } catch { return null; }
}

export function preserveDraftInTab(draftKey: string, body: string, attachments: unknown): { key: string; persisted: boolean } {
  const key = `paperclip:agent-chat-draft:recovered:${draftKey}`;
  try {
    sessionStorage.setItem(key, body);
    sessionStorage.setItem(`${key}:attachments:v1`, JSON.stringify({ version: 1, draftKey: key, attachments: draftAttachments(attachments) }));
    sessionStorage.setItem(`${key}:recovery:v1`, draftKey);
    return { key, persisted: true };
  } catch {
    return { key, persisted: false };
  }
}

function syncDraftRecoveryMarker(draftKey: string) {
  const prefix = "paperclip:agent-chat-draft:recovered:";
  if (!draftKey.startsWith(prefix)) return;
  const marker = `${draftKey}:recovery:v1`;
  if (loadDraft(draftKey).trim() || loadDraftAttachments(draftKey).length || loadDraftSubmission(draftKey)) {
    sessionStorage.setItem(marker, draftKey.slice(prefix.length));
  } else {
    sessionStorage.removeItem(marker);
  }
}

function mayWriteDraft(draftKey: string, attemptId?: string) {
  const pending = readDraftSubmission(draftKey);
  return !pending || pending.attemptId === attemptId;
}

export function saveDraft(draftKey: string, value: string, attemptId?: string) {
  try {
    if (draftOwnerChangedSinceRead(draftKey) || !mayWriteDraft(draftKey, attemptId)) return;
    if (value.trim()) {
      draftStorage(draftKey).setItem(draftKey, value);
      saveIncludedComments(draftKey, value);
      if (localStorage.getItem(restoredKey(draftKey)) !== null) localStorage.setItem(restoredKey(draftKey), value);
    } else {
      draftStorage(draftKey).removeItem(draftKey);
      localStorage.removeItem(restoredKey(draftKey));
      draftStorage(draftKey).removeItem(includedKey(draftKey));
    }
    syncDraftRecoveryMarker(draftKey);
  } catch {
    // Ignore browser storage failures.
  }
}

export function clearDraft(draftKey: string, attemptId?: string) {
  try {
    if (draftOwnerChangedSinceRead(draftKey) || !mayWriteDraft(draftKey, attemptId)) return;
    draftStorage(draftKey).removeItem(draftKey);
    draftStorage(draftKey).removeItem(`${draftKey}:attachments:v1`);
    draftStorage(draftKey).removeItem(`${draftKey}:submission:v1`);
    localStorage.removeItem(restoredKey(draftKey));
    draftStorage(draftKey).removeItem(includedKey(draftKey));
    syncDraftRecoveryMarker(draftKey);
  } catch {
    // Ignore browser storage failures.
  }
}

export type ChatSendMode = "steer" | "queue" | "interrupt";
export type ChatSendDelivery = { mode: ChatSendMode; runId: string;
  /**
   * The server receives this mode: the person picked it (menu or shortcut) and it differs from what the server would do
   * anyway. A plain Send leaves it unset so the server applies the agent's own default. Requests saved before this
   * field fall back to sending Queue and Interrupt only.
   */
  posted?: boolean };

/** Whether a send's delivery choice goes to the server (see ChatSendDelivery.posted). */
export function postedChatDelivery(delivery: ChatSendDelivery | undefined): { mode: ChatSendMode; runId: string } | undefined {
  return delivery && (delivery.posted ?? delivery.mode !== "steer") ? { mode: delivery.mode, runId: delivery.runId } : undefined;
}

/**
 * The exact comment request, kept so a send that failed transiently or lost
 * its receipt can be resent with the same `attemptId`. The server dedupes by
 * that ID and rejects it for different content, so the body must be the one
 * originally sent, not the editor text.
 */
export interface ComposerSendRequest {
  body: string;
  reopen?: boolean;
  reassignment?: { assigneeAgentId: string | null; assigneeUserId: string | null };
  attachmentIds?: string[];
  /** Composer run settings, passed back unchanged. */
  runSettings?: Record<string, unknown>;
  /** A structured native command ("swarm"), resent unchanged so a retry stays a swarm request. */
  nativeCommand?: "swarm";
  /** Preserve explicit choices across retries; Steer only controls local presentation. */
  chatDelivery?: ChatSendDelivery;
}

export interface ComposerDraftSubmission {
  attemptId: string;
  reviewed: boolean;
  /** Start of text typed after the submitted body in a restored uncertain draft. */
  nextDraftOffset?: number;
  submittedAttachmentIds?: string[];
  /** Returned copies included in this send, never another tab's later Stop. */
  stoppedCommentIds?: string[];
  /** Present when the send can be replayed; older records have none. */
  request?: ComposerSendRequest;
  /** The account that made `request`; only that account may replay it (see `useDraftOwner`). */
  requestOwner?: string;
}

/** The retained request, only for the account that made it: another account in this browser never replays it. */
export function replayableRequest(
  submission: ComposerDraftSubmission | null | undefined,
  owner: string | undefined,
): ComposerSendRequest | undefined {
  const request = submission?.request;
  if (owner === undefined || submission?.requestOwner !== owner || !request) return undefined;
  if (request.reassignment !== undefined || request.runSettings !== undefined || request.reopen === true) return undefined;
  return request;
}

function isNullableString(value: unknown): value is string | null {
  return value === null || (typeof value === "string" && value.length <= 128);
}

export function isComposerSendRequest(value: unknown): value is ComposerSendRequest {
  if (!value || typeof value !== "object" || Array.isArray(value)) return false;
  const row = value as Record<string, unknown>;
  if (!Object.keys(row).every((key) => ["body", "reopen", "reassignment", "attachmentIds", "runSettings", "nativeCommand", "chatDelivery"].includes(key))) return false;
  if (row.chatDelivery !== undefined) {
    const delivery = row.chatDelivery as Partial<ChatSendDelivery> | null;
    if (!delivery || typeof delivery.runId !== "string" || !["steer", "queue", "interrupt"].some(mode => mode === delivery.mode)
      || (delivery.posted !== undefined && typeof delivery.posted !== "boolean")) return false;
  }
  if (typeof row.body !== "string") return false;
  if (row.nativeCommand !== undefined && row.nativeCommand !== "swarm") return false;
  if (row.reopen !== undefined && typeof row.reopen !== "boolean") return false;
  if (row.reassignment !== undefined) {
    const reassignment = row.reassignment as Record<string, unknown> | null;
    if (
      !reassignment || typeof reassignment !== "object" || Array.isArray(reassignment) ||
      !isNullableString(reassignment.assigneeAgentId) || !isNullableString(reassignment.assigneeUserId)
    ) return false;
  }
  if (
    row.attachmentIds !== undefined &&
    (!Array.isArray(row.attachmentIds) || row.attachmentIds.length > 256 ||
      !row.attachmentIds.every((id) => typeof id === "string" && id.length <= 128))
  ) return false;
  if (
    row.runSettings !== undefined &&
    (!row.runSettings || typeof row.runSettings !== "object" || Array.isArray(row.runSettings))
  ) return false;
  return true;
}

/** Retained client request ID. It is not delivery proof until a matching
 * server receipt is observed; use the same ID for submission and reconciliation. */
export function loadDraftSubmission(
  draftKey: string,
  keepEmptyStopped = false,
): ComposerDraftSubmission | null {
  return draftHeldElsewhere(draftKey) ? null : readDraftSubmission(draftKey, keepEmptyStopped);
}

function readDraftSubmission(
  draftKey: string,
  keepEmptyStopped = false,
): ComposerDraftSubmission | null {
  try {
    const raw = draftStorage(draftKey).getItem(`${draftKey}:submission:v1`);
    if (!raw) return null;
    const record = JSON.parse(raw);
    return record?.version === 1 &&
      record.draftKey === draftKey &&
      Object.keys(record).every((key) => ["version", "draftKey", "attemptId", "reviewed", "nextDraftOffset", "submittedAttachmentIds", "stoppedCommentIds", "request", "requestOwner"].includes(key)) &&
      typeof record.attemptId === "string" &&
      /^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(record.attemptId) &&
      typeof record.reviewed === "boolean" &&
      (record.nextDraftOffset === undefined || (Number.isSafeInteger(record.nextDraftOffset) && record.nextDraftOffset >= 0)) &&
      (record.submittedAttachmentIds === undefined || (Array.isArray(record.submittedAttachmentIds) && record.submittedAttachmentIds.length <= 256 && record.submittedAttachmentIds.every((id: unknown) => typeof id === "string" && id.length <= 128))) &&
      (record.stoppedCommentIds === undefined || (Array.isArray(record.stoppedCommentIds) && record.stoppedCommentIds.every((id: unknown) => typeof id === "string"))) &&
      (record.request === undefined || isComposerSendRequest(record.request)) &&
      (record.requestOwner === undefined || (typeof record.requestOwner === "string" && record.requestOwner.length <= 256))
      ? { attemptId: record.attemptId, reviewed: record.reviewed,
          ...(record.nextDraftOffset !== undefined ? { nextDraftOffset: record.nextDraftOffset } : {}),
          ...(record.submittedAttachmentIds !== undefined ? { submittedAttachmentIds: record.submittedAttachmentIds } : {}),
          ...(record.stoppedCommentIds !== undefined && (keepEmptyStopped || record.stoppedCommentIds.length) ? { stoppedCommentIds: record.stoppedCommentIds } : {}),
          ...(record.request !== undefined ? { request: record.request } : {}),
          ...(record.requestOwner !== undefined ? { requestOwner: record.requestOwner } : {}),
        }
      : null;
  } catch {
    return null;
  }
}

export function saveDraftSubmission(
  draftKey: string,
  submission: ComposerDraftSubmission,
) {
  try {
    // An old completion/review must not replace a different retained intent.
    // This is a local guard, not cross-tab atomicity or server idempotency.
    if (!mayWriteDraft(draftKey, submission.attemptId)) return;
    draftStorage(draftKey).setItem(
      `${draftKey}:submission:v1`,
      JSON.stringify({ version: 1, draftKey, ...submission,
        stoppedCommentIds: submission.stoppedCommentIds ?? loadDraftSubmission(draftKey, true)?.stoppedCommentIds ?? includedComments.get(draftKey) ?? [],
      }),
    );
    syncDraftRecoveryMarker(draftKey);
  } catch {
    /* The composer also retains the fence in memory. */
  }
}

export function clearDraftSubmission(draftKey: string, attemptId: string) {
  try {
    if (loadDraftSubmission(draftKey)?.attemptId === attemptId) {
      draftStorage(draftKey).removeItem(`${draftKey}:submission:v1`);
      syncDraftRecoveryMarker(draftKey);
    }
  } catch {
    /* Disabled browser storage is supported in memory. */
  }
}

/** A late response can settle only its own retained intent, never a newer draft. */
export function settleDraftSubmission(draftKey: string, attemptId: string, nextDraft?: string): boolean {
  const submission = loadDraftSubmission(draftKey);
  if (submission?.attemptId !== attemptId) return false;
  const body = nextDraft ?? (submission.nextDraftOffset === undefined
    ? "" : loadDraft(draftKey).slice(submission.nextDraftOffset));
  const nextAttachments = submission.submittedAttachmentIds === undefined ? []
    : loadDraftAttachments(draftKey).filter(item => !submission.submittedAttachmentIds!.includes(item.attachmentId));
  // Replace the retained text in place. If quota rejects the write, the old
  // draft (including its suffix) and its submission fence remain intact.
  try {
    const storage = draftStorage(draftKey);
    if (body) storage.setItem(draftKey, body);
    else storage.removeItem(draftKey);
    storage.removeItem(`${draftKey}:submission:v1`);
  } catch { return false; }
  discardStoppedCommentDrafts(draftKey, submission.stoppedCommentIds ?? []);
  try {
    localStorage.removeItem(restoredKey(draftKey));
    saveIncludedComments(draftKey, body);
  } catch { /* The next draft is already saved. */ }
  saveDraftAttachments(draftKey, nextAttachments);
  return true;
}

export interface ComposerDraftAttachment {
  attachmentId: string;
  name: string;
  size?: number;
  inline: boolean;
  contentType?: string;
  contentPath: string;
}

const MAX_DRAFT_ATTACHMENTS = 20;

function draftAttachments(value: unknown): ComposerDraftAttachment[] {
  if (!Array.isArray(value) || value.length > MAX_DRAFT_ATTACHMENTS) return [];
  const seen = new Set<string>();
  const result: ComposerDraftAttachment[] = [];
  for (const item of value) {
    if (!item || typeof item !== "object" || Array.isArray(item)) continue;
    const row = item as Record<string, unknown>;
    if (row.status !== undefined && row.status !== "attached") continue;
    if (
      typeof row.attachmentId !== "string" ||
      !/^[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}$/i.test(
        row.attachmentId,
      ) ||
      seen.has(row.attachmentId)
    )
      continue;
    if (
      typeof row.name !== "string" ||
      row.name.length === 0 ||
      row.name.length > 512 ||
      typeof row.inline !== "boolean"
    )
      continue;
    if (row.contentPath !== `/api/attachments/${row.attachmentId}/content`)
      continue;
    if (
      row.size !== undefined &&
      (typeof row.size !== "number" ||
        !Number.isSafeInteger(row.size) ||
        row.size < 0)
    )
      continue;
    seen.add(row.attachmentId);
    result.push({
      attachmentId: row.attachmentId,
      name: row.name,
      inline: row.inline,
      contentPath: row.contentPath,
      ...(typeof row.contentType === "string" ? { contentType: row.contentType } : {}),
      ...(row.size === undefined ? {} : { size: row.size as number }),
    });
  }
  return result;
}

/** Selection hints only. The server still rechecks task/company ownership and
 * atomically binds the receipt; stored text or metadata never grants access. */
export function loadDraftAttachments(
  draftKey: string,
): ComposerDraftAttachment[] {
  try {
    if (draftHeldElsewhere(draftKey)) return [];
    const raw = draftStorage(draftKey).getItem(`${draftKey}:attachments:v1`);
    if (!raw || raw.length > 32_768) return [];
    const value: unknown = JSON.parse(raw);
    if (!value || typeof value !== "object" || Array.isArray(value)) return [];
    const record = value as Record<string, unknown>;
    return record.version === 1 && record.draftKey === draftKey
      ? draftAttachments(record.attachments)
      : [];
  } catch {
    return [];
  }
}

export function saveDraftAttachments(draftKey: string, attachments: unknown, attemptId?: string) {
  try {
    // Only the owning pending request may persist newly uploaded receipts.
    // Generic effects and stale composer cleanups must not rewrite its snapshot.
    if (!mayWriteDraft(draftKey, attemptId)) return;
    const selected = draftAttachments(attachments);
    if (selected.length)
      draftStorage(draftKey).setItem(
        `${draftKey}:attachments:v1`,
        JSON.stringify({ version: 1, draftKey, attachments: selected }),
      );
    else draftStorage(draftKey).removeItem(`${draftKey}:attachments:v1`);
    syncDraftRecoveryMarker(draftKey);
  } catch {
    /* Disabled/full browser storage must not break the composer. */
  }
}

const DRAFT_UPLOAD_FINISHED = "paperclip:draft-upload-finished";

/** Fork: an upload can end after the person left the page it was started on. Its file still belongs to the draft they left:
 * it is saved there, and a composer that shows this draft again by then takes it in. */
export function addFinishedDraftUpload(draftKey: string, attachment: ComposerDraftAttachment, attemptId?: string) {
  if (draftOwnerChangedSinceRead(draftKey)) return;
  const saved = loadDraftAttachments(draftKey);
  if (saved.length >= MAX_DRAFT_ATTACHMENTS) return;
  if (!saved.some(item => item.attachmentId === attachment.attachmentId)) saveDraftAttachments(draftKey, [...saved, attachment], attemptId);
  window.dispatchEvent(new CustomEvent(DRAFT_UPLOAD_FINISHED, { detail: { draftKey, attachment } }));
}

export function onFinishedDraftUpload(draftKey: string, take: (attachment: ComposerDraftAttachment) => void) {
  const listen = (event: Event) => {
    const detail = (event as CustomEvent<{ draftKey: string; attachment: ComposerDraftAttachment }>).detail;
    if (detail.draftKey === draftKey) take(detail.attachment);
  };
  window.addEventListener(DRAFT_UPLOAD_FINISHED, listen);
  return () => window.removeEventListener(DRAFT_UPLOAD_FINISHED, listen);
}

export function loadStructuredDraft<T>(draftKey: string, fallback: T): T {
  try {
    const value = draftStorage(draftKey).getItem(draftKey);
    return value ? (JSON.parse(value) as T) : fallback;
  } catch {
    return fallback;
  }
}

export function saveStructuredDraft(draftKey: string, value: unknown) {
  try {
    draftStorage(draftKey).setItem(draftKey, JSON.stringify(value));
    return true;
  } catch {
    return false;
  }
}
