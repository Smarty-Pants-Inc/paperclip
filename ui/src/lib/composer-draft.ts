/**
 * Per-task composer draft persistence, shared by the chat composers.
 *
 * Ordinary task drafts use localStorage; agent chat drafts use tab-scoped
 * sessionStorage under the caller-provided key. All
 * access is guarded so disabled or full storage never throws into React.
 * Empty drafts remove the text key. Uploaded receipt metadata has a separate,
 * versioned task-keyed record; legacy text drafts remain plain strings.
 */

/** Debounce before a keystroke lands in browser storage. */
export const DRAFT_DEBOUNCE_MS = 800;

// Chat drafts and uncertain submissions belong to this browser tab. Sharing a
// submission fence across tabs prevents intentional concurrent conversation turns.
function draftStorage(draftKey: string): Storage {
  return draftKey.startsWith("paperclip:agent-chat-draft:") ? sessionStorage : localStorage;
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
// Old snapshots can identify included IDs without locating them in the draft.
type ReturnedRange = [start: number, end: number];
interface IncludedComment { id: string; range: ReturnedRange | null }
const includedComments = new Map<string, IncludedComment[]>();

export function trackStoppedDraftEdit(draftKey: string, before: string, after: string, wholeBoxPaste = false) {
  const included = includedComments.get(draftKey);
  if (!included?.length) return;
  if (wholeBoxPaste) {
    // The editor verified the selection before paste. Release placement, not custody.
    includedComments.set(draftKey, included.map(({ id }) => ({ id, range: null })));
    return;
  }
  if (before === after) return;
  let start = 0, oldEnd = before.length, newEnd = after.length;
  while (start < oldEnd && start < newEnd && before[start] === after[start]) start++;
  while (oldEnd > start && newEnd > start && before[oldEnd - 1] === after[newEnd - 1]) {
    oldEnd--;
    newEnd--;
  }
  // Same-line typing at a return's right edge stays with that line. A newline
  // and anything typed after it stay outside the return.
  const edge = start === oldEnd && before[start - 1] !== "\n" &&
    included.some(({ range }) => range && range[0] < start && range[1] === start)
    ? start + after.slice(start, newEnd).split("\n", 1)[0].length : start;
  const move = (point: number) => point < start ? point : point === start ? edge
    : point >= oldEnd ? point + newEnd - oldEnd : newEnd;
  // If the edit consumes a whole return, the replacement is typed text.
  // Keep the ID so the durable copy does not reappear on reload.
  includedComments.set(draftKey, included.map(({ id, range }) => ({ id,
    range: range && !(start < oldEnd && start <= range[0] && oldEnd >= range[1])
      ? [move(range[0]), move(range[1])] : null,
  })));
}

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

function readStoppedBody(draftKey: string, id: string): string | undefined {
  const row = JSON.parse(localStorage.getItem(stoppedKey(draftKey, id)) ?? "null");
  return row?.id === id && typeof row.body === "string" ? row.body : undefined;
}

/** Older builds wrote IDs but no offsets, and could append returns under typed text. */
function recoverLegacyStoppedRanges(draftKey: string, body: string, ids: string[]) {
  const copies = ids.map(id => readStoppedBody(draftKey, id));
  if (!copies.length || copies.some(copy => !copy)) return null;
  const block = copies.join("\n\n");
  const atStart = body === block || body.startsWith(`${block}\n`);
  if (!atStart && !body.endsWith(`\n\n${block}`)) return null;
  // Only reattach one exact, line-bounded block of durable copies. Do not
  // guess where edited, missing, or duplicate text belongs.
  const bounded = `\n${body}\n`;
  const needle = `\n${block}\n`;
  if (bounded.indexOf(needle) !== bounded.lastIndexOf(needle)) return null;
  let cursor = 0;
  const included = ids.map((id, i): IncludedComment => {
    const start = cursor;
    const end = start + copies[i]!.length;
    cursor = end + 2;
    return { id, range: [start, end] };
  });
  return { body: atStart ? body : `${block}\n\n${body.slice(0, -block.length - 2)}`, included };
}

function mergeStoppedDraft(body: string, existing: IncludedComment[], order: string[], added: ReadonlyMap<string, string>, offset = 0) {
  if (order.length === existing.length && order.every((id, i) => id === existing[i].id)) return { body, included: existing };
  const texts = new Map<string, string | null>();
  let cursor = offset, hasRange = false;
  const withoutSeparator = (text: string) => text.replace(/^\n{1,2}/, "");
  for (const { id, range } of existing) {
    if (!range || range[0] < cursor) { texts.set(id, null); continue; }
    const [start, end] = range;
    texts.set(id, withoutSeparator(body.slice(cursor, start)) + body.slice(start, end));
    cursor = end;
    hasRange = true;
  }
  const suffix = hasRange ? withoutSeparator(body.slice(cursor)) : body.slice(cursor);
  let block = "";
  const included = order.map((id): IncludedComment => {
    const text = texts.has(id) ? texts.get(id)! : added.get(id)!;
    if (text === null) return { id, range: null };
    if (block && text) block += "\n\n";
    const start = offset + block.length;
    block += text;
    return { id, range: [start, offset + block.length] };
  });
  return { body: body.slice(0, offset) + [block, suffix].filter(Boolean).join("\n\n"), included };
}

function saveIncludedComments(draftKey: string, body: string, included = includedComments.get(draftKey) ?? []) {
  draftStorage(draftKey).setItem(includedKey(draftKey), JSON.stringify({ body,
    ids: included.map(({ id }) => id), ranges: included.map(({ range }) => range),
  }));
}

/** Only an explicit discard or a confirmed send can release these IDs. */
export function discardStoppedCommentDrafts(draftKey: string, ids = (includedComments.get(draftKey) ?? []).map(({ id }) => id)) {
  for (const id of ids) {
    try { localStorage.removeItem(stoppedKey(draftKey, id)); } catch { /* Retain on failure. */ }
  }
  includedComments.set(draftKey, (includedComments.get(draftKey) ?? []).filter(({ id }) => !ids.includes(id)));
  try {
    const remaining = readStoppedOrder(draftKey).filter(id => localStorage.getItem(stoppedKey(draftKey, id)) !== null);
    if (remaining.length) localStorage.setItem(stoppedOrderKey(draftKey), JSON.stringify(remaining));
    else localStorage.removeItem(stoppedOrderKey(draftKey));
  } catch { /* The receipt copies are independent of their order hint. */ }
}

/** Only this positive receipt permits a returned comment to leave the server. */
export function restoreStoppedCommentDrafts(
  draftKey: string,
  body: string,
  comments: readonly RestoredCommentDraft[],
  orderedIds: readonly string[] = comments.map(comment => comment.id),
): { body: string; commentIds: string[] } | null {
  try {
    // Do not replace a send whose delivery is still uncertain. Read directly so
    // unavailable storage cannot masquerade as an absent submission fence.
    if (draftStorage(draftKey).getItem(`${draftKey}:submission:v1`) !== null) return null;
    if (comments.some(comment => !comment.id || !comment.body)) return null;
    const included = includedComments.get(draftKey) ?? [];
    const includedIds = included.map(({ id }) => id);
    const added = new Map<string, string>();
    for (const comment of comments) {
      const key = stoppedKey(draftKey, comment.id);
      const value = JSON.stringify({ id: comment.id, body: comment.body });
      const previous = localStorage.getItem(key);
      if (previous !== null && previous !== value) return null;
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
    const next = mergeStoppedDraft(body, included, mergeStoppedOrder(includedIds, durable), added);
    draftStorage(draftKey).setItem(draftKey, next.body);
    saveIncludedComments(draftKey, next.body, next.included);
    includedComments.set(draftKey, next.included);
    return { body: next.body, commentIds: comments.map((comment) => comment.id) };
  } catch {
    // No acknowledgment on ANY storage failure. The source stays in the thread.
    return null;
  }
}

export function loadDraft(draftKey: string): string {
  return loadDraftIfAvailable(draftKey) ?? "";
}

/** Distinguish an empty stored draft from unavailable browser storage. */
export function loadDraftIfAvailable(draftKey: string): string | null {
  let body: string | null = null;
  try { body = draftStorage(draftKey).getItem(draftKey); } catch { /* Try durable recovery independently. */ }
  if (body === null) {
    try { body = localStorage.getItem(restoredKey(draftKey)) ?? ""; } catch { /* Do not mask a usable session draft. */ }
  }
  const pending = loadDraftSubmission(draftKey);
  let included: IncludedComment[] = [];
  try {
    const snapshot = JSON.parse(draftStorage(draftKey).getItem(includedKey(draftKey)) ?? "null");
    if (snapshot?.body === body && Array.isArray(snapshot.ids) && snapshot.ids.every((id: unknown) => typeof id === "string")) {
      let floor = 0;
      included = snapshot.ids.map((id: string, i: number) => {
        const range = snapshot.ranges?.[i];
        if (!Array.isArray(range) || range.length !== 2 || !range.every(Number.isSafeInteger) ||
            range[0] < floor || range[1] < range[0] || range[1] > (body?.length ?? 0)) return { id, range: null };
        floor = range[1];
        return { id, range: [range[0], range[1]] };
      });
      // Do not move text in a retained send snapshot: its offset is already fixed.
      if (body && snapshot.ranges === undefined && !pending) {
        const recovered = recoverLegacyStoppedRanges(draftKey, body, snapshot.ids);
        if (recovered) ({ body, included } = recovered);
      }
    }
  } catch { /* Missing identity hints may duplicate, never discard text. */ }
  const submitted = new Set(pending?.stoppedCommentIds ?? []);
  const offset = pending?.nextDraftOffset;
  // With no known next draft, leave the copies parked until confirmation clears
  // the send fence. Otherwise insert only into the suffix that confirmation keeps.
  if (!pending || (offset !== undefined && offset < (body?.length ?? 0))) {
    try {
      const existing = included.filter(({ id }) => !submitted.has(id));
      const ids = new Set(existing.map(({ id }) => id));
      const added = new Map<string, string>();
      const prefix = stoppedPrefix(draftKey);
      for (let i = 0; i < localStorage.length; i++) {
        const key = localStorage.key(i);
        if (!key?.startsWith(prefix)) continue;
        const id = decodeURIComponent(key.slice(prefix.length));
        if (submitted.has(id) || ids.has(id) || key !== stoppedKey(draftKey, id)) continue;
        const text = readStoppedBody(draftKey, id);
        if (text) added.set(id, text);
      }
      const received = readStoppedOrder(draftKey).filter(id => ids.has(id) || added.has(id));
      const order = mergeStoppedOrder([...ids], [...new Set([...received, ...added.keys()])]);
      if (order.length) {
        const next = mergeStoppedDraft(body ?? "", existing, order, added, offset);
        body = next.body;
        included = [...included.filter(({ id }) => submitted.has(id)), ...next.included];
      }
    } catch { /* Receipt failure must not block the ordinary draft. */ }
  }
  includedComments.set(draftKey, included);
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
  const pending = loadDraftSubmission(draftKey);
  return !pending || pending.attemptId === attemptId;
}

export function saveDraft(draftKey: string, value: string, attemptId?: string) {
  try {
    if (!mayWriteDraft(draftKey, attemptId)) return;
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
    if (!mayWriteDraft(draftKey, attemptId)) return;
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
  if (!Object.keys(row).every((key) => ["body", "reopen", "reassignment", "attachmentIds", "runSettings", "nativeCommand"].includes(key))) return false;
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
        stoppedCommentIds: submission.stoppedCommentIds ?? loadDraftSubmission(draftKey, true)?.stoppedCommentIds ?? (includedComments.get(draftKey) ?? []).map(({ id }) => id),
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
  const offset = submission.nextDraftOffset ?? 0;
  includedComments.set(draftKey, (includedComments.get(draftKey) ?? []).map(({ id, range }) => ({ id,
    range: range && range[0] >= offset && range[1] - offset <= body.length
      ? [range[0] - offset, range[1] - offset] : null,
  })));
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

function draftAttachments(value: unknown): ComposerDraftAttachment[] {
  if (!Array.isArray(value) || value.length > 20) return [];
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
  } catch {
    // Ignore browser storage failures.
  }
}
