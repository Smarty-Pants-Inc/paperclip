import { useEffect, useRef, useSyncExternalStore } from "react";
import type { IssueWorkMode } from "@paperclipai/shared";
import {
  draftAttachments, draftOwnerChangedSinceRead, draftStorage, loadDraftAttachments, loadDraftSubmission, saveDraft, saveDraftAttachments, storedDraft,
  textAbove, type ComposerDraftAttachment,
} from "./composer-draft";
import { createUuid } from "./uuid";

// Fork. A message that is sent together with a change of mode is stored as sent only once the mode has changed, and that can take as long
// as the server is away. Until then it has a record of its own beside the stored draft, with what is typed after it. The box that sends
// leaves the draft alone meanwhile: another tab may store one there.
// The page keeps a browser lock for its record as long as it is there. A record without a lock is from a page that is gone (reloaded,
// closed, crashed), and the next box that opens takes it back as text. Whoever removes the record has the message: the page that sends it,
// or the box that takes it back. So it is either on its way or unsent text, never both.

/** What a box holds: its text and its uploaded files. */
interface Content { text: string; files: ComposerDraftAttachment[] }
interface SendRecord { message: Content; next: Content; at: number; /** Not a message: a draft of another tab, see `setOthersDraftAside`. */ aside?: boolean }

export interface ModeChangeSend {
  id: string;
  draftKey: string;
  record: SendRecord;
  underWay: boolean;
  /** Where the text for the next message is: still in the box that sent this one, or (left, or found after its page was gone) not. */
  nextInBox: boolean;
  found?: boolean;
  /** The mode chosen for it, when that was not the mode of the task. */
  mode?: IssueWorkMode | null;
  /** Why it was not sent. */
  error?: unknown;
  unlock?: () => void;
}

const NOTHING: Content = { text: "", files: [] };
const recordPrefix = (draftKey: string) => `${draftKey}:mode-change:v1:`;
const lockName = (id: string) => `paperclip:mode-change:${id}`;
/** The messages this page has a lock for, or has asked for one. */
const held = new Set<ModeChangeSend>();
const listeners = new Set<() => void>();
const changed = () => { for (const listener of listeners) listener(); };
/** Files as the draft stores them. The composer's own list also has those that are still uploading. */
const uploaded = (files: readonly { inline?: boolean }[]) => draftAttachments(files.map(file => ({ ...file, inline: file.inline === true })));
const allFiles = (...lists: ComposerDraftAttachment[][]) => [...new Map(lists.flat().map(file => [file.attachmentId, file])).values()];

function readRecord(raw: string | null): SendRecord | null {
  try {
    const { message, next, at, aside } = JSON.parse(raw ?? "null") as SendRecord;
    return typeof message.text === "string" && typeof next.text === "string" && typeof at === "number"
      ? { at, aside, message: { text: message.text, files: draftAttachments(message.files) }, next: { text: next.text, files: draftAttachments(next.files) } } : null;
  } catch { return null; }
}
function writeRecord(draftKey: string, id: string, record: SendRecord): boolean {
  try { draftStorage(draftKey).setItem(recordPrefix(draftKey) + id, JSON.stringify(record)); return true; } catch { return false; }
}

/** Null where the browser has no locks (a page without https) or no room: the message is then sent without a record. */
export function holdModeChangeSend(draftKey: string, text: string, files: readonly { inline?: boolean }[], mode: IssueWorkMode | null): ModeChangeSend | null {
  const send: ModeChangeSend = {
    id: createUuid(), draftKey, mode, underWay: true, nextInBox: true, record: { message: { text, files: uploaded(files) }, next: NOTHING, at: Date.now() },
  };
  if (!navigator.locks || draftOwnerChangedSinceRead(draftKey) || !writeRecord(draftKey, send.id, send.record)) return null;
  held.add(send);
  lock(send);
  window.addEventListener("pagehide", unlockAll);
  window.addEventListener("pageshow", lockAgain);
  return send;
}

function lock(send: ModeChangeSend) {
  void navigator.locks.request(lockName(send.id), () => new Promise<void>(unlock => {
    send.unlock = unlock;
    if (!held.has(send)) unlock();
  })).catch(() => {});
}
function unlockAll() {
  for (const send of held) send.unlock?.();
}
/** The browser had only put the page aside. Its messages are still on their way, unless another page has taken one back meanwhile:
 * then this page is out of date, text and all. */
function lockAgain({ persisted }: PageTransitionEvent) {
  if (!persisted) return;
  if ([...held].every(isModeChangeSendHeld)) held.forEach(lock);
  else window.location.reload();
}

/** False once it is stored as sent or back in a box, here or in another tab. */
export function isModeChangeSendHeld(send: ModeChangeSend | null): send is ModeChangeSend {
  if (!send || !held.has(send)) return false;
  try { return draftStorage(send.draftKey).getItem(recordPrefix(send.draftKey) + send.id) !== null; } catch { return false; }
}

/** It is stored as sent, or a box has it back. */
function releaseModeChangeSend(send: ModeChangeSend) {
  held.delete(send);
  try { draftStorage(send.draftKey).removeItem(recordPrefix(send.draftKey) + send.id); } catch { /* Storage unavailable. */ }
  send.unlock?.();
  changed();
}

/** The person typed on, or added files. */
export function saveNextContent(send: ModeChangeSend, next: { text: string } | { files: readonly { inline?: boolean }[] }) {
  if (!isModeChangeSendHeld(send)) return;
  const own = new Set(send.record.message.files.map(file => file.attachmentId));
  send.record.next = { ...send.record.next, ...("text" in next ? next : { files: uploaded(next.files).filter(file => !own.has(file.attachmentId)) }) };
  writeRecord(send.draftKey, send.id, send.record);
}

/** The person leaves the box: the next text is an ordinary draft, below what another tab has stored there. */
export function leaveModeChangeSend(send: ModeChangeSend) {
  const { draftKey, record: { next } } = send;
  send.nextInBox = false;
  if (!isModeChangeSendHeld(send) || loadDraftSubmission(draftKey) || (!next.text.trim() && !next.files.length)) return;
  saveDraft(draftKey, textAbove(storedDraft(draftKey), next.text));
  saveDraftAttachments(draftKey, allFiles(loadDraftAttachments(draftKey), next.files));
  send.record.next = NOTHING;
  writeRecord(draftKey, send.id, send.record);
}

/** It will not be sent: the next free box of this draft takes it back. */
export function returnModeChangeSend(send: ModeChangeSend, error?: unknown) {
  send.underWay = false;
  send.error = error;
  changed();
}

/**
 * The box that sent this message is about to write the draft. What another tab has stored there meanwhile gets a record without a lock,
 * so that the next box that opens shows it, as it would have shown the draft. A tab that still has it in its box removes the record.
 */
function setOthersDraftAside({ draftKey, nextInBox, record: { message, next } }: ModeChangeSend) {
  if (!nextInBox) return;
  // An upload of this box that ended after the person had left it is stored with the draft, too.
  const stored = storedDraft(draftKey), own = new Set([...message.files, ...next.files].map(file => file.attachmentId));
  // A tab that was open before the send can store an earlier state of this message when it closes.
  const text = message.text.trim().startsWith(stored.trim()) ? "" : stored;
  const files = loadDraftAttachments(draftKey).filter(file => !own.has(file.attachmentId));
  if (text || files.length) writeRecord(draftKey, createUuid(), { message: { text, files }, next: NOTHING, at: Date.now(), aside: true });
}

/** The mode has changed: the caller stores the message as sent now. Returns the text for the next message, when that is not in the box. */
export function moveIntoDraft(send: ModeChangeSend): string | null {
  const { draftKey, nextInBox, record: { message, next } } = send;
  releaseModeChangeSend(send); // First, to make room for it.
  setOthersDraftAside(send);
  const text = nextInBox ? null : textAbove(storedDraft(draftKey), next.text);
  saveDraftAttachments(draftKey, allFiles(message.files, nextInBox ? [] : loadDraftAttachments(draftKey), next.files));
  return text;
}

/** The message is text again, above what `box` holds. Stores that as the draft. */
export function takeBack(send: ModeChangeSend, box: string): Content {
  const { draftKey, nextInBox, found, record: { message, next } } = send;
  releaseModeChangeSend(send);
  setOthersDraftAside(send);
  const sent = message.text.trim(), other = box.trim(), rest = nextInBox ? "" : next.text;
  // Found with another tab's draft in the box: that can be an earlier or a longer state of the same text. The longer one holds both.
  const earlier = found && sent.startsWith(other), longer = found && sent && other.startsWith(sent) && !/^[\p{L}\p{N}]/u.test(other.slice(sent.length));
  const text = longer ? textAbove(box, rest) : textAbove(textAbove(message.text, rest), earlier ? "" : box);
  const files = allFiles(message.files, next.files);
  saveDraft(draftKey, text);
  saveDraftAttachments(draftKey, allFiles(files, nextInBox ? [] : loadDraftAttachments(draftKey)));
  return { text, files };
}

/** Takes over the records of this draft whose pages are gone. */
function findLeftRecords(draftKey: string) {
  const prefix = recordPrefix(draftKey);
  let keys: string[] = [];
  try { keys = Object.keys(draftStorage(draftKey)).filter(key => key.startsWith(prefix)); } catch { /* Storage unavailable. */ }
  for (const key of keys) {
    const id = key.slice(prefix.length);
    if (!navigator.locks || [...held].some(send => send.id === id)) continue;
    void navigator.locks.request(lockName(id), { ifAvailable: true }, lock => {
      const record = lock && readRecord(draftStorage(draftKey).getItem(key));
      if (!record) return;
      return new Promise<void>(unlock => {
        held.add({ id, draftKey, record, underWay: false, nextInBox: false, found: true, unlock });
        changed();
      });
    }).catch(() => {});
  }
}

const subscribe = (listener: () => void) => {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
};

/** A message of this draft that was not sent after all. `holds`: whether the box has this text and these files. */
export function useUnsentModeChange(draftKey: string | undefined, holds: (content: Content) => boolean): ModeChangeSend | null {
  const inBox = useRef(holds);
  inBox.current = holds;
  useEffect(() => {
    if (!draftKey) return;
    findLeftRecords(draftKey);
    const onStorage = ({ key, newValue }: StorageEvent) => {
      const record = key?.startsWith(recordPrefix(draftKey)) ? readRecord(newValue) : null;
      // Another tab has set this box's draft aside. It's safe in here.
      if (key && record?.aside && inBox.current(record.message)) localStorage.removeItem(key);
    };
    window.addEventListener("storage", onStorage);
    return () => window.removeEventListener("storage", onStorage);
  }, [draftKey]);
  // The latest first: each goes above what the box holds.
  return useSyncExternalStore(subscribe, () => [...held].filter(send => send.draftKey === draftKey && !send.underWay && isModeChangeSendHeld(send))
    .sort((a, b) => b.record.at - a.record.at)[0] ?? null);
}
