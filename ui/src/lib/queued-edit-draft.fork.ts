import { useEffect, useRef } from "react";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { DRAFT_DEBOUNCE_MS, draftOwnerChangedSinceRead } from "./composer-draft";

// Fork. A queued message that is open in the composer's editor: its text is kept over a reload and while the person looks at another
// page of the app. It belongs to this browser tab: another tab can edit another message of the same task at the same time. Like the
// composer's own draft it is never another account's (`account-browser-data.ts` clears both storage areas).
/** `original`: what the message said when the edit was begun. */
export type QueuedEdit = { commentId: string; body: string; original?: string };
const editKey = (draftKey: string) => `${draftKey}:queued-edit:v1`;

function loadQueuedEdit(draftKey: string): Required<QueuedEdit> | null {
  try {
    const kept = JSON.parse(sessionStorage.getItem(editKey(draftKey)) ?? "null") as Partial<QueuedEdit> | null;
    return typeof kept?.commentId === "string" && typeof kept.body === "string" && typeof kept.original === "string"
      ? { commentId: kept.commentId, body: kept.body, original: kept.original } : null;
  } catch { return null; }
}
function saveQueuedEdit(draftKey: string, edit: Required<QueuedEdit> | null) {
  try {
    if (edit) sessionStorage.setItem(editKey(draftKey), JSON.stringify(edit));
    else sessionStorage.removeItem(editKey(draftKey));
  } catch { /* Disabled or full storage must not break the composer. */ }
}

/** Keeps the text while `edit` is open, and forgets it once the edit was saved or given up. `sending`: the box is empty already, and the
 * text is still on its way. */
export function useKeptQueuedEdit(draftKey: string | undefined, edit: QueuedEdit | null, body: string, sending = false) {
  const commentId = edit?.commentId ?? null, original = edit?.original ?? edit?.body ?? "";
  const opened = useRef(false), text = useRef(body), keep = useRef(() => {});
  if (!sending) text.current = body;
  keep.current = () => {
    if (draftKey && commentId && !draftOwnerChangedSinceRead(draftKey)) saveQueuedEdit(draftKey, { commentId, body: text.current, original });
  };
  useEffect(() => {
    if (!commentId) return;
    const timer = setTimeout(() => keep.current(), DRAFT_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [commentId, body]);
  useEffect(() => {
    if (!draftKey) return;
    if (!commentId) {
      if (opened.current && !draftOwnerChangedSinceRead(draftKey)) saveQueuedEdit(draftKey, null);
      opened.current = false;
      return;
    }
    opened.current = true;
    const flush = () => keep.current();
    window.addEventListener("beforeunload", flush);
    return () => window.removeEventListener("beforeunload", flush);
  }, [draftKey, commentId]);
  // The person went to another page of the app: as with a draft, the text is there when they come back.
  useEffect(() => () => keep.current(), []);
}

type SentMessage = { body: string; consumedByRunId?: string | null; steeredIntoRunId?: string | null; deletedAt?: Date | string | null };

/** The kept edit, once the page can tell what became of the message: still waiting as it was, it is edited on; changed, sent or deleted
 * meanwhile, the text stays as one that can only be sent anew (`stale`), so that nothing is overwritten. Null when nothing is kept or the
 * message already says the same. Undefined while neither the queue nor the message tells: an empty queue and one that is not read yet
 * look alike here. */
export function keptQueuedEdit(draftKey: string, queue: IssueQueuedCommentQueue | null | undefined, message: (commentId: string) => SentMessage | undefined):
  (QueuedEdit & { revision: string; stale?: boolean }) | null | undefined {
  const kept = loadQueuedEdit(draftKey);
  if (!kept) return null;
  const waiting = queue?.entries.find(({ comment, canEdit }) => canEdit && comment.id === kept.commentId)?.comment;
  const own = message(kept.commentId), sent = own && (own.consumedByRunId || own.steeredIntoRunId || own.deletedAt) ? own : undefined;
  const now = waiting ?? sent;
  if (!now) return undefined;
  if (now.body === kept.body) { saveQueuedEdit(draftKey, null); return null; }
  return waiting?.body === kept.original ? { ...kept, revision: queue!.revision } : { ...kept, revision: "", stale: true };
}
