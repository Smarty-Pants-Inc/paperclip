import { useEffect, useRef } from "react";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { DRAFT_DEBOUNCE_MS, clearDraft, draftOwnerChangedSinceRead, loadStructuredDraft, saveStructuredDraft } from "./composer-draft";

// Fork. A queued message that is open in the composer's editor: its text is kept like the composer's own draft, beside it and
// under the same rules (the same storage, never another account's), so that a reload does not lose it.
export type QueuedEdit = { commentId: string; body: string };
const editKey = (draftKey: string) => `${draftKey}:queued-edit:v1`;

function loadQueuedEdit(draftKey: string): QueuedEdit | null {
  const kept = loadStructuredDraft<Partial<QueuedEdit> | null>(editKey(draftKey), null);
  return typeof kept?.commentId === "string" && typeof kept.body === "string" ? { commentId: kept.commentId, body: kept.body } : null;
}

/** Keeps the text while `edit` is open, and forgets it once the edit was saved or given up. */
export function useKeptQueuedEdit(draftKey: string | undefined, edit: QueuedEdit | null, body: string) {
  const commentId = edit?.commentId ?? null, opened = useRef(false);
  const keep = useRef(() => {});
  keep.current = () => {
    if (draftKey && commentId && !draftOwnerChangedSinceRead(draftKey)) saveStructuredDraft(editKey(draftKey), { commentId, body } satisfies QueuedEdit);
  };
  useEffect(() => {
    if (!commentId) return;
    const timer = setTimeout(() => keep.current(), DRAFT_DEBOUNCE_MS);
    return () => clearTimeout(timer);
  }, [commentId, body]);
  useEffect(() => {
    if (!draftKey) return;
    if (!commentId) {
      if (opened.current && !draftOwnerChangedSinceRead(draftKey)) clearDraft(editKey(draftKey));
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

/** The kept edit, once the page can tell what became of the message: still waiting, it is edited on; sent or deleted meanwhile, the text stays
 * as one that can only be sent anew (`stale`). Null when nothing is kept or the message already says the same. Undefined while neither the
 * queue nor the message tells: an empty queue and one that is not read yet look alike here. */
export function keptQueuedEdit(draftKey: string, queue: IssueQueuedCommentQueue | null | undefined, message: (commentId: string) => SentMessage | undefined):
  (QueuedEdit & { revision: string; stale?: boolean }) | null | undefined {
  const kept = loadQueuedEdit(draftKey);
  if (!kept) return null;
  const waiting = queue?.entries.find(({ comment, canEdit }) => canEdit && comment.id === kept.commentId)?.comment;
  const own = message(kept.commentId), sent = own && (own.consumedByRunId || own.steeredIntoRunId || own.deletedAt) ? own : undefined;
  if (!waiting && !sent) return undefined;
  if ((waiting ?? sent)!.body === kept.body) { clearDraft(editKey(draftKey)); return null; }
  return waiting ? { ...kept, revision: queue!.revision } : { ...kept, revision: "", stale: true };
}
