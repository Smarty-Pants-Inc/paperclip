import { useCallback, useMemo, useSyncExternalStore } from "react";
import { BROWSER_DATA_OWNER_KEY } from "@/lib/account-browser-data";

type QueuedEdit = {
  commentId: string;
  revision: string;
  body: string;
  stale?: boolean;
  conflict?: boolean;
};

// A queued edit is never a new-message draft. Keep it in this tab, including
// across a chunk reload. If storage is full, still cover in-app navigation.
const fallback = new Map<string, QueuedEdit>();
const listeners = new Set<() => void>();
let version = 0;
function subscribe(listener: () => void) {
  listeners.add(listener);
  return () => { listeners.delete(listener); };
}

function read(key: string, owner: string): QueuedEdit | null {
  try {
    const tabOwner = sessionStorage.getItem(BROWSER_DATA_OWNER_KEY);
    if (!tabOwner) return fallback.get(key) ?? null;
    if (tabOwner !== owner) return null;
    const edit = fallback.get(key) ?? JSON.parse(sessionStorage.getItem(key) ?? "null");
    if (typeof edit?.commentId === "string" && typeof edit.revision === "string" && typeof edit.body === "string") {
      return {
        commentId: edit.commentId, revision: edit.revision, body: edit.body,
        stale: edit.stale === true, conflict: edit.conflict === true,
      };
    }
  } catch { return fallback.get(key) ?? null; }
  return null;
}

export function useQueuedEditDraft(userId?: string | null, companyId?: string | null, issueId?: string | null) {
  const key = userId && companyId && issueId ? `paperclip:queued-edit:v1:${userId}:${companyId}:${issueId}` : null;
  // Back can have mounted another composer by the time a save completes.
  const snapshot = useSyncExternalStore(subscribe, () => version, () => 0);
  const edit = useMemo(() => key && userId ? read(key, userId) : null, [key, userId, snapshot]);

  const remember = useCallback((next: QueuedEdit | null, notify = true) => {
    if (!key) return;
    fallback.delete(key);
    try {
      const tabOwner = sessionStorage.getItem(BROWSER_DATA_OWNER_KEY);
      if (tabOwner && tabOwner !== userId) return;
      if (!tabOwner) {
        if (next) fallback.set(key, next);
      } else if (next) sessionStorage.setItem(key, JSON.stringify(next));
      else sessionStorage.removeItem(key);
    } catch {
      if (next) fallback.set(key, next);
    }
    if (notify) {
      version++;
      for (const listener of listeners) listener();
    }
  }, [key, userId]);

  // The composer owns the live text. No thread redraw per keystroke.
  // A save that just failed may have stored a newer revision than this render knows.
  const change = (body: string) => {
    const current = edit && key && userId ? read(key, userId) : null;
    if (current && current.commentId === edit?.commentId) remember({ ...current, body }, false);
  };

  // A late success or conflict must not replace a newer edit, even of the
  // same message. Only an explicit cancellation has no submitted text.
  const settle = useCallback((submitted?: string, conflict?: { revision: string; conflict: true } | { stale: true }) => {
    if (!key || !userId || !edit) return;
    const current = read(key, userId);
    if (current?.commentId !== edit.commentId) return;
    if (submitted !== undefined && (current.body !== submitted || current.revision !== edit.revision)) return;
    remember(conflict ? { ...current, ...conflict } : null);
  }, [edit, key, remember, userId]);

  return { edit, begin: remember, change, settle };
}
