import { useId, useLayoutEffect, useMemo, useSyncExternalStore } from "react";
import { useQueryClient, type QueryClient } from "@tanstack/react-query";
import { useDurableAutosave } from "@/hooks/useDurableAutosave";
import { useDraftOwnerReader } from "@/hooks/useDraftOwner";
import { TaskTextOwner, type TextOptions } from "./taskTextOwner";
import type { TextField } from "./taskTextCopies";
export type { TextField } from "./taskTextCopies";

/** The key and format the task page has always kept unsaved text under: see InlineEditor. */
function storageKey(owner: string, issueId: string, field: TextField) {
  return `paperclip:inline-draft:v2:${owner}:issue:${issueId}:${field}`;
}

const documents = new WeakMap<QueryClient, Map<string, TaskTextOwner>>();
function textFor(client: QueryClient, options: TextOptions) {
  const { issue, owner } = options;
  const owners = documents.get(client) ?? new Map<string, TaskTextOwner>();
  documents.set(client, owners);
  const key = JSON.stringify([issue.companyId, issue.id]);
  const existing = owners.get(key);
  if (existing?.accepts(owner)) return existing;
  const text = new TaskTextOwner(client, options,
    (account, field, tab) => storageKey(tab ? `${account}:tab:${tab}` : account, issue.id, field),
    () => { if (owners.get(key) === text) owners.delete(key); });
  owners.set(key, text);
  return text;
}

export type UseTaskTextOptions = TextOptions;
export function useTaskText(options: TextOptions) {
  const { issue, owner, canEdit } = options;
  const client = useQueryClient();
  const currentOwner = useDraftOwnerReader();
  const text = useMemo(() => textFor(client, options), [client, owner, issue.companyId, issue.id]);
  const source = useId();
  const autosave = useDurableAutosave<boolean>({
    sourceId: `task-text:${source}`,
    targetKey: `issue:${issue.id}:text`,
    action: "save the task text",
    save: text.run,
  });
  useSyncExternalStore(text.subscribe, text.snapshot);
  useLayoutEffect(() => {
    text.update({ ...options, currentOwner,
      enqueue: closing => { void autosave.run(closing); },
      dirty: changed => {
        if (changed) autosave.markDirty();
        // An undo can empty both fields while the owner's send loop is
        // still awaiting an answer. It may take a later hand-in before it
        // returns. Release the draft, not that loop's retry registration.
        else if (text.view().busy) autosave.clearDirty();
        else autosave.reset();
      },
    });
  });
  useLayoutEffect(() => text.attach(), [text, canEdit]);
  useLayoutEffect(() => text.observe(issue), [text, issue.title, issue.description]);
  const view = text.view();
  const failed = view.failed || autosave.status === "error" || (!canEdit && text.changed);
  const status = failed || view.conflicts.length ? "Not saved"
    : view.uploading ? "Uploading…"
    : view.busy ? "Saving…"
    : text.changed && (autosave.status === "waiting" || autosave.status === "stalled") ? autosave.label
    : text.changed ? "Saved in this browser"
    : text.saved || autosave.status === "saved" ? "Saved" : null;
  return { ...view, status, failed, stalled: autosave.status === "stalled", retry: autosave.resendNow };
}

export type TaskText = ReturnType<typeof useTaskText>;
