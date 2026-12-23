// @vitest-environment jsdom
import { act } from "react";
import { createRoot, type Root } from "react-dom/client";
import type { IssueQueuedCommentQueue } from "@paperclipai/shared";
import { afterEach, beforeEach, expect, it, vi } from "vitest";
import { BROWSER_DATA_OWNER_KEY, reconcileBrowserDataOwner } from "./account-browser-data";
import { DRAFT_DEBOUNCE_MS, loadDraft, saveDraft } from "./composer-draft";
import { keptQueuedEdit, useKeptQueuedEdit, type QueuedEdit } from "./queued-edit-draft.fork";

// Fork. A waiting message that is open in the editor keeps its text over a reload, as the composer's own draft does.
(globalThis as { IS_REACT_ACT_ENVIRONMENT?: boolean }).IS_REACT_ACT_ENVIRONMENT = true;
let root: Root | null = null;
beforeEach(() => { vi.useFakeTimers(); localStorage.clear(); sessionStorage.clear(); });
afterEach(() => { if (root) act(() => root!.unmount()); root = null; vi.useRealTimers(); });

const Editor = ({ draftKey, edit, body }: { draftKey: string; edit: QueuedEdit | null; body: string }) => { useKeptQueuedEdit(draftKey, edit, body); return null; };
const show = (draftKey: string, edit: QueuedEdit | null, body = edit?.body ?? "") => {
  root ??= createRoot(document.createElement("div"));
  act(() => { root!.render(<Editor draftKey={draftKey} edit={edit} body={body} />); });
};
const close = () => { act(() => root!.unmount()); root = null; };
/** The page goes away without React hearing of it, as in a reload. */
const reload = () => { window.dispatchEvent(new Event("beforeunload")); };
const waiting = (id: string, body: string, revision = "r2") => ({ revision, entries: [{ comment: { id, body }, position: 0, canEdit: true, canDiscard: true }] }) as unknown as IssueQueuedCommentQueue;
const none = () => undefined;
const edit = { commentId: "m1", body: "Book the small room." };

it.each(["paperclip:issue-comment-draft:t1", "paperclip:agent-chat-draft:c1:u1:a1:1"])("keeps the text over a reload, beside the draft: %s", key => {
  saveDraft(key, "My own draft");
  show(key, edit);
  show(key, edit, "Book the large room, with");
  reload();
  // The page is back. While it cannot tell what became of the message, nothing is decided and nothing forgotten.
  expect(keptQueuedEdit(key, null, none)).toBeUndefined();
  expect(keptQueuedEdit(key, null, () => ({ body: edit.body }))).toBeUndefined();
  expect(keptQueuedEdit(key, waiting("m1", edit.body), none)).toEqual({ commentId: "m1", body: "Book the large room, with", revision: "r2" });
  expect(loadDraft(key)).toBe("My own draft");
});

it("keeps the text a moment after the last key, and when the person goes to another page of the app", async () => {
  show("k", edit);
  show("k", edit, "typed");
  await act(async () => { await vi.advanceTimersByTimeAsync(DRAFT_DEBOUNCE_MS); });
  expect(keptQueuedEdit("k", waiting("m1", edit.body), none)?.body).toBe("typed");
  show("k", edit, "typed on");
  close();
  expect(keptQueuedEdit("k", waiting("m1", edit.body), none)?.body).toBe("typed on");
});

it.each([{ consumedByRunId: "run" }, { steeredIntoRunId: "run" }, { deletedAt: new Date() }])("keeps the text as one to send anew when the message is gone meanwhile: %o", what => {
  show("k", edit, "typed");
  reload();
  expect(keptQueuedEdit("k", null, () => ({ body: edit.body, ...what }))).toEqual({ commentId: "m1", body: "typed", revision: "", stale: true });
});

it("opens nothing when the message already says the same", () => {
  show("k", edit, "typed");
  reload();
  expect(keptQueuedEdit("k", null, () => ({ body: "typed", consumedByRunId: "run" }))).toBeNull();
  expect(keptQueuedEdit("k", waiting("m1", edit.body), none)).toBeNull();
});

it("forgets the text once the edit was saved or given up", () => {
  show("k", edit, "typed");
  reload();
  show("k", null, "My own draft");
  close();
  expect(keptQueuedEdit("k", waiting("m1", edit.body), none)).toBeNull();
});

it("never leaves the text to another account on this browser", async () => {
  localStorage.setItem(BROWSER_DATA_OWNER_KEY, "u1");
  loadDraft("paperclip:issue-comment-draft:t1");
  show("paperclip:issue-comment-draft:t1", edit, "typed");
  reload();
  await reconcileBrowserDataOwner("u2");
  expect(keptQueuedEdit("paperclip:issue-comment-draft:t1", waiting("m1", edit.body), none)).toBeNull();
  // The first account's page is still open and lets go of its editor late.
  close();
  expect(keptQueuedEdit("paperclip:issue-comment-draft:t1", waiting("m1", edit.body), none)).toBeNull();
});
