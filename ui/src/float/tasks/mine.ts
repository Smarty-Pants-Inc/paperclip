import { useEffect, useRef, useState } from "react";
import { useMutation, useQueryClient } from "@tanstack/react-query";
import type { Issue } from "@paperclipai/shared";
import { ApiError } from "@/api/client";
import { issuesApi } from "@/api/issues";
import type { IssueRowArchiveAction } from "@/components/IssueRow";
import { getInboxKeyboardSelectionIndex } from "@/lib/inbox";
import { invalidateTaskArchiveQueries } from "@/lib/inboxArchiveCache";
import { hasBlockingShortcutDialog, isKeyboardShortcutTextInputTarget } from "@/lib/keyboardShortcuts";

const isGone = (id: string) => issuesApi.get(id).then(() => false, (error) => error instanceof ApiError && error.status === 404);

/** A task put away here: whether the server took it, and whether it's being brought back. */
type PutAway = { issue: Issue; done: Promise<boolean | undefined>; undoing: boolean; settled: boolean };

/*
 * What Mine can do with its tasks, as today's Mine does it: mark them read or unread, archive them and take that back,
 * all of it also by the keys J, K (and the arrows), Enter, R, Shift+U, E (also A and Y) and U.
 */
export function useFloatMine({ companyId, shown, listening, tasks, getArchiveAction, onOpen, drawn, drawMore }: {
  companyId: string;
  /** Mine is the view one is in, also while its list loads. */
  shown: boolean;
  /** Mine's list is on the screen. */
  listening: boolean;
  /** Every task of the list, in its order, also the ones not drawn yet. */
  tasks: Issue[];
  getArchiveAction: (issue: Issue) => IssueRowArchiveAction | undefined;
  onOpen: (issue: Issue) => void;
  drawn: number;
  drawMore: () => void;
}) {
  const client = useQueryClient();
  const settled = () => invalidateTaskArchiveQueries(client, companyId);
  const read = useMutation({ mutationFn: (ids: string[]) => Promise.all(ids.map((id) => issuesApi.markRead(id))), onSettled: settled });
  const unread = useMutation({ mutationFn: (id: string) => issuesApi.markUnread(id), onSettled: settled });

  const [selected, setSelected] = useState<string | null>(null);
  /** The row under the pointer, also when the list moves and the pointer rests. It counts from the pointer's last move to the next key that moves. */
  const over = useRef<string | null>(null);
  const pointing = useRef(false);
  const pointed = () => (pointing.current ? over.current : null);
  /** What was archived here and isn't back yet, the newest last: U takes back the newest. */
  const archived = useRef<PutAway[]>([]);
  useEffect(() => { setSelected(null); pointing.current = false; }, [companyId, listening]);
  // A search loads the list anew. That's no reason to forget what one has put away.
  useEffect(() => { archived.current = []; }, [companyId, shown]);

  const listed = tasks.map((task) => task.id);
  // The keyboard goes where the selection goes, so that Enter and Tab mean the row that is lit.
  const follow = (id: string) => {
    const link = document.querySelector<HTMLElement>(`[data-ft-task="${id}"] a.ft-row`);
    link?.focus({ preventScroll: true });
    link?.closest("[data-ft-task]")?.scrollIntoView({ block: "nearest" });
    return link !== null;
  };
  /** The selected row isn't drawn yet: the keyboard follows once it is, unless it has gone elsewhere. */
  const owed = useRef(false);
  useEffect(() => {
    if (!owed.current || !selected) return;
    const at = document.activeElement;
    if (at && at !== document.body && !at.closest("[data-ft-task]")) owed.current = false;
    else if (follow(selected)) owed.current = false;
  });
  // A row that leaves hands the selection to the one that takes its place, and the keyboard too if it stood there.
  const place = useRef(0);
  useEffect(() => {
    if (!selected) return;
    const at = listed.indexOf(selected);
    if (at >= 0) { place.current = at; return; }
    const next = listed[Math.min(place.current, listed.length - 1)] ?? null;
    setSelected(next);
    if (next && document.activeElement === document.body) owed.current = !follow(next);
  });

  const forget = (entry: PutAway) => { archived.current = archived.current.filter((item) => item !== entry); };
  const archive = (issue: Issue): IssueRowArchiveAction | undefined => {
    const action = getArchiveAction(issue);
    if (!action) return action;
    const submit = async () => {
      const older = archived.current.filter((item) => item.issue.id === issue.id);
      const going = older.find((item) => !item.settled);
      if (going && !action.archived) return going.done; // pressed twice
      const done = action.submit();
      if (action.archived) {
        if (await done) older.forEach(forget);
        return done;
      }
      const entry: PutAway = { issue, done, undoing: false, settled: false };
      archived.current = [...archived.current.filter((item) => !older.includes(item)), entry];
      const taken = await done;
      entry.settled = true;
      if (taken === false) forget(entry); // it was never put away
      return done;
    };
    return { ...action, submit, onClick: () => void submit() };
  };
  const latest = useRef(getArchiveAction);
  latest.current = getArchiveAction;
  /** Takes back the newest, whatever the list shows: it may be on its way out still, or hidden by a filter. */
  const undo = async (entry: PutAway) => {
    entry.undoing = true;
    if (await entry.done === false) return;
    // One that somebody has deleted meanwhile can't come back: the next U goes on to the older one.
    if (await latest.current({ ...entry.issue, isArchivedForMe: true })?.submit() || await isGone(entry.issue.id)) forget(entry);
    entry.undoing = false;
  };

  const keys = useRef<(event: KeyboardEvent) => void>(() => {});
  keys.current = (event) => {
    if (event.defaultPrevented || event.metaKey || event.ctrlKey || event.altKey) return;
    const target = event.target;
    if (!(target instanceof HTMLElement) || isKeyboardShortcutTextInputTarget(target) || hasBlockingShortcutDialog(document)
      || target.closest('[role="menu"], [role="dialog"], [role="listbox"]')) return;
    if (event.key === "u") {
      const last = archived.current.findLast((entry) => !entry.undoing); // pressed twice, it takes back two
      if (!last) return;
      event.preventDefault();
      void undo(last);
      return;
    }
    const current = [pointed(), selected].find((id) => id !== null && listed.includes(id)) ?? null;
    const task = tasks.find((item) => item.id === current);
    if (["j", "k", "ArrowDown", "ArrowUp"].includes(event.key)) {
      if (!listed.length) return;
      event.preventDefault();
      const next = getInboxKeyboardSelectionIndex(current ? listed.indexOf(current) : -1, listed.length, event.key === "j" || event.key === "ArrowDown" ? "next" : "previous");
      pointing.current = false;
      setSelected(listed[next]!);
      owed.current = !follow(listed[next]!);
      if (next >= drawn - 1) drawMore();
      return;
    }
    if (!task) return;
    if (event.key === "r") {
      event.preventDefault();
      if (task.isUnreadForMe) read.mutate([task.id]);
    } else if (event.key === "U") {
      event.preventDefault();
      unread.mutate(task.id);
    } else if (event.key === "e" || event.key === "a" || event.key === "y") {
      const action = archive(task);
      if (!action || action.archived || action.disabled) return;
      event.preventDefault();
      action.onClick();
    } else if (event.key === "Enter") {
      // A button one has gone to is pressed: outside the list, or in the lit row. An older one in another row isn't.
      const button = target.closest('a:not(.ft-row), button, input, [role="button"]');
      const row = target.closest<HTMLElement>("[data-ft-task]");
      if (button && (!row || row.dataset.ftTask === task.id)) return;
      event.preventDefault();
      onOpen(task);
    }
  };
  useEffect(() => {
    if (!listening) return;
    const onKeyDown = (event: KeyboardEvent) => keys.current(event);
    window.addEventListener("keydown", onKeyDown);
    return () => window.removeEventListener("keydown", onKeyDown);
  }, [listening]);

  return {
    selected: listening ? selected : null,
    point: (id: string) => { over.current = id; pointing.current = true; setSelected(null); },
    /** A row has come under the pointer, or has gone from it. */
    hover: (id: string, here: boolean) => { if (here) over.current = id; else if (over.current === id) over.current = null; },
    /** The keyboard has gone into a row by itself, as with Tab: the keys mean this one now. */
    enter: (id: string) => {
      if (!selected && !pointed()) return;
      pointing.current = false;
      setSelected(id);
    },
    archive,
    markRead: (ids: string[]) => read.mutate(ids),
  };
}
