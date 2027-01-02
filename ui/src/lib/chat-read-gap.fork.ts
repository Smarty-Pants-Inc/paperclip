import type { Query, QueryClient, QueryKey } from "@tanstack/react-query";
import type { LiveEvent } from "@paperclipai/shared";
import { isTerminalRunStatus } from "./heartbeat-run-cache";
import { taskChatFirstFrameRef } from "./persisted-query-cache";
import { readAgainAfterInFlightRead } from "./reread-after-joined-invalidation";

/**
 * Ours. Live events are not replayed, so what a page asked for before its live line opened can miss a change made in
 * between. A chat on the page is read again when the line opens (`LiveUpdatesProvider`). This does the same for the
 * chat reads that were not there yet: under way, waiting for their chat to come onto the page, or still to arrive.
 * What came first is told by `performance.now()`: the computer's clock can be set back in between.
 */
type Line = { openedAt: number; changedAt: Map<unknown, number>; endedAt: Map<unknown, number>; due: WeakSet<Query> };
const lines = new WeakMap<QueryClient, Line>();
/** How many chats on the page have their first picture. It waits for nothing here: a read is repeated once it is there. */
let pictures = 0;

/** The task whose chat this read belongs to, or null. */
function chatRef({ queryKey: key }: Query) {
  return key[0] === "issues" && key[1] === "detail" && key[3] === "core" ? String(key[2]) : taskChatFirstFrameRef(key);
}

function readAgain(client: QueryClient, query: Query, line: Line) {
  // Repeat even if the line has dropped since: only one repeat is kept per read, and this one may stand for another caller's.
  if (query.state.fetchStatus === "fetching") readAgainAfterInFlightRead(client, query, () => readAgain(client, query, line));
  else if (pictures > 0 && query.getObserversCount() > 0) void client.invalidateQueries({ queryKey: query.queryKey, exact: true });
  else line.due.add(query);
}

/** "No chat yet" can be old too: the chat may have been made, and written in, since that answer was asked for. */
export function readNoChatAgain(client: QueryClient, queryKey: QueryKey = ["agent-chat"]) {
  if (!lines.has(client)) return;
  for (const query of client.getQueryCache().findAll({ queryKey })) {
    if (query.state.fetchStatus === "fetching") readAgainAfterInFlightRead(client, query, () => readNoChatAgain(client, query.queryKey));
    else if (query.state.data === null) void client.invalidateQueries({ queryKey: query.queryKey, exact: true });
  }
}

/** An effect of the page: a chat has its first picture. */
export function chatPictureShown(client: QueryClient) {
  pictures += 1;
  const line = lines.get(client);
  if (line) for (const query of client.getQueryCache().findAll({ predicate: (query) => line.due.has(query) })) readAgain(client, query, line);
  return () => { pictures -= 1; };
}

/** The live line has just opened, or the server said to start over. Reads at rest on the page are the caller's. */
export function readChatsAgainAfterOpen(client: QueryClient) {
  const cache = client.getQueryCache();
  const known = lines.get(client);
  const line: Line = { openedAt: performance.now(), changedAt: new Map(), endedAt: known?.endedAt ?? new Map(), due: known?.due ?? new WeakSet() };
  lines.set(client, line);
  if (!known) cache.subscribe((event) => {
    const line = lines.get(client)!;
    if (event.type === "observerAdded" && line.due.has(event.query)) readAgain(client, event.query, line);
    if (event.type !== "updated") return;
    if (event.action.type === "fetch") line.due.delete(event.query);
    // A change that arrives during a first read only joins it.
    if (event.action.type === "invalidate" && event.query.state.data === undefined && event.query.state.fetchStatus === "fetching" && chatRef(event.query) !== null) readAgain(client, event.query, line);
  });
  readNoChatAgain(client);
  for (const query of cache.findAll({ predicate: (query) => chatRef(query) !== null })) {
    if (query.state.fetchStatus === "fetching" || query.getObserversCount() === 0) readAgain(client, query, line);
  }
}

/** The line says that a task has changed, or that a run is over. An answer asked for before that can still be on its way. */
export function noteChatChange(client: QueryClient, { type, payload }: LiveEvent) {
  const line = lines.get(client);
  if (type === "activity.logged" || type === "heartbeat.run.status") line?.changedAt.set(payload.issueId ?? payload.entityId, performance.now());
  if (type === "heartbeat.run.status" && isTerminalRunStatus(String(payload.status))) line?.endedAt.set(payload.runId, performance.now());
}

/** An answer about a task's runs, without those that have ended since it was asked for: they must not come back as live. */
export function withoutEndedRuns<T>(client: QueryClient, answer: T, askedAt: number): T {
  const endedAt = lines.get(client)?.endedAt;
  const hasEnded = (run: unknown) => (endedAt?.get((run as { id?: string } | null | undefined)?.id) ?? -1) >= askedAt;
  if (Array.isArray(answer)) return answer.some(hasEnded) ? answer.filter((run) => !hasEnded(run)) as T : answer;
  return hasEnded(answer) ? null as T : answer;
}

/** Whether an answer about this task, asked for then, can be older than the line, or than the last change. */
export function isOldAnswer(client: QueryClient, refs: readonly string[], askedAt: number) {
  const line = lines.get(client);
  return !!line && askedAt <= Math.max(line.openedAt, ...refs.map((ref) => line.changedAt.get(ref) ?? 0));
}

/** An early answer for this task, known by these refs, has arrived. */
export function readChatAgainIfOld(client: QueryClient, refs: readonly string[], askedAt: number) {
  if (!isOldAnswer(client, refs, askedAt)) return;
  const line = lines.get(client)!;
  for (const query of client.getQueryCache().findAll({ predicate: (query) => refs.includes(chatRef(query) ?? "") })) readAgain(client, query, line);
}
