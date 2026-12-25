// A run opens at most one trace. Its messages can later start *different* runs, so
// keep each request's target before coalescing overwrites the latest comment/actor.
type Context = Record<string, unknown>;
type Request = { commentId: string; userId: string };
type Message = { id: string; authorUserId: string | null };

function record(value: unknown): Context {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Context : {};
}

function requester(context: Context) {
  const by = context.providerTraceRequestedBy;
  return record(context.debug).providerTrace === "raw" && typeof by === "string" && by.trim() &&
    (context.providerTraceRequestSource == null || context.providerTraceRequestSource === "deferred_user") ? by : null;
}

function requests(context: Context, joining: readonly string[] = []): Request[] {
  const userId = requester(context);
  if (!userId) return [];
  const ids = Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : [];
  const saved = context.providerTraceCommentRequests;
  if (saved !== undefined) {
    // An empty list is intentional: never infer a new target after a split.
    return Array.isArray(saved) ? saved.filter((r): r is Request => typeof r?.commentId === "string" &&
      ids.includes(r.commentId) && typeof r.userId === "string" && r.userId.trim().length > 0) : [];
  }
  // A manual request may name a comment, or arrive alone while exactly one
  // message waits. Never use a mixed batch's latest comment as the target.
  const targets = ids.length ? ids : joining;
  return targets.length === 1 && typeof targets[0] === "string" ? [{ commentId: targets[0], userId }] : [];
}

function distinct(requests: Request[]) {
  return requests.filter((r, i) => requests.findIndex(other => other.commentId === r.commentId && other.userId === r.userId) === i);
}

/** The newest personal request still wins the shared run, not the agent default. */
export function mergeCommentTraces(merged: Context, incoming: Context, existing: Context, ids: string[]) {
  const winner = requester(incoming) ? incoming : requester(existing) ? existing : null;
  if (!winner) return;
  merged.debug = { ...record(merged.debug), providerTrace: "raw" };
  merged.providerTraceRequestedBy = winner.providerTraceRequestedBy;
  merged.providerTraceRequestSource = winner.providerTraceRequestSource;
  if (ids.length) merged.providerTraceCommentRequests = distinct([...requests(incoming, ids), ...requests(existing, ids)]);
}

function deferred(list: Request[]) {
  return { debug: { providerTrace: "raw" }, providerTraceRequestedBy: list[0]!.userId,
    providerTraceRequestSource: "deferred_user", providerTraceCommentRequests: list };
}

/** Only company- and issue-scoped, still owed comments with their real authors. */
export function personTraceRequest(context: unknown, messages: readonly Message[]): Context {
  const kept = requests(record(context)).filter(r => messages.some(m => m.id === r.commentId && m.authorUserId === r.userId));
  return kept.length ? deferred(kept) : {};
}

/** A fresh comment can adopt saved receipts instead of promoting any one of them. */
export function adoptCommentTraces(context: Context, saved: Context[], ids: string[]) {
  const adopted = saved.flatMap(c => c.providerTraceRequestSource === "deferred_user" && Array.isArray(c.providerTraceCommentRequests)
    ? requests(c) : []);
  const list = distinct([...requests(context), ...adopted]).filter(r => ids.includes(r.commentId));
  if (requester(context)) return { ...context, providerTraceCommentRequests: list };
  if (!list.length) return context;
  return { ...context, ...deferred(list), debug: { ...record(context.debug), providerTrace: "raw" } };
}

/** Queue edits and liveness filtering can remove the last requested message.
 * Check the final input, without changing the original run or a prior receipt. */
export function recheckCommentTrace(context: Context, messages: readonly Message[], original: Context = context) {
  if (original.providerTraceCommentRequests === undefined &&
      !(original.providerTraceRequestSource === "deferred_user" && Array.isArray(original.wakeCommentIds) && original.wakeCommentIds.length)) {
    return context;
  }
  // A legacy mixed batch must not become an apparently unambiguous single
  // request because the queue just discarded its other messages.
  const live = new Set(Array.isArray(context.wakeCommentIds) ? context.wakeCommentIds : []);
  const kept = personTraceRequest(original, messages.filter(m => live.has(m.id)));
  if (kept.providerTraceRequestedBy) return { ...context, ...kept, debug: context.debug,
    // Immediate requests were already audited by their HTTP route.
    providerTraceRequestSource: context.providerTraceRequestSource };
  const next = { ...context };
  const debug = { ...record(context.debug) };
  delete debug.providerTrace;
  next.debug = debug;
  delete next.providerTraceRequestedBy;
  delete next.providerTraceRequestSource;
  delete next.providerTraceCommentRequests;
  return next;
}
