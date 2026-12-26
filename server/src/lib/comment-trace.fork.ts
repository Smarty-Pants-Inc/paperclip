import { isUuidLike } from "@paperclipai/shared";
import { issueComments, type Db } from "@paperclipai/db";
import { and, eq, inArray, sql } from "drizzle-orm";
import { traceRequester as requester } from "../services/agent-trace-setting.fork.js";
import { queuedCommentIdsFromRunContext } from "./queued-comment-context.js";

// A run opens at most one trace, and keeps its request however many messages wait and whoever wrote them. Its messages
// can later start *different* runs, so each request also keeps the comment it named or, for the button, which names
// none, the comments it was pressed `among` (none: any later one), and all that have waited `beside` it.
type Context = Record<string, unknown>;
type Request = { userId: string; commentId?: string; among: string[]; beside: string[] };

function record(value: unknown): Context {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Context : {};
}

/** Only the original wake payload can tell us that a person named a comment.
 * A waiting receipt's commentId can just be the last message in the queue. */
export function userTraceRequest(userId: string, payload: unknown) {
  const id = record(payload).commentId;
  const commentId = typeof id === "string" ? id.trim() : "";
  return {
    debug: { providerTrace: "raw" },
    providerTraceRequestedBy: userId,
    ...(commentId ? { providerTraceCommentRequests: [{ userId, commentId, among: [commentId], beside: [commentId] }] } : {}),
  };
}

function requests(context: Context, waiting: string[] = []): Request[] {
  const userId = requester(context);
  if (!userId) return [];
  // A saved list is final, even an empty one: never infer a new target after a split.
  if (Array.isArray(context.providerTraceCommentRequests)) return context.providerTraceCommentRequests
    .map(r => ({ among: r.commentId ? [r.commentId] : [], beside: [], ...r }));
  // Older servers saved no list. Even one waiting message is not evidence of a named target.
  const own = queuedCommentIdsFromRunContext(context);
  return [{ userId, among: own.length ? own : waiting, beside: [] }];
}

/** The same requests, each once, now that these messages wait together. */
function together(list: Request[], ids: string[]) {
  const key = (r: Request) => `${r.userId} ${r.commentId} ${r.among}`;
  return list.filter((r, i) => list.findIndex(other => key(other) === key(r)) === i)
    .map(r => ({ ...r, beside: [...new Set([...r.beside, ...ids])] }));
}

/** The newest personal request still wins the shared run, not the agent default. */
export function mergeCommentTraces(merged: Context, incoming: Context, existing: Context, ids: string[]) {
  const winner = requester(incoming) ? incoming : requester(existing) ? existing : null;
  if (!winner) return;
  merged.debug = { ...record(merged.debug), providerTrace: "raw" };
  merged.providerTraceRequestedBy = winner.providerTraceRequestedBy;
  merged.providerTraceRequestSource = winner.providerTraceRequestSource;
  merged.providerTraceCommentRequests = together([...requests(incoming, ids), ...requests(existing)], ids);
}

function deferred(list: Request[]) {
  return { debug: { providerTrace: "raw" }, providerTraceRequestedBy: list[0]!.userId,
    providerTraceRequestSource: "deferred_user", providerTraceCommentRequests: list };
}

/** The requests that stay with this batch of the messages that were `sent`: all, while no other message is left elsewhere.
 * After a split a request goes only with its own person's message, and only if it is certain which one. */
async function staying(db: Pick<Db, "select">, companyId: string, list: Request[], sent: string[], batch: string[]): Promise<Request[]> {
  const here = (id: string) => batch.includes(id);
  if (!list.length || !sent.some(here)) return [];
  const ids = [...sent, ...list.flatMap(r => [...r.among, ...r.beside])].filter(isUuidLike);
  const rows = new Map((await db.select({ id: issueComments.id, userId: issueComments.authorUserId, deletedAt: issueComments.deletedAt,
    agent: sql<boolean>`coalesce(${issueComments.authorAgentId}, ${issueComments.derivedAuthorAgentId}, ${issueComments.createdByRunId}) is not null`,
  }).from(issueComments).where(and(eq(issueComments.companyId, companyId), inArray(issueComments.id, ids)))).map(row => [row.id, row]));
  const left = (id: string) => !here(id) && rows.get(id)?.deletedAt === null;
  return list.flatMap((r): Request[] => {
    // An agent's note that the queue took out is no split. The comment that a request named must still be here.
    if (!sent.some(left) && !r.beside.some(id => left(id) && !rows.get(id)!.agent) && (!r.commentId || here(r.commentId))) return [r];
    const asked = r.among.length ? r.among : r.beside;
    const own = asked.filter(id => rows.get(id)?.userId === r.userId && !rows.get(id)!.agent);
    if (!own.length || !own.every(here) || !asked.every(id => rows.has(id))) return [];
    return [{ userId: r.userId, ...(own.length === 1 ? { commentId: own[0] } : {}), among: own, beside: own }];
  });
}

/** The requests for messages that a run gives back. */
export async function personTraceRequest(db: Pick<Db, "select">, companyId: string, context: unknown, batch: string[]): Promise<Context> {
  const kept = await staying(db, companyId, requests(record(context)), queuedCommentIdsFromRunContext(context), batch);
  return kept.length ? deferred(kept) : {};
}

/** A fresh run can adopt saved receipts instead of promoting any one of them. */
export function adoptCommentTraces(context: Context, saved: Context[], ids: string[]) {
  const list = together([...requests(context, ids), ...saved.flatMap(c => requests(c))], ids);
  if (requester(context)) return { ...context, providerTraceCommentRequests: list };
  if (!list.length) return context;
  return { ...context, ...deferred(list), debug: { ...record(context.debug), providerTrace: "raw" } };
}

/** The queue can move or drop messages while they wait. Check the final input of a start that carries a
 * request, without changing the original run or a prior receipt. */
export async function recheckCommentTrace(db: Pick<Db, "select">, companyId: string, context: Context) {
  if (!requester(context) || !Array.isArray(context.providerTraceCommentRequests)) return context;
  const live = queuedCommentIdsFromRunContext(context);
  const kept = await staying(db, companyId, requests(context), live, live);
  if (kept.length) return { ...context, providerTraceRequestedBy: kept[0]!.userId, providerTraceCommentRequests: kept };
  const next = { ...context };
  const debug = { ...record(context.debug) };
  delete debug.providerTrace;
  next.debug = debug;
  delete next.providerTraceRequestedBy;
  delete next.providerTraceRequestSource;
  delete next.providerTraceCommentRequests;
  return next;
}
