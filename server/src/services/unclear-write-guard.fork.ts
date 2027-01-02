/**
 * Fork: a write to a connected app that got no clear answer may have gone through. The same agent may not send the same write
 * on the same task again in a later run without a look first: a post would stand there twice, and nobody was asked.
 *
 * Every such call passes `beforeWrite` once, right before the request that can carry it out. There, and only there, it is decided
 * whether it goes out, whichever way the call came in. The call's row says how far it got (`policyExplanation.connectedWrite`):
 *
 * - `not_run`: saved with the call. It has not been sent.
 * - `unknown`: saved right before it is sent. From here on no failure makes it `not_run` again, but for one: the server itself says
 *   that the session had ended. MCP forbids it to run such a request.
 * - `answered`: the app itself said no, or asked for something first. Only its own readable answer gets here.
 * - `looked`: a later run has looked in the app and has sent the call again.
 *
 * So nothing has to judge an error. A call that broke before it was sent is still `not_run`, and goes out again at once.
 * A success needs no mark: the status says it. Calls with files have a rule of their own (mcp-file-call-guard.ts).
 */
import { and, asc, eq, gt, inArray, isNotNull, isNull, lte, ne, or, sql, type SQL } from "drizzle-orm";
import { alias } from "drizzle-orm/pg-core";
import { heartbeatRuns, issueThreadInteractions, toolInvocations, type Db } from "@paperclipai/db";
import { STALE_EXECUTION_MS } from "./tool-review-interruption.js";

const calls = toolInvocations;
type Call = typeof calls.$inferSelect;
type Reader = Pick<Db, "select">;

/** The code of a call that was held back. The held call's own row, with this code, shows that this run was told. */
export const UNCLEAR_WRITE_HELD = "earlier_write_unconfirmed";

/** Apps behind a connection. Paperclip's own chat bots keep a record of each message they send, and answer a repeat from it. */
const CONNECTED_APPS = ["mcp_remote_http", "provider_rest", "mcp_local_stdio", "paperclip_plugin_connection"];

/** Codes that only an app's readable answer gives: it said no, or it asks for something before it starts. */
const ANSWERED_CODES = ["tool_error", "provider_task_failed", "provider_interaction_required", "provider_input_required", "provider_retry_requested",
  "elicitation_sensitive_refused", "elicitation_unsupported", "elicitation_limit_reached"];

/** JSON-RPC errors that say the request was refused before anything ran: unreadable, not a request, no such method, bad arguments. */
const REFUSED_BY_PROTOCOL = [-32700, -32600, -32601, -32602];

type Identity = Pick<Call, "companyId" | "issueId" | "agentId" | "actorType" | "connectionId" | "providerType" | "toolName" | "argumentsHash" | "runId"> & { riskLevel: string | null };

/** Is this a write that an agent makes in a connected app, on a task? */
export function isGuardedWrite(call: Pick<Identity, "issueId" | "agentId" | "actorType" | "connectionId" | "providerType" | "riskLevel">): boolean {
  return Boolean(call.issueId && call.agentId && call.connectionId) && call.actorType === "agent" && call.riskLevel !== "read"
    && CONNECTED_APPS.includes(call.providerType ?? "");
}

const mark = (row: { policyExplanation: typeof calls.policyExplanation } = calls) => sql`${row.policyExplanation}->>'connectedWrite'`;
const setMark = (next: "not_run" | "unknown" | "answered" | "looked") =>
  sql`coalesce(${calls.policyExplanation}, '{}'::jsonb) || jsonb_build_object('connectedWrite', ${next}::text)`;

/** What a new call is saved with. */
export const UNSENT_WRITE = { connectedWrite: "not_run" } as const;

/** It was sent, and no readable answer came. A call of an earlier version has no mark: it counts once it had started. */
export const sentWithoutClearAnswer = (): SQL => or(
  sql`${mark()} = 'unknown'`,
  and(sql`${mark()} is null`, isNotNull(calls.startedAt), or(isNull(calls.errorCode), sql`${calls.errorCode} <> all(${sql.param(ANSWERED_CODES)}::text[])`)),
)!;

const sameCall = (call: Identity, row: typeof calls = calls) => and(
  eq(row.companyId, call.companyId), eq(row.issueId, call.issueId!), eq(row.agentId, call.agentId!), eq(row.actorType, call.actorType),
  eq(row.connectionId, call.connectionId!), eq(row.toolName, call.toolName), eq(row.argumentsHash, call.argumentsHash!));
const inRun = (runId: string | null) => sql`${calls.runId} is not distinct from ${runId}::uuid`;

/** The same call of other runs that may have gone through, and that no later answer or look has settled. */
async function openWrites(db: Reader, call: Identity) {
  const later = alias(toolInvocations, "later");
  return db.select({ id: calls.id, status: calls.status, createdAt: calls.createdAt, updatedAt: calls.updatedAt, completedAt: calls.completedAt, runEnded: heartbeatRuns.finishedAt })
    .from(calls).leftJoin(heartbeatRuns, eq(heartbeatRuns.id, calls.runId)).where(and(
      sameCall(call), sql`${calls.runId} is distinct from ${call.runId}::uuid`,
      inArray(calls.status, ["authorized", "executing", "failed", "timed_out", "rate_limited", "cancelled"]),
      sql`${calls.policyExplanation}->>'mcpFiles' is null`, sentWithoutClearAnswer(),
      sql`not exists (select 1 from ${calls} as ${sql.identifier("later")} where ${and(sameCall(call, later as unknown as typeof calls),
        eq(later.status, "succeeded"), sql`${later.createdAt} > ${calls.createdAt}`)})`));
}

/** What stops a repeat now, or null once the agent has been told and somebody has looked since. */
async function held(db: Reader, call: Identity, open: Awaited<ReturnType<typeof openWrites>>, readActions: string[]): Promise<string | null> {
  // When each was over: as saved, or for one that was cut off, when its run ended or when nobody can be waiting for it any more.
  const ended = Math.max(...open.map(one => (one.completedAt ?? one.runEnded)?.getTime() ?? one.updatedAt.getTime() + STALE_EXECUTION_MS));
  if (ended > Date.now()) {
    return "This exact call was NOT sent. Another run on this task has sent the same call and may still be running, so it may have gone through. "
      + "Wait until it has ended, then make the same call again: you are told then how to go on.";
  }
  // The first time this run was told since then.
  const [told] = await db.select({ at: calls.completedAt }).from(calls).where(and(sameCall(call), inRun(call.runId),
    eq(calls.errorCode, UNCLEAR_WRITE_HELD), gt(calls.completedAt, new Date(ended)))).orderBy(asc(calls.completedAt)).limit(1);
  if (told?.at && (await db.select({ id: calls.id }).from(calls).where(and(eq(calls.companyId, call.companyId), eq(calls.issueId, call.issueId!),
    eq(calls.agentId, call.agentId!), eq(calls.connectionId, call.connectionId!), inRun(call.runId), eq(calls.riskLevel, "read"), eq(calls.status, "succeeded"),
    sql`${calls.startedAt} >= ${told.at.toISOString()}::timestamptz`)).limit(1)).length) return null;
  const before = "This exact call was NOT sent. An earlier run on this task sent the same call and got no clear answer, so it may have gone through. ";
  if (readActions.length) {
    return `${before}Look in the app first, with one of its actions that read (${readActions.slice(0, 3).join(", ")}). `
      + "If it is there, do not send it again. If it is not there, make exactly the same call once more in this run: after the look it is sent.";
  }
  // Only a person can look. Any other word of theirs on the task says nothing about this call, so the question carries its number.
  const question = `look-${open.reduce((last, one) => one.createdAt > last.createdAt ? one : last).id}`;
  const cards = issueThreadInteractions;
  if ((await db.select({ id: cards.id }).from(cards).where(and(eq(cards.companyId, call.companyId), eq(cards.issueId, call.issueId!),
    eq(cards.idempotencyKey, question), inArray(cards.status, ["answered", "accepted"]), isNotNull(cards.resolvedByUserId))).limit(1)).length) return null;
  return `${before}You have no action that reads in this app, so a person has to look. Ask on this task, with request_human_input, whether it is there, `
    + `and give that question exactly this idempotencyKey: ${question} (a comment does not count). If the answer is that it is not there, make exactly the same call again: then it is sent.`;
}

/** Asked before a person is bothered with an approval: would this call be held back? */
export async function unclearWriteHeld(db: Reader, call: Identity, readActions: () => Promise<string[]>): Promise<string | null> {
  const open = await openWrites(db, call);
  return open.length ? held(db, call, open, await readActions()) : null;
}

/**
 * Right before the request that can carry the write out. Commits `unknown`, or answers why the call must not go out.
 * Of two runs at the same moment one gets through. A worker that was held up since, and whose call was ended meanwhile, does not.
 * `goesOn`: the app had asked something, and this call carries the answer on the same row.
 */
export async function beforeWrite(db: Db, companyId: string, invocationId: string, options: { goesOn?: boolean; readActions: () => Promise<string[]> }): Promise<{ refused: string; code: string } | null> {
  const itself = and(eq(calls.companyId, companyId), eq(calls.id, invocationId));
  const [call] = await db.select().from(calls).where(itself);
  if (!call || !isGuardedWrite(call) || !call.argumentsHash || call.policyExplanation?.mcpFiles) return null;
  // Read outside the lock: what the agent may read needs more than this transaction's connection.
  const readActions = (await openWrites(db, call)).length ? await options.readActions() : [];
  return db.transaction(async tx => {
    const key = JSON.stringify(["connected-write", companyId, call.issueId, call.agentId, call.connectionId, call.toolName, call.argumentsHash]);
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${key}, 0))`);
    const open = await openWrites(tx, call);
    const refused = open.length ? await held(tx, call, open, readActions) : null;
    if (refused) {
      // It did not go out, so its key is free for the call after the look.
      await tx.update(calls).set({ idempotencyKey: null, updatedAt: new Date() }).where(and(itself, eq(calls.status, "executing")));
      return { refused, code: UNCLEAR_WRITE_HELD };
    }
    const [sent] = await tx.update(calls).set({ policyExplanation: setMark("unknown"), updatedAt: new Date() })
      .where(and(itself, eq(calls.status, "executing"), options.goesOn ? undefined : sql`coalesce(${mark()}, 'not_run') = 'not_run'`)).returning({ id: calls.id });
    if (!sent) return { refused: "This call was NOT sent again. It had gone out before, or another try has taken its place. Look in the app before you call it again.", code: "tool_call_superseded" };
    if (open.length) await tx.update(calls).set({ policyExplanation: setMark("looked") }).where(and(eq(calls.companyId, companyId), inArray(calls.id, open.map(one => one.id))));
    // A direct call that was held up before it was sent has no sweep. End it now, so that it can't go out after this one.
    const now = new Date();
    await tx.update(calls).set({ status: "failed", idempotencyKey: null, errorCode: "tool_dispatch_interrupted", errorMessage: "Interrupted before it was sent.", completedAt: now, updatedAt: now })
      .where(and(sameCall(call), ne(calls.id, invocationId), inArray(calls.status, ["authorized", "executing"]), eq(calls.approvalState, "not_required"),
        sql`${mark()} = 'not_run'`, lte(calls.updatedAt, new Date(now.getTime() - STALE_EXECUTION_MS))));
    return null;
  });
}

/** Did the app itself answer that it did not do it, or that it needs something first? */
export function appAnsweredNo(reasonCode: string, rpcCode?: unknown): boolean {
  return ANSWERED_CODES.includes(reasonCode) || (reasonCode === "remote_mcp_error" && REFUSED_BY_PROTOCOL.includes(Number(rpcCode)));
}

/** Does a 404 name the ended session? An app may also pass on a "not found" of its own, after it did part of the work. */
export function saysSessionEnded(body: string): boolean {
  let error: unknown;
  try { error = (JSON.parse(body) as { error?: unknown } | null)?.error; } catch { return false; }
  const text = typeof error === "object" ? (error as { message?: unknown } | null)?.message : error;
  return typeof text === "string" && /^(?:not found: )?(?:mcp )?session(?: id)? (?:(?:is |was )?(?:not found|unknown|invalid|expired|terminated)|has expired|has been terminated|does not exist)\.?$/i.test(text.trim());
}

/** Saves that answer. If that fails the call stays `unknown`, and the next run looks first. */
export const saveAppAnsweredNo = (db: Db, companyId: string, invocationId: string) => settle(db, companyId, invocationId, "answered");
/** The server said that the session had ended. */
export const saveNotRun = (db: Db, companyId: string, invocationId: string) => settle(db, companyId, invocationId, "not_run");

async function settle(db: Db, companyId: string, invocationId: string, as: "answered" | "not_run"): Promise<void> {
  await db.update(calls).set({ policyExplanation: setMark(as) })
    .where(and(eq(calls.companyId, companyId), eq(calls.id, invocationId), sql`${mark()} = 'unknown'`)).catch(() => undefined);
}
