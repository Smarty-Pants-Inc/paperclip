import { and, eq, isNull, sql, type SQL } from "drizzle-orm";
import { agentWakeupRequests, type Db } from "@paperclipai/db";
import { z } from "zod";
import { textAsUuid } from "../database-id-filter.js";

/**
 * Who pressed a task Retry, recorded by the route on the Retry's receipt (`taskRetry.pressedBy`); no request body sets it.
 *
 * - `kind: "agent"`: an agent pressed, for `forUserId`, from its run `runId`. `basis` says what let it: `"switch"`, the
 *   person's own switch while the agent is that person's current main agent (the owner pass), or `"grant"`, a
 *   `tasks:retry` grant on an agent that is nobody's main agent (`grantId` names the grant row).
 * - `kind: "person"`: the person pressed it themselves.
 *
 * A receipt without it was written before this record existed: who pressed it is unknown, and it is never read as a
 * person's own press. An automatic Retry (`initiatedBy`) is no press and has no presser.
 *
 * The same shape records a person's main agent acting for that person on other records (`actedBy`), mapped so:
 * - the acting agent and the acting run (the run the act came from, never the run it targets) → `agentId`, `runId`;
 * - the person it acts for (the activity row's `onBehalfOfUserId`) → `forUserId`;
 * - only the verified initiating message of the turn (origin A), and only at the high tier → `originCommentId`;
 * - the basis is always `"switch"`: a grant or a `grantId` is never written for a direct act.
 * A record from before the shape existed is unknown, never the person's own act.
 */
export const delegatedActorRecordSchema = z.discriminatedUnion("kind", [
  z.object({
    kind: z.literal("agent"), agentId: z.string().uuid(), runId: z.string().uuid(), forUserId: z.string().min(1),
    basis: z.enum(["switch", "grant"]), grantId: z.string().uuid().optional(), originCommentId: z.string().uuid().optional(),
  }).strict(),
  z.object({ kind: z.literal("person"), forUserId: z.string().min(1) }).strict(),
]);
export type DelegatedActorRecord = z.infer<typeof delegatedActorRecordSchema>;
export type TaskRetryPresser = DelegatedActorRecord;
export type AgentTaskRetryPresser = Extract<TaskRetryPresser, { kind: "agent" }>;

export const taskRetryPresserSchema = delegatedActorRecordSchema.superRefine((value, ctx) => {
  if (value.kind === "agent" && value.originCommentId) ctx.addIssue({ code: "custom", message: "A Retry is never origin A" });
  if (value.kind === "agent" && (value.basis === "grant") !== Boolean(value.grantId))
    ctx.addIssue({ code: "custom", message: "A grant basis names its grant, and only a grant basis does" });
});

/** A direct act's record: no Retry grant or grant basis is ever written for it. */
export const directActRecordSchema = delegatedActorRecordSchema.superRefine((value, ctx) => {
  if (value.kind === "agent" && (value.basis !== "switch" || value.grantId))
    ctx.addIssue({ code: "custom", message: "A direct act is opened by the switch only" });
});

/** The context and dispatch-wake key of the presser's copy. Display only: readers take the presser from the receipt. */
export const TASK_RETRY_PRESSED_BY_KEY = "taskRetryPressedBy";
/** The run context's copy of an automatic Retry's marker (initiatedBy, or a converted Retry's automaticOrigin). Display only. */
export const TASK_RETRY_INITIATED_BY_KEY = "taskRetryInitiatedBy";

export function readTaskRetryPresser(value: unknown): TaskRetryPresser | null {
  const parsed = taskRetryPresserSchema.safeParse(value);
  return parsed.success ? parsed.data : null;
}

/**
 * The positive, consistent evidence of a person's own press on a Retry receipt (an `agent_wakeup_requests` row with a
 * `taskRetry` intent): the presser is a person, the same person as the intent's and the wake's requester, and the Retry
 * is no automatic one. A receipt from before the record existed has no presser and fails this test.
 */
export function personPressedRetryReceiptSql(wake: { payload: SQL; requestedByActorType: SQL; requestedByActorId: SQL; id?: SQL }): SQL<boolean> {
  // Given the receipt's id, it must also be the canonical receipt of its request (not a joiner's row).
  const canonical = wake.id ? sql`and ${wake.payload}#>>'{taskRetry,generationId}' = ${wake.id}::text
    and ${wake.payload}#>'{taskRetry,canonicalIntentId}' is null` : sql``;
  return sql<boolean>`coalesce((${wake.payload}#>>'{taskRetry,pressedBy,kind}' = 'person'
    and ${wake.payload}#>>'{taskRetry,pressedBy,forUserId}' = ${wake.payload}#>>'{taskRetry,actorId}'
    and ${wake.requestedByActorType} = 'user'
    and ${wake.requestedByActorId} = ${wake.payload}#>>'{taskRetry,actorId}'
    and ${wake.payload}#>'{taskRetry,initiatedBy}' is null
    and ${wake.payload}#>'{taskRetry,automaticOrigin}' is null ${canonical}), false)`;
}

/**
 * The receipt that a Retry's dispatch wake names in its key (`task-retry-dispatch:<id>`), as an id; null for any other key.
 * Compare a receipt's `id` with this, never `id::text` with the key: the id as text has no index, so each such look would
 * read every request of the company.
 */
export function dispatchedRetryReceiptId(key: SQL): SQL<string | null> {
  return textAsUuid(sql`(case when ${key} like 'task-retry-dispatch:%' then substr(${key}, 21) end)`);
}

/**
 * The Retry receipt that the wake which started a run names as its own. A dispatch wake names it in its key. A connected
 * chat (Slack, GitHub) admits the Retry itself: its wake carries the chat's own key and the author of the message, and names
 * the receipt in its payload (`taskRetryRequestId`). Null for any other wake.
 */
export function startedRetryReceiptId(wake: { idempotencyKey: SQL; payload: SQL }): SQL<string | null> {
  return textAsUuid(sql`(case when ${wake.idempotencyKey} like 'task-retry-dispatch:%' then substr(${wake.idempotencyKey}, 21)
    when ${wake.idempotencyKey} like 'chat-inbound:%' then ${wake.payload}->>'taskRetryRequestId' end)`);
}

/** With {@link startedRetryReceiptId}: the receipt belongs to this wake. A dispatch has the receipt's requester; a connected
 * chat's wake has the author of the message, and the receipt names that wake. */
export function retryReceiptOfWakeSql(wake: { id: SQL; idempotencyKey: SQL; payload: SQL; requestedByActorId: SQL },
  receipt: { id: SQL; payload: SQL; requestedByActorId: SQL }): SQL<boolean> {
  return sql<boolean>`(${receipt.id} = ${startedRetryReceiptId(wake)} and case when ${wake.idempotencyKey} like 'chat-inbound:%'
    then ${receipt.payload}#>>'{taskRetry,chatActionId}' = ${wake.id}::text
    else ${receipt.requestedByActorId} = ${wake.requestedByActorId} end)`;
}

/** This wake is a connected chat's Retry that an agent pressed: its requester wrote the message and pressed nothing. */
export function agentPressedChatRetryWakeSql(wake: { companyId: SQL; payload: SQL }): SQL<boolean> {
  return sql<boolean>`exists (select 1 from agent_wakeup_requests chat_retry_receipt where chat_retry_receipt.company_id = ${wake.companyId}
    and chat_retry_receipt.id = ${textAsUuid(sql`${wake.payload}->>'taskRetryRequestId'`)}
    and ${agentPressedRetryReceiptSql(sql`chat_retry_receipt.payload`)})`;
}

/** This saved wake is a connected chat's Retry that an agent pressed and that still waits to start. */
export async function isWaitingAgentsChatRetry(db: Pick<Db, "select">, wake: { companyId: string; payload: Record<string, unknown> | null }) {
  const receiptId = wake.payload?.taskRetryRequestId;
  if (typeof receiptId !== "string") return false;
  const [receipt] = await db.select({ payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
    eq(agentWakeupRequests.companyId, wake.companyId), eq(agentWakeupRequests.id, receiptId),
    eq(agentWakeupRequests.status, "deferred_issue_execution"), isNull(agentWakeupRequests.runId))).limit(1);
  return Boolean(receipt && isAgentPressedRetryReceipt(receipt));
}

/** An agent pressed this Retry receipt (any basis). */
export function agentPressedRetryReceiptSql(payload: SQL): SQL<boolean> {
  return sql<boolean>`coalesce(${payload}#>>'{taskRetry,pressedBy,kind}' = 'agent', false)`;
}

/** The same test as {@link agentPressedRetryReceiptSql}, on a receipt already read. */
export function isAgentPressedRetryReceipt(wake: { payload: Record<string, unknown> | null }): boolean {
  const intent = wake.payload?.taskRetry as { pressedBy?: { kind?: unknown } | null } | null | undefined;
  return intent?.pressedBy?.kind === "agent";
}

/** The same test as {@link personPressedRetryReceiptSql}, on a receipt already read. */
export function isPersonPressedRetryReceipt(wake: {
  requestedByActorType: string | null; requestedByActorId: string | null; payload: Record<string, unknown> | null;
}): boolean {
  const intent = wake.payload?.taskRetry as Record<string, unknown> | undefined;
  const presser = readTaskRetryPresser(intent?.pressedBy);
  return presser?.kind === "person" && wake.requestedByActorType === "user" && typeof intent?.actorId === "string"
    && presser.forUserId === intent.actorId && wake.requestedByActorId === intent.actorId && intent.initiatedBy == null
    && intent.automaticOrigin == null;
}
