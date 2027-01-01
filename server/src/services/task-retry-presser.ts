import { sql, type SQL } from "drizzle-orm";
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
