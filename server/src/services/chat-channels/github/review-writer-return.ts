import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, chatActions, heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewAssessment } from "@paperclipai/shared";
import { conflict, HttpError } from "../../../errors.js";
import type { GitHubReviewReturnAuthority } from "../../chat-github-client.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../../delivery-work-notifications.js";
import type { RegisteredWriter } from "./review-writer-owner.js";

/**
 * The review-writer return ledger.
 *
 * One `chat_actions` row per processed assessment, staged in the commit that
 * marks the assessment published. The payload never changes and holds ids,
 * digests and bound revisions only; never finding text. Mutable state lives
 * in `result`. The row is the outbox: notifications only reduce latency.
 */

export const REVIEW_WRITER_RETURN_KIND = "github_review_writer_return";
export const REVIEW_RETURN_WAKE_REASON = "github_review_return";
export const REVIEW_RETURN_WAKE_KEY_PREFIX = "github-review-return:";
export const REVIEW_RETURN_EXPIRY_MS = 24 * 60 * 60 * 1000;
export const REVIEW_RETURN_MAX_ATTEMPTS = 3;
/** The run context key. Ids, digests and counts only. */
export const REVIEW_RETURN_CONTEXT_KEY = "reviewReturn";
/** The seal receipt, on the run's context. Ids, digests and ordinals only. */
export const REVIEW_RETURN_RECEIPT_KEY = "reviewReturnReceipt";
export const REVIEW_RETURN_RECEIPT_SCHEMA = "paperclip.first-turn-review-return.v1";
/** The writer's task statuses on which a return may be admitted. */
export const REVIEW_RETURN_TASK_STATUSES = ["todo", "in_progress", "in_review"];

/**
 * Request-correlated trace: each return-path transaction carries
 * `paperclip.review_return = '<returnId>/<phase>'` (transaction-local), set as its
 * first statement, or at the gate's start inside a transaction another component
 * owns. Every statement after the tag belongs to that phase.
 */
export const REVIEW_RETURN_TRACE_SETTING = "paperclip.review_return";
export const REVIEW_RETURN_PHASES = [
  "enqueue", "source", "owner", "recipient", "readiness", "admission", "claim", "seal", "settle", "recovery",
] as const;
export type ReviewReturnPhase = typeof REVIEW_RETURN_PHASES[number];
export const reviewReturnTraceValue = (returnId: string, phase: ReviewReturnPhase) => `${returnId}/${phase}`;
export async function tagReviewReturn(tx: Pick<Db, "execute">, returnId: string, phase: ReviewReturnPhase) {
  await tx.execute(sql`select set_config(${REVIEW_RETURN_TRACE_SETTING}, ${reviewReturnTraceValue(returnId, phase)}, true)`);
}
/** One ledger transaction, tagged with its phase first. */
export function inReviewReturnPhase<T>(db: Db, returnId: string, phase: ReviewReturnPhase, work: (tx: Db) => Promise<T>) {
  return db.transaction(async (tx) => {
    await tagReviewReturn(tx as unknown as Db, returnId, phase);
    return work(tx as unknown as Db);
  });
}

export const reviewReturnProviderActionId = (assessmentActionId: string) =>
  `${REVIEW_WRITER_RETURN_KIND}:${assessmentActionId}`;
export const reviewReturnWakeKey = (returnId: string, attempt: number) =>
  `${REVIEW_RETURN_WAKE_KEY_PREFIX}${returnId}:${attempt}`;

export const REVIEW_RETURN_OPEN_STATES = ["received", "parked", "admitted", "sealed"] as const;
export const REVIEW_RETURN_DELIVERED_STATES = ["delivered_full", "delivered_partial", "notice_only"] as const;
export const REVIEW_RETURN_UNDELIVERED_END_STATES = [
  "superseded", "stale_head", "owner_missing", "owner_ambiguous", "owner_unsigned", "owner_changed",
  "recipient_unauthorized", "runtime_unsupported", "connection_changed", "disabled", "expired", "delivery_failed",
] as const;
export type ReviewReturnOpenState = typeof REVIEW_RETURN_OPEN_STATES[number];
export type ReviewReturnDeliveredState = typeof REVIEW_RETURN_DELIVERED_STATES[number];
export type ReviewReturnTerminalReason = typeof REVIEW_RETURN_UNDELIVERED_END_STATES[number];
export type ReviewReturnState = ReviewReturnOpenState | ReviewReturnDeliveredState | ReviewReturnTerminalReason | "recorded";

export type ReviewReturnPayload = {
  version: 1;
  disposition: "deliver" | "retire";
  reviewId: string;
  assessmentActionId: string;
  reviewerIssueId: string;
  reviewerRunId: string;
  reviewerAgentId: string;
  resourceId: string;
  repositoryId: string;
  repository: string;
  pullNumber: number;
  canonicalUrl: string;
  headSha: string;
  checkId: string | null;
  publicationSequence: number | null;
  conclusion: string;
  score: number;
  assessmentDigest: string;
  findingsTotal: number;
  runtimeGeneration: number | null;
  authority: GitHubReviewReturnAuthority | null;
  enqueuedAt: string;
  expiresAt: string;
};

export type ReviewReturnResult = {
  state: ReviewReturnState;
  final?: boolean;
  retryable?: boolean;
  reason?: string;
  /** The attempt now owned by the ledger; its wake id is pre-assigned. */
  attempt?: number;
  wakeId?: string | null;
  runId?: string | null;
  /** The registered writer, persisted at the first owner resolution. */
  owner?: RegisteredWriter | null;
  /** The writer task's status version persisted with the owner. */
  issueStatusVersion?: number | null;
  waitingOnRunId?: string | null;
  nextAttemptAt?: string | null;
  included?: number;
  total?: number;
  /** Ordinals only: finding keys are reviewer text. */
  omittedKeys?: number[];
  projectionDigest?: string;
  sealedAt?: string;
  acceptedAt?: string;
  /** Outbound GitHub operations recorded on the row (ids and statuses only). */
  requests?: Array<{ attempt: number; operation: string; ok: boolean; providerStatus: number | null }>;
  continuationRunId?: string | null;
  acknowledged?: "yes" | "unknown";
  halfBudget?: boolean;
  [key: string]: unknown;
};

export type ReviewReturnRow = Omit<typeof chatActions.$inferSelect, "payload" | "result"> & {
  payload: ReviewReturnPayload & Record<string, unknown>;
  result: ReviewReturnResult | null;
};

export function isReviewReturnDelivered(state: unknown): state is ReviewReturnDeliveredState {
  return (REVIEW_RETURN_DELIVERED_STATES as readonly unknown[]).includes(state);
}
export function isReviewReturnOpen(state: unknown): state is ReviewReturnOpenState {
  return (REVIEW_RETURN_OPEN_STATES as readonly unknown[]).includes(state);
}

/** Stable JSON: object keys sorted, so a digest does not depend on key order. */
export function canonicalJson(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonicalJson).join(",")}]`;
  if (value && typeof value === "object")
    return `{${Object.keys(value as Record<string, unknown>).sort()
      .filter(key => (value as Record<string, unknown>)[key] !== undefined)
      .map(key => `${JSON.stringify(key)}:${canonicalJson((value as Record<string, unknown>)[key])}`).join(",")}}`;
  return JSON.stringify(value ?? null);
}

export function sha256(text: string): string {
  return `sha256:${createHash("sha256").update(text, "utf8").digest("hex")}`;
}

/** Digest of the normalized (validated) assessment, bound at enqueue. */
export function reviewAssessmentDigest(assessment: GitHubReviewAssessment): string {
  return sha256(canonicalJson(assessment));
}

export function reviewReturnDisposition(assessment: GitHubReviewAssessment, conclusion: string): "deliver" | "retire" {
  return assessment.complete && conclusion === "failure" ? "deliver" : "retire";
}

/** Gate decisions shared by revalidation, the worker and the heartbeat. */
export type ReviewReturnDecision<T = unknown> =
  | { kind: "ok"; value: T }
  | { kind: "wait"; reason: string; waitingOnRunId?: string | null }
  | { kind: "terminal"; reason: ReviewReturnTerminalReason; detail?: Record<string, unknown> };
export type ReviewReturnRefusal = Exclude<ReviewReturnDecision, { kind: "ok" }>;

const ADMISSION_WAIT = "review_return_admission_wait";
const ADMISSION_TERMINAL = "review_return_admission_terminal";

/**
 * A refusal inside heartbeat admission. It rolls the admission transaction
 * back, so the attempt's one pre-assigned receipt id is never consumed by a
 * skipped or deferred wake; the ledger parks or ends the row instead.
 */
export function reviewReturnAdmissionWait(reason: string, message: string, waitingOnRunId?: string | null): never {
  throw conflict(message, { code: ADMISSION_WAIT, reason, waitingOnRunId: waitingOnRunId ?? null });
}
export function reviewReturnAdmissionTerminal(reason: ReviewReturnTerminalReason, message: string): never {
  throw conflict(message, { code: ADMISSION_TERMINAL, reason });
}
export function throwReviewReturnDecision(decision: ReviewReturnRefusal): never {
  if (decision.kind === "wait") reviewReturnAdmissionWait(decision.reason, `Review return is waiting: ${decision.reason}`, decision.waitingOnRunId);
  return reviewReturnAdmissionTerminal(decision.reason, `Review return ended: ${decision.reason}`);
}
export function readReviewReturnAdmissionError(error: unknown): ReviewReturnRefusal | null {
  if (!(error instanceof HttpError)) return null;
  const details = (error.details ?? {}) as { code?: unknown; reason?: unknown; waitingOnRunId?: unknown };
  if (details.code === ADMISSION_WAIT)
    return { kind: "wait", reason: String(details.reason ?? "admission_wait"),
      waitingOnRunId: typeof details.waitingOnRunId === "string" ? details.waitingOnRunId : null };
  if (details.code === ADMISSION_TERMINAL)
    return { kind: "terminal", reason: String(details.reason) as ReviewReturnTerminalReason };
  return null;
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** The ids a return run's context names. A copy in another run's context is inert. */
export function readReviewReturnRunRef(context: unknown): { returnId: string; attempt: number } | null {
  const ref = record(record(context)[REVIEW_RETURN_CONTEXT_KEY]);
  return typeof ref.returnId === "string" && Number.isSafeInteger(ref.attempt)
    ? { returnId: ref.returnId, attempt: Number(ref.attempt) } : null;
}

/** True when this run is the ledger's own attempt: its wake carries the attempt key. */
export function reviewReturnOwnsRun(run: { contextSnapshot?: unknown }, wakeIdempotencyKey: string | null | undefined) {
  const ref = readReviewReturnRunRef(run.contextSnapshot);
  return ref && wakeIdempotencyKey === reviewReturnWakeKey(ref.returnId, ref.attempt) ? ref : null;
}

export type ReviewReturnScope = { companyId: string; returnId?: string; issueId?: string; endpointId?: string; repositoryId?: string; number?: number };

export async function notifyReviewWriterReturns(tx: object, scope?: ReviewReturnScope) {
  await notifyDeliveryWork(tx, DELIVERY_QUEUES.chatGitHubReviewWriterReturns, scope ? JSON.stringify(scope) : "*");
}

function statusFor(state: ReviewReturnState): string {
  if (isReviewReturnOpen(state)) return "received";
  if (isReviewReturnDelivered(state) || state === "recorded") return "processed";
  return state === "delivery_failed" || state === "expired" ? "failed" : "cancelled";
}

/** Merge a result patch; an end state is final and never retried. */
export async function settleReviewReturn(
  tx: Pick<Db, "update">,
  row: { id: string; companyId: string },
  patch: ReviewReturnResult,
  options: { onlyIfOpen?: boolean } = { onlyIfOpen: true },
) {
  const end = !isReviewReturnOpen(patch.state);
  const merged = { ...patch, ...(end ? { final: true, retryable: false } : { final: false }), updatedAt: new Date().toISOString() };
  const [updated] = await tx.update(chatActions).set({
    status: statusFor(patch.state),
    result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || ${JSON.stringify(merged)}::jsonb`,
    updatedAt: new Date(),
  }).where(and(
    eq(chatActions.id, row.id), eq(chatActions.companyId, row.companyId), eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND),
    options.onlyIfOpen ? sql`coalesce(${chatActions.result}->>'final', 'false') <> 'true'` : undefined,
  )).returning();
  return (updated as ReviewReturnRow | undefined) ?? null;
}

/** A delivered row only records what happens after it (acceptance, continuation). */
export async function annotateReviewReturn(tx: Pick<Db, "update">, row: { id: string; companyId: string }, patch: Record<string, unknown>) {
  await tx.update(chatActions).set({
    result: sql`coalesce(${chatActions.result}, '{}'::jsonb) || ${JSON.stringify(patch)}::jsonb`,
    updatedAt: new Date(),
  }).where(and(eq(chatActions.id, row.id), eq(chatActions.companyId, row.companyId), eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND)));
}

export async function lockReviewReturn(tx: Pick<Db, "select">, ids: { companyId: string; returnId: string }) {
  const [row] = await tx.select().from(chatActions).where(and(
    eq(chatActions.id, ids.returnId), eq(chatActions.companyId, ids.companyId), eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND),
  )).for("update");
  return (row as ReviewReturnRow | undefined) ?? null;
}

export async function readReviewReturn(db: Pick<Db, "select">, returnId: string) {
  const [row] = await db.select().from(chatActions).where(and(
    eq(chatActions.id, returnId), eq(chatActions.kind, REVIEW_WRITER_RETURN_KIND),
  )).limit(1);
  return (row as ReviewReturnRow | undefined) ?? null;
}

/**
 * Stage the row in the processed commit (`ON CONFLICT DO NOTHING` under the
 * `(endpointId, providerActionId)` unique key). The caller checks the instance
 * switch and the repository opt-in.
 */
export async function stageReviewWriterReturn(
  tx: Pick<Db, "insert">,
  input: { id?: string; companyId: string; endpointId: string; conversationId: string | null; payload: ReviewReturnPayload },
) {
  const retire = input.payload.disposition === "retire";
  const [row] = await tx.insert(chatActions).values({
    ...(input.id ? { id: input.id } : {}),
    companyId: input.companyId,
    endpointId: input.endpointId,
    conversationId: input.conversationId,
    kind: REVIEW_WRITER_RETURN_KIND,
    providerActionId: reviewReturnProviderActionId(input.payload.assessmentActionId),
    payload: input.payload as unknown as Record<string, unknown>,
    status: retire ? "processed" : "received",
    result: retire ? { state: "recorded", final: true, retryable: false } : { state: "received", attempt: 0, final: false },
  }).onConflictDoNothing().returning({ id: chatActions.id });
  if (row && !retire) await notifyReviewWriterReturns(tx, { companyId: input.companyId, returnId: row.id });
  return row?.id ?? null;
}

/**
 * Whether `runId` is one of this ledger's own attempt runs (its wake carries the
 * attempt key) for a return that is still open. Optionally for one return only.
 */
export async function openReviewReturnAttempt(
  tx: Pick<Db, "select">,
  input: { companyId: string; runId: string; returnId?: string },
): Promise<{ returnId: string; attempt: number } | null> {
  const [attemptRun] = await tx.select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot,
    idempotencyKey: agentWakeupRequests.idempotencyKey })
    .from(heartbeatRuns)
    .leftJoin(agentWakeupRequests, eq(agentWakeupRequests.id, heartbeatRuns.wakeupRequestId))
    .where(and(eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.companyId, input.companyId))).limit(1);
  const ref = attemptRun ? reviewReturnOwnsRun(attemptRun, attemptRun.idempotencyKey) : null;
  if (!ref || (input.returnId && ref.returnId !== input.returnId)) return null;
  // Untagged: inside the ledger's transactions the caller's tag covers this read,
  // and in Paperclip's own recovery it is the one named exception (the read of
  // the return row), so that transaction's other statements stay its own.
  const row = await readReviewReturn(tx, ref.returnId);
  return row && row.companyId === input.companyId && isReviewReturnOpen(row.result?.state) && row.result?.final !== true ? ref : null;
}
