import { and, eq, sql } from "drizzle-orm";
import { agentWakeupRequests, chatGitHubReviews, heartbeatRuns, type Db } from "@paperclipai/db";
import type { GitHubReviewAssessment } from "@paperclipai/shared";
import {
  orderPaperclipReviewReturnFindings, selectPaperclipReviewReturnFindings, renderPaperclipReviewReturn,
  type PaperclipReviewReturnEnvelope, type PaperclipReviewReturnFinding,
} from "@paperclipai/adapter-utils/server-utils";
import { validateGitHubReviewAssessment } from "../chat-github-review-policy.js";
import {
  REVIEW_RETURN_RECEIPT_KEY, REVIEW_RETURN_RECEIPT_SCHEMA, canonicalJson, readReviewReturn, reviewReturnOwnsRun,
  settleReviewReturn, sha256, notifyReviewWriterReturns, type ReviewReturnRow,
} from "../chat-channels/github/review-writer-return.js";
import { revalidateReturn } from "../chat-channels/github/review-writer-return-revalidate.js";
import { registerRunProtectedText, runCapturesRawProviderTrace } from "../run-protected-text.js";

/** The pinned runner command limit: (1 MiB frame − 4 KiB) / 2 (durable-prp-control-plane.ts). */
export const RUNNER_COMMAND_LIMIT_BYTES = 522_240;
export const REVIEW_RETURN_BLOCK_MAX_BYTES = 48_000;
export const REVIEW_RETURN_COMMAND_MARGIN_BYTES = 32_000;

export type FirstTurnReviewReturnReceipt = {
  schema: typeof REVIEW_RETURN_RECEIPT_SCHEMA;
  runId: string;
  returnId: string;
  attempt: number;
  projectionDigest: string;
  included: number;
  total: number;
  /** Ordinals of findings left out; never reviewer keys. */
  omittedKeys: number[];
  /** Ordinals rendered, so a restart re-derives the same block. */
  includedOrdinals: number[];
  noticeOnly: boolean;
  sealedAt: string;
};

/** A seal refusal: committed on the ledger before it is thrown, so no turn starts. */
export class ReviewReturnSealRefusedError extends Error {
  constructor(readonly returnId: string, readonly reason: string) {
    super(`review_return_refused_at_seal: ${reason}`);
    this.name = "ReviewReturnSealRefusedError";
  }
}

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

/** The receipt this exact run sealed; a copy in another run's context is inert. */
export function readFirstTurnReviewReturnReceipt(run: { id: string; contextSnapshot?: unknown }): FirstTurnReviewReturnReceipt | null {
  const receipt = record(record(run.contextSnapshot)[REVIEW_RETURN_RECEIPT_KEY]);
  return receipt.schema === REVIEW_RETURN_RECEIPT_SCHEMA && receipt.runId === run.id
    ? receipt as unknown as FirstTurnReviewReturnReceipt : null;
}

function envelopeFor(row: ReviewReturnRow, assessment: GitHubReviewAssessment): PaperclipReviewReturnEnvelope {
  return {
    returnId: row.id, reviewId: row.payload.reviewId, repository: row.payload.repository, pullNumber: row.payload.pullNumber,
    headSha: row.payload.headSha, assessmentDigest: row.payload.assessmentDigest, score: assessment.score,
    total: assessment.findings.length,
  };
}

function findingsOf(assessment: GitHubReviewAssessment): PaperclipReviewReturnFinding[] {
  return assessment.findings.map((finding, index) => ({
    ordinal: index + 1, severity: finding.severity, category: finding.category, path: finding.path,
    line: finding.line, side: finding.side, body: finding.body,
  }));
}

function protect(runId: string, text: string, findings: PaperclipReviewReturnFinding[]) {
  registerRunProtectedText(runId, [text, ...findings.map(finding => finding.body)]);
}

/**
 * Whether this run is a review-return attempt. Read without locks; the seal
 * re-reads under the reservation's locks.
 */
export async function reviewReturnRunRef(
  db: Pick<Db, "select">,
  run: { id: string; contextSnapshot?: unknown; wakeupRequestId: string | null },
) {
  if (!run.wakeupRequestId) return null;
  const [wake] = await db.select({ idempotencyKey: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
    .where(eq(agentWakeupRequests.id, run.wakeupRequestId)).limit(1);
  return reviewReturnOwnsRun(run, wake?.idempotencyKey);
}

/**
 * The seal. Runs inside the transaction that reserves the first provider turn
 * (`firstTurnDispatchCommitted`), immediately before `turn.start`, with the
 * task and run rows already locked. Returns the block to append, or a refusal
 * the caller commits and then throws.
 */
export async function sealFirstTurnReviewReturn(
  tx: Db,
  input: {
    run: typeof heartbeatRuns.$inferSelect;
    ref: { returnId: string; attempt: number };
    measure?: (supplemental: string) => number;
  },
): Promise<{ kind: "sealed"; text: string } | { kind: "refused"; reason: string }> {
  const { run, ref } = input;
  // A restart before the provider accepted the turn repeats the sealed input.
  const prior = readFirstTurnReviewReturnReceipt(run);
  if (prior) {
    const row = await readReviewReturn(tx, ref.returnId);
    const [review] = row ? await tx.select().from(chatGitHubReviews).where(and(
      eq(chatGitHubReviews.id, row.payload.reviewId), eq(chatGitHubReviews.companyId, run.companyId))).limit(1) : [];
    const assessment = review?.assessment as GitHubReviewAssessment | null | undefined;
    if (!row || !assessment) return { kind: "refused", reason: "source_missing" };
    const all = findingsOf(assessment);
    // Same order as the seal rendered (severity first), so the digest repeats.
    const included = prior.noticeOnly ? [] : orderPaperclipReviewReturnFindings(
      all.filter(finding => prior.includedOrdinals.includes(finding.ordinal)));
    const text = renderPaperclipReviewReturn(envelopeFor(row, assessment), included, prior.omittedKeys);
    if (sha256(text) !== prior.projectionDigest) return { kind: "refused", reason: "projection_changed" };
    protect(run.id, text, included);
    return { kind: "sealed", text };
  }

  const decision = await revalidateReturn(tx, { companyId: run.companyId, returnId: ref.returnId, gate: "seal", attempt: ref.attempt });
  if (decision.kind === "wait") {
    // A wait at the seal uses this attempt: the row returns to parked.
    await settleReviewReturn(tx, { id: ref.returnId, companyId: run.companyId },
      { state: "parked", reason: `seal:${decision.reason}`, runId: run.id, waitingOnRunId: decision.waitingOnRunId ?? null,
        nextAttemptAt: new Date(Date.now() + 15_000).toISOString() });
    await notifyReviewWriterReturns(tx, { companyId: run.companyId, returnId: ref.returnId });
    return { kind: "refused", reason: decision.reason };
  }
  if (decision.kind === "terminal") {
    await settleReviewReturn(tx, { id: ref.returnId, companyId: run.companyId },
      { state: decision.reason, reason: `seal:${String(decision.detail?.why ?? decision.reason)}`, runId: run.id });
    return { kind: "refused", reason: decision.reason };
  }
  const { row, review } = decision.value;
  const stored = review.assessment as GitHubReviewAssessment;
  // The digest bound at enqueue must still describe the stored assessment.
  if (sha256(canonicalJson(stored)) !== row.payload.assessmentDigest) {
    await settleReviewReturn(tx, { id: row.id, companyId: run.companyId },
      { state: "delivery_failed", reason: "seal:digest_mismatch", runId: run.id });
    return { kind: "refused", reason: "digest_mismatch" };
  }
  let valid = true;
  try { validateGitHubReviewAssessment(stored, review.headSha, review.policySnapshot); } catch { valid = false; }
  const envelope = envelopeFor(row, stored);
  const findings = findingsOf(stored);
  // Raw provider trace keeps the provider payload unredacted: fail closed.
  const noticeOnly = !valid || runCapturesRawProviderTrace(run) || findings.length === 0;
  const blockLimit = row.result?.halfBudget ? REVIEW_RETURN_BLOCK_MAX_BYTES / 2 : REVIEW_RETURN_BLOCK_MAX_BYTES;
  const blockBytes = (text: string) => Buffer.byteLength(JSON.stringify(JSON.stringify(text)), "utf8");
  const fits = (text: string) => blockBytes(text) <= blockLimit &&
    (!input.measure || input.measure(text) <= RUNNER_COMMAND_LIMIT_BYTES - REVIEW_RETURN_COMMAND_MARGIN_BYTES);
  const selected = noticeOnly
    ? { text: renderPaperclipReviewReturn(envelope, [], findings.map(f => f.ordinal)), included: [] as PaperclipReviewReturnFinding[],
        omittedOrdinals: findings.map(f => f.ordinal) }
    : selectPaperclipReviewReturnFindings(envelope, findings, fits);
  const sealedAt = new Date().toISOString();
  const receipt: FirstTurnReviewReturnReceipt = {
    schema: REVIEW_RETURN_RECEIPT_SCHEMA,
    runId: run.id,
    returnId: row.id,
    attempt: ref.attempt,
    projectionDigest: sha256(selected.text),
    included: selected.included.length,
    total: findings.length,
    omittedKeys: selected.omittedOrdinals,
    includedOrdinals: selected.included.map(f => f.ordinal).sort((a, b) => a - b),
    noticeOnly: noticeOnly || selected.included.length === 0,
    sealedAt,
  };
  // Register before the receipt commits, so every redactor of this run masks
  // the block and each body before anything can echo them.
  protect(run.id, selected.text, selected.included);
  await tx.update(heartbeatRuns).set({
    contextSnapshot: sql`coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify({ [REVIEW_RETURN_RECEIPT_KEY]: receipt })}::jsonb`,
  }).where(and(eq(heartbeatRuns.id, run.id), eq(heartbeatRuns.companyId, run.companyId)));
  await settleReviewReturn(tx, { id: row.id, companyId: run.companyId }, {
    state: "sealed", runId: run.id, included: receipt.included, total: receipt.total, omittedKeys: receipt.omittedKeys,
    projectionDigest: receipt.projectionDigest, sealedAt, noticeOnly: receipt.noticeOnly,
    noticeReason: noticeOnly ? (!valid ? "head_invalid" : findings.length === 0 ? "no_findings" : "raw_trace") : null,
  });
  await notifyReviewWriterReturns(tx, { companyId: run.companyId, returnId: row.id });
  return { kind: "sealed", text: selected.text };
}
