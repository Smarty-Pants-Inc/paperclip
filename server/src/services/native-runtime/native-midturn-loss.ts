import { createHash } from "node:crypto";
import { and, desc, eq, gt, inArray, isNotNull, lt, ne, notInArray, or, sql } from "drizzle-orm";
import {
  environmentLeases,
  executionWorkspaceSnapshots,
  heartbeatRunEvents,
  heartbeatRuns,
  nativeHarnessBackups,
  nativeRunFinalizations,
  nativeRunResults,
  workspaceOperations,
  type Db,
} from "@paperclipai/db";
import { readProviderFailure } from "@paperclipai/shared";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { readNativeHarnessBackupStamp } from "./native-harness-backup-stamp.js";

/**
 * Mid-turn remote sandbox loss recovery:
 * One server-owned fact for a remote sandbox destroyed mid-turn, stored inside the lost run's
 * `heartbeat_runs.runner_profile_json` (no new DB table). Consumer sites consult
 * `resolveResumeAfterLoss` so a single decision overrides every `forceFreshSession`
 * producer while the loss fact is unconsumed in the current conversation generation.
 */
export const NATIVE_MIDTURN_BOX_LOSS_KEY = "nativeMidTurnBoxLoss";
export const NATIVE_MIDTURN_BOX_LOSS_SCHEMA = "paperclip.native-midturn-box-loss.v1";

/**
 * Persisted by Paperclip on C's own `heartbeat_runs.runner_profile_json.piHistoryBranchBinding`
 * before C launches so history writers can read it in O(1) by `c.id + company + agent`.
 */
export const PI_HISTORY_BRANCH_BINDING_KEY = "piHistoryBranchBinding";
export const PI_HISTORY_BRANCH_BINDING_SCHEMA = "paperclip.pi-history-branch-binding.v1";

export type PiHistorySettledReceiptClaim = {
  runId: string;
  part?: number;
  receipt: {
    key: string;
    sha256: string;
    versionId: string;
  };
  end: number;
  throughSha256: string;
  leafId: string;
};

export type PiHistoryBranchBinding = {
  schema: typeof PI_HISTORY_BRANCH_BINDING_SCHEMA;
  companyId: string;
  agentId: string;
  issueId: string;
  successorRunId: string;
  lostRunId: string;
  decision: "exact" | "rewind";
  baseRunId: string;
  normalizedSessionId: string;
  providerSessionId: string;
  backupId: string;
  manifestSha256: string;
  settledReceipt: PiHistorySettledReceiptClaim | null;
  excludedLostRunIds: string[];
  skippedCompletedRunIds: string[];
  recordedAt: string;
};

/**
 * N1(b) ruling: store/host candidate rejection during mid-turn loss re-election uses
 * its OWN typed code — never `NATIVE_CHECKPOINT_RESUME_REFUSED` or Pi's
 * `pi_history_checkpoint_stale` / `pi_history_checkpoint_missing` — so resolver-driven
 * candidate elections never open #1745's person-only refusal fence.
 */
export const NATIVE_LOSS_CANDIDATE_UNUSABLE = "native_loss_candidate_unusable";

export type MidTurnCandidateDefectComponent =
  | "checkpoint"
  | "backup_row"
  | "backup_bytes"
  | "lease_stamp"
  | "workspace_snapshot"
  | "history_store"
  | "compatibility";

export class NativeLossCandidateUnusableError extends Error {
  readonly code = NATIVE_LOSS_CANDIDATE_UNUSABLE;
  constructor(
    readonly candidateRunId: string,
    readonly component: MidTurnCandidateDefectComponent,
    readonly detail: string,
    options?: ErrorOptions,
  ) {
    // G7 + N1(b): message uses ONLY closed code + component (never driver free text),
    // guaranteeing it can never match native-checkpoint-resume-stop.ts REFUSAL_TEXT regexes.
    super(
      `${NATIVE_LOSS_CANDIDATE_UNUSABLE}: candidate ${candidateRunId} failed ${component} verification`,
      options,
    );
    this.name = "NativeLossCandidateUnusableError";
  }
}

/** G1: thrown during preparation if a mid-turn loss fact is still `pending` (live owner/finalizer). */
export class MidTurnLossPendingError extends Error {
  readonly code = "native_midturn_loss_pending";
  constructor(readonly reason: string, readonly ownerRunId: string | null) {
    super(`native_midturn_loss_pending: ${reason}${ownerRunId ? ` (owner ${ownerRunId})` : ""}`);
    this.name = "MidTurnLossPendingError";
  }
}

export function findNativeLossCandidateUnusable(
  error: unknown,
  depth = 0,
): NativeLossCandidateUnusableError | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  if (error instanceof NativeLossCandidateUnusableError) return error;
  const value = error as Record<string, unknown>;
  const detail = (value.runnerCommandResult as Record<string, unknown> | undefined)?.result as
    | Record<string, unknown>
    | undefined;
  for (const candidate of [value.providerFailure, value.recoveryProviderFailure, detail?.providerFailure]) {
    const failure = readProviderFailure(candidate);
    if (failure?.providerCode === NATIVE_LOSS_CANDIDATE_UNUSABLE) {
      return new NativeLossCandidateUnusableError(
        typeof value.candidateRunId === "string" ? value.candidateRunId : "unknown",
        "history_store",
        failure.message || NATIVE_LOSS_CANDIDATE_UNUSABLE,
        { cause: error },
      );
    }
  }
  const nested = findNativeLossCandidateUnusable(value.cause, depth + 1);
  if (nested) return nested;
  return Array.isArray(value.errors)
    ? value.errors.slice(0, 3).map(item => findNativeLossCandidateUnusable(item, depth + 1)).find(Boolean) ?? null
    : null;
}

export type InterruptedInputRecord = {
  kind: "wake" | "queued" | "steer";
  id: string;
  revision?: string | null;
  sourceSeq?: number | null;
  /** Optional relative link target (e.g., `#comment-<id>`) for person-facing links (G8). */
  href?: string | null;
};

export type RejectedLossCandidate = {
  runId: string;
  component: MidTurnCandidateDefectComponent;
  reason: string;
};

export type MidTurnLossAllocationProof = {
  leaseId: string;
  providerLeaseId: string;
  provider: string;
  confirmedDestroyedAt: string;
  workspaceEpoch: number | null;
};

export type MidTurnLossOutcome =
  | {
      kind: "exact";
      targetRunId: string;
      sessionId: string;
      providerSessionId: string;
      runnerInstanceId: string;
      backupId: string;
      scopeDigest: string;
      manifestSha256: string;
      canonicalCwd: string;
      workspaceSnapshotId: string | null;
    }
  | {
      kind: "rewind";
      targetRunId: string;
      sessionId: string;
      providerSessionId: string;
      runnerInstanceId: string;
      backupId: string;
      scopeDigest: string;
      manifestSha256: string;
      canonicalCwd: string;
      workspaceSnapshotId: string | null;
      skippedCompletedRunIds: string[];
      rejectedCandidates: RejectedLossCandidate[];
    }
  | {
      kind: "history";
      skippedCompletedRunIds: string[];
      rejectedCandidates: RejectedLossCandidate[];
      operatorPageKey: string;
    }
  | {
      kind: "first";
    };

export type NativeMidTurnBoxLossDisposition = {
  schema: typeof NATIVE_MIDTURN_BOX_LOSS_SCHEMA;
  version: number;
  companyId: string;
  issueId: string;
  agentId: string;
  conversationSessionGeneration: number;
  lostRunId: string;
  lostSessionId: string | null;
  lostProviderSessionId: string | null;
  lostRunnerInstanceId: string | null;
  allocation: MidTurnLossAllocationProof;
  interruptedInputs: InterruptedInputRecord[];
  logicalPredecessorRunId: string | null;
  excludedLostRunIds: string[];
  excludedNoWorkRunIds: string[];
  outcome: MidTurnLossOutcome;
  personNoticeId: string | null;
  consumedByRunId: string | null;
  recordedAt: string;
  updatedAt: string;
};

/** N1(a) + N5 + #1745 aab18411: maps the loss decision onto #1745's resumeRequirement (explicit null when unknown). */
export type MidTurnLossResumeRequirement =
  | {
      kind: "require_exact_session";
      normalizedSessionId: string;
      providerSessionId: string | null;
      boundProviderSessionId: string | null;
      refusedRunId: string;
    }
  | {
      kind: "lift_fence_for_claim";
      lostRunId: string;
      reason: "history" | "first";
    };

export type ResumeAfterLossDecision =
  | { kind: "ordinary" }
  | { kind: "pending"; reason: string; ownerRunId: string | null }
  | {
      kind: "exact" | "rewind" | "history" | "first";
      disposition: NativeMidTurnBoxLossDisposition;
      outcome: MidTurnLossOutcome;
      resumeRequirement: MidTurnLossResumeRequirement;
    };

const TERMINAL_LOSS_STATUSES = new Set(["failed", "interrupted", "timed_out"]);
// G1: only a RUNNING other owner counts as active (never 'queued', so queued followers cannot deadlock each other).
const RUNNING_OWNER_STATUSES = ["running"];
const ADMITTED_TURN_EVENTS = ["turn.accepted", "turn.started"];

function record(value: unknown): Record<string, unknown> {
  return value && typeof value === "object" && !Array.isArray(value)
    ? (value as Record<string, unknown>)
    : {};
}

export function readConversationGeneration(contextSnapshot: unknown): number {
  const raw = record(contextSnapshot).conversationSessionGeneration;
  return typeof raw === "number" && Number.isSafeInteger(raw) && raw >= 0 ? raw : 0;
}

export function readNativeMidTurnBoxLoss(
  runnerProfileJson: unknown,
): NativeMidTurnBoxLossDisposition | null {
  const raw = record(record(runnerProfileJson)[NATIVE_MIDTURN_BOX_LOSS_KEY]);
  if (raw.schema !== NATIVE_MIDTURN_BOX_LOSS_SCHEMA) return null;
  if (
    typeof raw.version !== "number" ||
    !Number.isSafeInteger(raw.version) ||
    raw.version < 1 ||
    typeof raw.companyId !== "string" ||
    typeof raw.issueId !== "string" ||
    typeof raw.agentId !== "string" ||
    typeof raw.lostRunId !== "string"
  ) {
    return null;
  }
  const outcome = record(raw.outcome);
  if (!["exact", "rewind", "history", "first"].includes(String(outcome.kind))) return null;
  return raw as unknown as NativeMidTurnBoxLossDisposition;
}

export function deduplicateInterruptedInputs(
  inputs: readonly InterruptedInputRecord[],
): InterruptedInputRecord[] {
  const seen = new Set<string>();
  const result: InterruptedInputRecord[] = [];
  for (const item of inputs) {
    if (!item.id) continue;
    const key = `${item.kind}:${item.id}:${item.revision ?? ""}`;
    if (seen.has(key)) continue;
    seen.add(key);
    result.push({
      kind: item.kind,
      id: item.id,
      ...(item.revision !== undefined ? { revision: item.revision } : {}),
      ...(item.sourceSeq !== undefined ? { sourceSeq: item.sourceSeq } : {}),
      ...(item.href !== undefined ? { href: item.href } : {}),
    });
  }
  return result;
}

export type MidTurnLossProofResult =
  | {
      proven: true;
      run: typeof heartbeatRuns.$inferSelect;
      allocation: MidTurnLossAllocationProof;
    }
  | { proven: false; reason: string };

/**
 * §1 Prove loss and end only B:
 * Requires terminal native pi_rpc run B that admitted a turn, has no accepted result or own
 * current backup, and whose lease carries a bound `paperclip.remote-termination.v1` receipt
 * with `state === "destroyed"` matching company, provider, and physical providerLeaseId.
 * Disconnect, timeout, expired row, bare 404, or `state === "stopped"` never prove loss.
 */
export async function proveMidTurnBoxLoss(
  db: Pick<Db, "select">,
  input: { companyId: string; issueId: string; runId: string; workspaceEpoch?: number | null },
): Promise<MidTurnLossProofResult> {
  const [run] = await db
    .select()
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.id, input.runId),
        eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.nativeIssueId, input.issueId),
      ),
    )
    .limit(1);
  if (!run) return { proven: false, reason: "run_not_found" };
  if (run.runtimeMode !== "native" || run.driverKind !== "pi_rpc") {
    return { proven: false, reason: "not_native_pi" };
  }
  if (!TERMINAL_LOSS_STATUSES.has(run.status) || !run.finishedAt) {
    return { proven: false, reason: "run_not_terminal_loss" };
  }

  // G5: no live controller or finalizer owner may remain on B.
  const nowMs = Date.now();
  if (run.controllerLeaseExpiresAt && run.controllerLeaseExpiresAt.getTime() > nowMs) {
    return { proven: false, reason: "controller_owner_active" };
  }
  const [finalizer] = await db
    .select({
      leaseOwner: nativeRunFinalizations.leaseOwner,
      leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
    })
    .from(nativeRunFinalizations)
    .where(
      and(
        eq(nativeRunFinalizations.companyId, input.companyId),
        eq(nativeRunFinalizations.issueId, input.issueId),
        eq(nativeRunFinalizations.runId, run.id),
      ),
    )
    .limit(1);
  if (finalizer?.leaseOwner && finalizer.leaseExpiresAt && finalizer.leaseExpiresAt.getTime() > nowMs) {
    return { proven: false, reason: "finalizer_owner_active" };
  }

  // G6: any accepted result, completed turn, or published/mapped reply goes to settlement repair, not loss.
  const [accepted] = await db
    .select({ id: nativeRunResults.id })
    .from(nativeRunResults)
    .where(
      and(
        eq(nativeRunResults.companyId, input.companyId),
        eq(nativeRunResults.runId, run.id),
        eq(nativeRunResults.schemaStatus, "accepted"),
      ),
    )
    .limit(1);
  if (accepted) return { proven: false, reason: "run_has_accepted_result" };

  const resultMeta = record(run.resultJson);
  const rawFinalResponse = resultMeta.finalResponse;
  const hasFinalResponse =
    (typeof rawFinalResponse === "string" && rawFinalResponse.trim().length > 0) ||
    (typeof rawFinalResponse === "object" &&
      rawFinalResponse !== null &&
      typeof record(rawFinalResponse).text === "string" &&
      String(record(rawFinalResponse).text).trim().length > 0);
  if (hasFinalResponse) {
    return { proven: false, reason: "run_has_published_answer" };
  }
  // K4 (G6): check real held-final evidence (item.completed agentMessage channel='final' with non-blank text, N:14847-14858)
  // as well as turn.completed; any such run goes to settlement repair, not mid-turn loss.
  const [heldFinalOrCompleted] = await db
    .select({ id: heartbeatRunEvents.id, eventType: heartbeatRunEvents.eventType })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, run.id),
        or(
          eq(heartbeatRunEvents.eventType, "turn.completed"),
          and(
            eq(heartbeatRunEvents.eventType, "item.completed"),
            sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'kind' = 'agentMessage'`,
            sql`${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'channel' = 'final'`,
            sql`btrim(coalesce(${heartbeatRunEvents.payload}->'prpEvent'->'payload'->>'text', '')) <> ''`,
          ),
        ),
      ),
    )
    .limit(1);
  if (heldFinalOrCompleted) {
    return {
      proven: false,
      reason:
        heldFinalOrCompleted.eventType === "turn.completed"
          ? "run_has_completed_turn"
          : "run_has_published_answer",
    };
  }

  // Must have no own current harness backup (a settled backup means B completed its turn save).
  const [ownBackup] = await db
    .select({ id: nativeHarnessBackups.id })
    .from(nativeHarnessBackups)
    .where(
      and(
        eq(nativeHarnessBackups.companyId, input.companyId),
        eq(nativeHarnessBackups.issueId, input.issueId),
        eq(nativeHarnessBackups.runId, run.id),
        eq(nativeHarnessBackups.status, "current"),
      ),
    )
    .limit(1);
  if (ownBackup) return { proven: false, reason: "run_has_current_backup" };

  // Must have actually admitted a turn (unstarted runs stay on ordinary unstarted-follower handling).
  const [admitted] = await db
    .select({ id: heartbeatRunEvents.id })
    .from(heartbeatRunEvents)
    .where(
      and(
        eq(heartbeatRunEvents.companyId, input.companyId),
        eq(heartbeatRunEvents.runId, run.id),
        inArray(heartbeatRunEvents.eventType, ADMITTED_TURN_EVENTS),
      ),
    )
    .limit(1);
  if (!admitted) return { proven: false, reason: "run_never_admitted_turn" };

  // G5: EVERY lease of B must be ended with a bound remote termination receipt, and the LATEST
  // allocation must carry state === "destroyed" (disconnect, timeout, expired, 404, or stopped never prove loss).
  const leases = await db
    .select()
    .from(environmentLeases)
    .where(
      and(
        eq(environmentLeases.companyId, input.companyId),
        eq(environmentLeases.issueId, input.issueId),
        eq(environmentLeases.heartbeatRunId, run.id),
      ),
    )
    .orderBy(desc(environmentLeases.acquiredAt), desc(environmentLeases.createdAt));
  if (leases.length === 0) {
    return { proven: false, reason: "destroyed_termination_receipt_absent" };
  }
  if (leases.some(lease => !hasRemoteTerminationReceipt(lease))) {
    return { proven: false, reason: "unterminated_run_lease" };
  }
  const latestLease = leases[0]!;
  const latestReceipt = record(latestLease.metadata?.remoteExecutionTermination);
  const confirmedAt = typeof latestReceipt.confirmedAt === "string" ? Date.parse(latestReceipt.confirmedAt) : NaN;
  if (
    !latestLease.providerLeaseId ||
    !latestLease.provider ||
    latestReceipt.state !== "destroyed" ||
    latestReceipt.providerLeaseId !== latestLease.providerLeaseId ||
    !Number.isFinite(confirmedAt)
  ) {
    return { proven: false, reason: "destroyed_termination_receipt_absent" };
  }

  return {
    proven: true,
    run,
    allocation: {
      leaseId: latestLease.id,
      providerLeaseId: latestLease.providerLeaseId,
      provider: latestLease.provider,
      confirmedDestroyedAt: String(latestReceipt.confirmedAt),
      workspaceEpoch: input.workspaceEpoch ?? null,
    },
  };
}

export type CandidateArtifactVerifier = (candidate: {
  runId: string;
  backupId: string;
  scopeDigest: string;
  manifestSha256: string;
  canonicalCwd: string;
  workspaceSnapshotId: string | null;
}) => Promise<{ ok: true } | { ok: false; component: MidTurnCandidateDefectComponent; reason: string }>;

/**
 * §0 + S2 + S4 + G2/G3/G4:
 * Walks ONLY B's own session lineage (`nativeSessionId` in B's lineage + recorded automatic
 * pre-loss session links, stopping at any reset boundary — never crossing a task reset even
 * when `conversationSessionGeneration` is 0 on non-chat tasks!). Pages through the entire
 * lineage without a fixed 64-row cutoff (G4). Decides `first` from positive absence of any
 * answered turn (accepted results, durable finals, or `turn.completed`, G3), not run status alone.
 */
export async function electMidTurnRecoveryOutcome(
  db: Pick<Db, "select">,
  input: {
    companyId: string;
    issueId: string;
    agentId: string;
    lostRunId: string;
    lostSessionId: string | null;
    linkedSessionIds?: readonly string[];
    conversationSessionGeneration: number;
    beforeCreatedAt: Date;
    previouslyRejected?: readonly RejectedLossCandidate[];
    verifyCandidate?: CandidateArtifactVerifier;
  },
): Promise<{
  logicalPredecessorRunId: string | null;
  outcome: MidTurnLossOutcome;
}> {
  // G2: without a session lineage on B, there is no prior session in this lineage to restore -> `first`.
  const lineageSessions = new Set<string>(
    [input.lostSessionId, ...(input.linkedSessionIds ?? [])].filter(
      (id): id is string => typeof id === "string" && id.length > 0,
    ),
  );
  if (lineageSessions.size === 0) {
    return { logicalPredecessorRunId: null, outcome: { kind: "first" } };
  }

  // G4 + K6: keyset-paged walk on (createdAt, id) so rows sharing a boundary timestamp are never skipped.
  const PAGE_SIZE = 64;
  const lineageRuns: Array<typeof heartbeatRuns.$inferSelect> = [];
  let cursorCreatedAt: Date = input.beforeCreatedAt;
  let cursorId: string | null = null;
  const seenIds = new Set<string>();
  for (;;) {
    const page: Array<typeof heartbeatRuns.$inferSelect> = await db
      .select()
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, input.companyId),
          eq(heartbeatRuns.agentId, input.agentId),
          eq(heartbeatRuns.nativeIssueId, input.issueId),
          eq(heartbeatRuns.runtimeMode, "native"),
          eq(heartbeatRuns.driverKind, "pi_rpc"),
          inArray(heartbeatRuns.nativeSessionId, [...lineageSessions]),
          isNotNull(heartbeatRuns.finishedAt),
          ne(heartbeatRuns.id, input.lostRunId),
          cursorId === null
            ? lt(heartbeatRuns.createdAt, cursorCreatedAt)
            : or(
                lt(heartbeatRuns.createdAt, cursorCreatedAt),
                and(eq(heartbeatRuns.createdAt, cursorCreatedAt), lt(heartbeatRuns.id, cursorId)),
              ),
        ),
      )
      .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id))
      .limit(PAGE_SIZE);
    if (page.length === 0) break;
    let added = 0;
    for (const row of page) {
      if (seenIds.has(row.id)) continue;
      seenIds.add(row.id);
      if (readConversationGeneration(row.contextSnapshot) !== input.conversationSessionGeneration) continue;
      const linkedPrior = record(row.runnerProfileJson).preLossLinkedSessionId;
      if (typeof linkedPrior === "string" && linkedPrior.length > 0 && !lineageSessions.has(linkedPrior)) {
        lineageSessions.add(linkedPrior);
      }
      lineageRuns.push(row);
      added++;
    }
    const oldest = page[page.length - 1]!;
    if (page.length < PAGE_SIZE || added === 0) break;
    cursorCreatedAt = oldest.createdAt;
    cursorId = oldest.id;
  }

  // G3: identify answered turns from positive evidence (accepted native_run_results, turn.completed
  // events, durable finalResponse, or succeeded status), never run status alone.
  const lineageIds = lineageRuns.map(r => r.id);
  const answeredIds = new Set<string>();
  if (lineageIds.length > 0) {
    const [acceptedRows, completedEventRows] = await Promise.all([
      db
        .select({ runId: nativeRunResults.runId })
        .from(nativeRunResults)
        .where(
          and(
            eq(nativeRunResults.companyId, input.companyId),
            inArray(nativeRunResults.runId, lineageIds),
            eq(nativeRunResults.schemaStatus, "accepted"),
          ),
        ),
      db
        .select({ runId: heartbeatRunEvents.runId })
        .from(heartbeatRunEvents)
        .where(
          and(
            eq(heartbeatRunEvents.companyId, input.companyId),
            inArray(heartbeatRunEvents.runId, lineageIds),
            eq(heartbeatRunEvents.eventType, "turn.completed"),
          ),
        ),
    ]);
    for (const r of acceptedRows) answeredIds.add(r.runId);
    for (const e of completedEventRows) answeredIds.add(e.runId);
    for (const r of lineageRuns) {
      const res = record(r.resultJson);
      if (
        r.status === "succeeded" ||
        (typeof res.finalResponse === "string" && res.finalResponse.trim().length > 0)
      ) {
        answeredIds.add(r.id);
      }
    }
  }

  const sameGen = lineageRuns
    .filter(r => answeredIds.has(r.id))
    .sort((a, b) => (b.finishedAt?.getTime() ?? 0) - (a.finishedAt?.getTime() ?? 0));

  if (sameGen.length === 0) {
    return { logicalPredecessorRunId: null, outcome: { kind: "first" } };
  }

  const logicalPredecessorRunId = sameGen[0]!.id;
  const rejectedMap = new Map<string, RejectedLossCandidate>();
  for (const prev of input.previouslyRejected ?? []) {
    rejectedMap.set(prev.runId, prev);
  }
  const rejectedCandidates: RejectedLossCandidate[] = [];
  const skippedCompletedRunIds: string[] = [];

  for (let index = 0; index < sameGen.length; index++) {
    const candidate = sameGen[index]!;
    const prevRejected = rejectedMap.get(candidate.id);
    if (prevRejected) {
      rejectedCandidates.push(prevRejected);
      skippedCompletedRunIds.push(candidate.id);
      continue;
    }

    // 1. Verify checkpoint tuple (S, P, canonical cwd, identity).
    const profile = record(candidate.runnerProfileJson);
    const checkpoint = record(profile.sessionCheckpoint);
    const identity = record(checkpoint.identity);
    const providerSessionId =
      typeof checkpoint.providerSessionId === "string"
        ? checkpoint.providerSessionId
        : typeof checkpoint.sessionId === "string"
          ? checkpoint.sessionId
          : null;
    const canonicalCwd =
      typeof checkpoint.workingDirectory === "string" && checkpoint.workingDirectory.startsWith("/")
        ? checkpoint.workingDirectory
        : null;
    if (
      !candidate.nativeSessionId ||
      !candidate.runnerInstanceId ||
      checkpoint.driverKind !== "pi_rpc" ||
      !providerSessionId ||
      !canonicalCwd ||
      identity.runId !== candidate.id ||
      identity.sessionId !== candidate.nativeSessionId
    ) {
      rejectedCandidates.push({
        runId: candidate.id,
        component: "checkpoint",
        reason: "incomplete_or_mismatched_checkpoint",
      });
      skippedCompletedRunIds.push(candidate.id);
      continue;
    }

    // 2. Verify published backup row (§4.2: current OR retained former-current superseded; never pending/retired).
    const backups = await db
      .select()
      .from(nativeHarnessBackups)
      .where(
        and(
          eq(nativeHarnessBackups.companyId, input.companyId),
          eq(nativeHarnessBackups.issueId, input.issueId),
          eq(nativeHarnessBackups.runId, candidate.id),
          inArray(nativeHarnessBackups.status, ["current", "superseded"]),
        ),
      )
      .orderBy(desc(nativeHarnessBackups.createdAt))
      .limit(4);
    const backup = backups.find(row => row.status === "current") ?? backups[0];
    if (!backup) {
      rejectedCandidates.push({
        runId: candidate.id,
        component: "backup_row",
        reason: "no_published_backup_row",
      });
      skippedCompletedRunIds.push(candidate.id);
      continue;
    }

    // 3. Verify original lease stamp matches this backup's manifest and identity (never accept an unstamped row).
    const leases = await db
      .select()
      .from(environmentLeases)
      .where(
        and(
          eq(environmentLeases.companyId, input.companyId),
          eq(environmentLeases.issueId, input.issueId),
          eq(environmentLeases.heartbeatRunId, candidate.id),
        ),
      );
    const stampedLease = leases.find(lease => {
      if (!lease.providerLeaseId) return false;
      const stamp = readNativeHarnessBackupStamp(lease.metadata?.nativeHarnessBackup, lease.providerLeaseId);
      return Boolean(
        stamp &&
          stamp.manifestSha256 === backup.manifestSha256 &&
          stamp.normalizedSessionId === candidate.nativeSessionId &&
          stamp.runnerInstanceId === candidate.runnerInstanceId,
      );
    });
    if (!stampedLease) {
      rejectedCandidates.push({
        runId: candidate.id,
        component: "lease_stamp",
        reason: "backup_lease_stamp_missing_or_mismatched",
      });
      skippedCompletedRunIds.push(candidate.id);
      continue;
    }

    // K5: bind R's REAL committed final workspace snapshot from workspace_operations + execution_workspace_snapshots
    // (never from nonexistent runnerProfileJson.remoteWorkspaceSnapshot).
    const [finalWsSnapshot] = await db
      .select({ snapshotId: executionWorkspaceSnapshots.id })
      .from(workspaceOperations)
      .innerJoin(
        executionWorkspaceSnapshots,
        and(
          eq(executionWorkspaceSnapshots.companyId, workspaceOperations.companyId),
          eq(executionWorkspaceSnapshots.sourceOperationId, workspaceOperations.id),
        ),
      )
      .where(
        and(
          eq(workspaceOperations.companyId, input.companyId),
          eq(workspaceOperations.heartbeatRunId, candidate.id),
          eq(workspaceOperations.phase, "remote_workspace_snapshot"),
          eq(workspaceOperations.status, "succeeded"),
          sql`${workspaceOperations.metadata}->>'boundary' = 'final'`,
          inArray(executionWorkspaceSnapshots.status, ["committed", "superseded"]),
        ),
      )
      .orderBy(desc(executionWorkspaceSnapshots.createdAt))
      .limit(1);
    const workspaceSnapshotId = finalWsSnapshot?.snapshotId ?? null;

    // 4. Optional artifact/snapshot byte verification (transient storage errors throw, never exhaust).
    if (input.verifyCandidate) {
      const check = await input.verifyCandidate({
        runId: candidate.id,
        backupId: backup.id,
        scopeDigest: backup.scopeDigest,
        manifestSha256: backup.manifestSha256,
        canonicalCwd,
        workspaceSnapshotId,
      });
      if (!check.ok) {
        rejectedCandidates.push({
          runId: candidate.id,
          component: check.component,
          reason: check.reason,
        });
        skippedCompletedRunIds.push(candidate.id);
        continue;
      }
    }

    // Selected!
    if (index === 0) {
      return {
        logicalPredecessorRunId,
        outcome: {
          kind: "exact",
          targetRunId: candidate.id,
          sessionId: candidate.nativeSessionId,
          providerSessionId,
          runnerInstanceId: candidate.runnerInstanceId,
          backupId: backup.id,
          scopeDigest: backup.scopeDigest,
          manifestSha256: backup.manifestSha256,
          canonicalCwd,
          workspaceSnapshotId,
        },
      };
    }

    return {
      logicalPredecessorRunId,
      outcome: {
        kind: "rewind",
        targetRunId: candidate.id,
        sessionId: candidate.nativeSessionId,
        providerSessionId,
        runnerInstanceId: candidate.runnerInstanceId,
        backupId: backup.id,
        scopeDigest: backup.scopeDigest,
        manifestSha256: backup.manifestSha256,
        canonicalCwd,
        workspaceSnapshotId,
        skippedCompletedRunIds,
        rejectedCandidates,
      },
    };
  }

  // Positive exhaustion of all completed turns in this generation -> `history` + deduplicated operator page key.
  const operatorPageKey = createHash("sha256")
    .update(
      `${input.companyId}:${input.issueId}:${input.conversationSessionGeneration}:${input.lostRunId}`,
    )
    .digest("hex");
  return {
    logicalPredecessorRunId,
    outcome: {
      kind: "history",
      skippedCompletedRunIds,
      rejectedCandidates,
      operatorPageKey,
    },
  };
}

/** Persist (or version-bump) the loss disposition on B's runnerProfileJson under row lock. */
export async function recordMidTurnBoxLossDisposition(
  db: Db,
  disposition: Omit<NativeMidTurnBoxLossDisposition, "schema" | "version" | "recordedAt" | "updatedAt">,
): Promise<NativeMidTurnBoxLossDisposition> {
  return db.transaction(async tx => {
    const [locked] = await tx
      .select({ id: heartbeatRuns.id, runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, disposition.lostRunId),
          eq(heartbeatRuns.companyId, disposition.companyId),
        ),
      )
      .for("update")
      .limit(1);
    if (!locked) throw new Error("native_midturn_loss_run_missing");
    const existing = readNativeMidTurnBoxLoss(locked.runnerProfileJson);
    const nowIso = new Date().toISOString();
    const next: NativeMidTurnBoxLossDisposition = {
      ...disposition,
      interruptedInputs: deduplicateInterruptedInputs(disposition.interruptedInputs),
      schema: NATIVE_MIDTURN_BOX_LOSS_SCHEMA,
      version: (existing?.version ?? 0) + 1,
      recordedAt: existing?.recordedAt ?? nowIso,
      updatedAt: nowIso,
    };
    const mergedProfile = {
      ...record(locked.runnerProfileJson),
      [NATIVE_MIDTURN_BOX_LOSS_KEY]: next,
    };
    await tx
      .update(heartbeatRuns)
      .set({ runnerProfileJson: mergedProfile, updatedAt: new Date() })
      .where(
        and(
          eq(heartbeatRuns.id, disposition.lostRunId),
          eq(heartbeatRuns.companyId, disposition.companyId),
        ),
      );
    return next;
  });
}

/** Mark the loss disposition consumed ONLY on confirmed handoff to C's durable authority (§3.4). */
export async function consumeMidTurnBoxLossOnHandoff(
  db: Db,
  input: { companyId: string; lostRunId: string; consumedByRunId: string },
): Promise<boolean> {
  return db.transaction(async tx => {
    const [locked] = await tx
      .select({ runnerProfileJson: heartbeatRuns.runnerProfileJson })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.id, input.lostRunId),
          eq(heartbeatRuns.companyId, input.companyId),
        ),
      )
      .for("update")
      .limit(1);
    const existing = readNativeMidTurnBoxLoss(locked?.runnerProfileJson);
    if (!existing) return false;
    if (existing.consumedByRunId && existing.consumedByRunId !== input.consumedByRunId) return false;
    const updated: NativeMidTurnBoxLossDisposition = {
      ...existing,
      version: existing.version + 1,
      consumedByRunId: input.consumedByRunId,
      updatedAt: new Date().toISOString(),
    };
    await tx
      .update(heartbeatRuns)
      .set({
        runnerProfileJson: {
          ...record(locked!.runnerProfileJson),
          [NATIVE_MIDTURN_BOX_LOSS_KEY]: updated,
        },
        updatedAt: new Date(),
      })
      .where(
        and(
          eq(heartbeatRuns.id, input.lostRunId),
          eq(heartbeatRuns.companyId, input.companyId),
        ),
      );
    return true;
  });
}

export function resumeRequirementForLossDecision(
  disposition: NativeMidTurnBoxLossDisposition,
): MidTurnLossResumeRequirement {
  const { outcome } = disposition;
  if (outcome.kind === "exact" || outcome.kind === "rewind") {
    const bound = outcome.providerSessionId ?? null;
    return {
      kind: "require_exact_session",
      normalizedSessionId: outcome.sessionId,
      providerSessionId: bound,
      boundProviderSessionId: bound,
      refusedRunId: disposition.lostRunId,
    };
  }
  return {
    kind: "lift_fence_for_claim",
    lostRunId: disposition.lostRunId,
    reason: outcome.kind,
  };
}

/**
 * §0 + §3 + N1/N5: Single server-owned resolver consulted at settlement, queue, preparation,
 * selection, launch, and restart. Returns `ordinary` when no unconsumed loss fact stands for
 * this authenticated generation, `pending` when another live owner holds the scope, or the
 * bound outcome (`exact`, `rewind`, `history`, `first`) with its #1745 `resumeRequirement`.
 */
export async function resolveResumeAfterLoss(
  db: Pick<Db, "select">,
  scope: {
    companyId: string;
    issueId: string;
    agentId: string;
    conversationSessionGeneration: number;
    currentRunId?: string | null;
  },
): Promise<ResumeAfterLossDecision> {
  const candidates = await db
    .select({
      id: heartbeatRuns.id,
      status: heartbeatRuns.status,
      finishedAt: heartbeatRuns.finishedAt,
      createdAt: heartbeatRuns.createdAt,
      contextSnapshot: heartbeatRuns.contextSnapshot,
      runnerProfileJson: heartbeatRuns.runnerProfileJson,
    })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, scope.companyId),
        eq(heartbeatRuns.agentId, scope.agentId),
        eq(heartbeatRuns.nativeIssueId, scope.issueId),
        sql`${heartbeatRuns.runnerProfileJson} ? ${NATIVE_MIDTURN_BOX_LOSS_KEY}`,
      ),
    )
    .orderBy(desc(heartbeatRuns.finishedAt), desc(heartbeatRuns.createdAt))
    .limit(8);

  const matching = candidates
    .map(row => ({ row, disposition: readNativeMidTurnBoxLoss(row.runnerProfileJson) }))
    .find(
      item =>
        item.disposition !== null &&
        item.disposition.conversationSessionGeneration === scope.conversationSessionGeneration,
    );
  if (!matching?.disposition) return { kind: "ordinary" };
  const { row: lostRow, disposition } = matching;

  // K3: a consumer that failed before ever reaching confirmed authority (session.resumed / turn.accepted / turn.started)
  // does NOT consume the loss fact, so the next run D still crosses B to R instead of hitting gate 1 stuck.
  if (disposition.consumedByRunId && disposition.consumedByRunId !== scope.currentRunId) {
    const [consumer] = await db
      .select({ id: heartbeatRuns.id, status: heartbeatRuns.status })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, scope.companyId),
          eq(heartbeatRuns.id, disposition.consumedByRunId),
        ),
      )
      .limit(1);
    const consumerConfirmed =
      consumer?.status === "running" ||
      consumer?.status === "succeeded" ||
      (consumer != null &&
        (await db
          .select({ id: heartbeatRunEvents.id })
          .from(heartbeatRunEvents)
          .where(
            and(
              eq(heartbeatRunEvents.companyId, scope.companyId),
              eq(heartbeatRunEvents.runId, consumer.id),
              inArray(heartbeatRunEvents.eventType, ["session.resumed", "turn.accepted", "turn.started"]),
            ),
          )
          .limit(1)).length > 0);
    if (consumerConfirmed) {
      return { kind: "ordinary" };
    }
  }

  // If a newer run already succeeded in this generation after B finished, incident is superseded.
  if (lostRow.finishedAt) {
    const laterSucceeded = await db
      .select({ id: heartbeatRuns.id, contextSnapshot: heartbeatRuns.contextSnapshot })
      .from(heartbeatRuns)
      .where(
        and(
          eq(heartbeatRuns.companyId, scope.companyId),
          eq(heartbeatRuns.agentId, scope.agentId),
          eq(heartbeatRuns.nativeIssueId, scope.issueId),
          eq(heartbeatRuns.status, "succeeded"),
          gt(heartbeatRuns.finishedAt, lostRow.finishedAt),
        ),
      )
      .limit(8);
    if (
      laterSucceeded.some(
        r => readConversationGeneration(r.contextSnapshot) === scope.conversationSessionGeneration,
      )
    ) {
      return { kind: "ordinary" };
    }
  }

  // G1: only a RUNNING other owner counts as active (never 'queued', so queued followers cannot deadlock).
  const activeRuns = await db
    .select({ id: heartbeatRuns.id })
    .from(heartbeatRuns)
    .where(
      and(
        eq(heartbeatRuns.companyId, scope.companyId),
        eq(heartbeatRuns.agentId, scope.agentId),
        eq(heartbeatRuns.nativeIssueId, scope.issueId),
        inArray(heartbeatRuns.status, RUNNING_OWNER_STATUSES),
        scope.currentRunId ? ne(heartbeatRuns.id, scope.currentRunId) : undefined,
      ),
    )
    .limit(1);
  if (activeRuns[0]) {
    return { kind: "pending", reason: "active_owner", ownerRunId: activeRuns[0].id };
  }

  // If B's own finalizer lease is still live, wait (`pending`).
  const [finalizer] = await db
    .select({
      leaseOwner: nativeRunFinalizations.leaseOwner,
      leaseExpiresAt: nativeRunFinalizations.leaseExpiresAt,
    })
    .from(nativeRunFinalizations)
    .where(
      and(
        eq(nativeRunFinalizations.companyId, scope.companyId),
        eq(nativeRunFinalizations.issueId, scope.issueId),
        eq(nativeRunFinalizations.runId, disposition.lostRunId),
      ),
    )
    .limit(1);
  if (finalizer?.leaseOwner && finalizer.leaseExpiresAt && finalizer.leaseExpiresAt.getTime() > Date.now()) {
    return { kind: "pending", reason: "finalizer_owner_active", ownerRunId: disposition.lostRunId };
  }

  return {
    kind: disposition.outcome.kind,
    disposition,
    outcome: disposition.outcome,
    resumeRequirement: resumeRequirementForLossDecision(disposition),
  };
}

function formatRunLink(runId: string): string {
  const short = runId.slice(0, 8);
  return `[turn ${short}](#run-${runId})`;
}

function formatInputLink(item: InterruptedInputRecord): string {
  const label = item.kind === "wake" ? "message" : item.kind === "queued" ? "queued message" : "steer";
  const rev = item.revision ? `@${item.revision}` : "";
  if (item.kind === "steer" && !item.href && item.id.startsWith("steer-")) {
    return item.sourceSeq !== undefined ? `steer (event #${item.sourceSeq})` : `steer (${item.id})`;
  }
  const href = item.href ?? `#comment-${item.id}`;
  return `[${label} #${item.id.slice(0, 8)}${rev}](${href})`;
}

/** §0 + G8: Exact person-facing incident notice using links (not bare UUIDs) for turns and interrupted inputs. */
export function formatMidTurnPersonNotice(
  disposition: NativeMidTurnBoxLossDisposition,
  options: { nextMessageAlreadySaved?: boolean; fileStatus?: string } = {},
): string {
  const { outcome, interruptedInputs, logicalPredecessorRunId } = disposition;
  const outcomeLine =
    outcome.kind === "exact"
      ? `We'll continue from the last completed turn, ${formatRunLink(outcome.targetRunId)}.`
      : outcome.kind === "rewind"
        ? `We're going back to ${formatRunLink(outcome.targetRunId)}. The save for ${logicalPredecessorRunId ? formatRunLink(logicalPredecessorRunId) : "the last turn"} couldn't be used. ${outcome.skippedCompletedRunIds.length} completed turn(s) after ${formatRunLink(outcome.targetRunId)} (${outcome.skippedCompletedRunIds.map(formatRunLink).join(", ")}) are still visible here but aren't in the restored session. Files are also back at ${formatRunLink(outcome.targetRunId)}.`
        : outcome.kind === "history"
          ? `No usable conversation save remains. We're starting a new session from this task's history, not restoring the old session. Some context may be missing. ${options.fileStatus ?? "Workspace files are from the newest verified save."}`
          : `The first turn didn't finish. There's no earlier answer to restore. Your next message starts the conversation. ${options.fileStatus ?? ""}`.trim();

  const interruptedList = interruptedInputs.length
    ? `Interrupted, not resent: ${interruptedInputs.map(formatInputLink).join(", ")}. `
    : "";
  const resendGuidance = options.nextMessageAlreadySaved
    ? "Your next message is saved; you don't need to send it again."
    : "Resend only what you still want, or ask something else.";

  return `The machine was lost before this turn finished. ${outcomeLine} ${interruptedList}Unsaved edits may be missing. Outside actions may already have happened. ${resendGuidance}`;
}

/** §0 Exact agent-facing server notice before C's input (T/native-session-runtime.ts:3275 wording, no rerun). */
export function formatMidTurnAgentNotice(
  disposition: NativeMidTurnBoxLossDisposition,
  options: { fileStatus?: string } = {},
): string {
  const { outcome, interruptedInputs, logicalPredecessorRunId } = disposition;
  const outcomeLine =
    outcome.kind === "exact"
      ? `Continuing from the last completed turn (${outcome.targetRunId}).`
      : outcome.kind === "rewind"
        ? `Rewound to completed turn ${outcome.targetRunId}; save for ${logicalPredecessorRunId ?? "latest turn"} was unusable. Skipped completed turn(s) still visible in task history: ${outcome.skippedCompletedRunIds.join(", ")}. Files restored to ${outcome.targetRunId}.`
        : outcome.kind === "history"
          ? `No usable conversation save remained; started a new session with task history as background only. ${options.fileStatus ?? ""}`.trim()
          : `The first turn did not finish; starting fresh with this input. ${options.fileStatus ?? ""}`.trim();

  const interruptedList = interruptedInputs.length
    ? `Interrupted inputs (do not act on these unless newly requested): ${interruptedInputs
        .map(item => `${item.kind}:${item.id}${item.revision ? `@${item.revision}` : ""}`)
        .join(", ")}. `
    : "";

  return (
    `[Server Notice — Machine Lost Mid-Turn] ${outcomeLine} ${interruptedList}` +
    "The machine was lost. Commands and edits may be gone; outside actions may already have happened. " +
    "Do not repeat completed work. Before you repeat an action with external effects, such as a push, a message or a deployment, " +
    "check whether it already took effect. If you cannot determine that, report the specific blocker. Act on the new input, not the interrupted ones."
  );
}

/** Build the host branch binding object for C's `runner_profile_json.piHistoryBranchBinding`. */
export function buildPiHistoryBranchBinding(input: {
  disposition: NativeMidTurnBoxLossDisposition;
  successorRunId: string;
  settledReceipt?: PiHistorySettledReceiptClaim | null;
  recordedAt?: string;
}): PiHistoryBranchBinding | null {
  const { disposition, successorRunId } = input;
  const { outcome } = disposition;
  if (outcome.kind !== "exact" && outcome.kind !== "rewind") return null;
  return {
    schema: PI_HISTORY_BRANCH_BINDING_SCHEMA,
    companyId: disposition.companyId,
    agentId: disposition.agentId,
    issueId: disposition.issueId,
    successorRunId,
    lostRunId: disposition.lostRunId,
    decision: outcome.kind,
    baseRunId: outcome.targetRunId,
    normalizedSessionId: outcome.sessionId,
    providerSessionId: outcome.providerSessionId,
    backupId: outcome.backupId,
    manifestSha256: outcome.manifestSha256,
    settledReceipt: input.settledReceipt ?? null,
    excludedLostRunIds: [...disposition.excludedLostRunIds],
    skippedCompletedRunIds: outcome.kind === "rewind" ? [...outcome.skippedCompletedRunIds] : [],
    recordedAt: input.recordedAt ?? new Date().toISOString(),
  };
}

/** Persist C's host branch binding write-once on `heartbeat_runs.runner_profile_json` (immutable once set). */
export async function persistPiHistoryBranchBinding(
  db: Pick<Db, "update">,
  binding: PiHistoryBranchBinding,
): Promise<void> {
  await db
    .update(heartbeatRuns)
    .set({
      runnerProfileJson: sql`(case when jsonb_typeof(${heartbeatRuns.runnerProfileJson}) = 'object' then ${heartbeatRuns.runnerProfileJson} else '{}'::jsonb end) || ${JSON.stringify({ [PI_HISTORY_BRANCH_BINDING_KEY]: binding })}::jsonb`,
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(heartbeatRuns.id, binding.successorRunId),
        eq(heartbeatRuns.companyId, binding.companyId),
        eq(heartbeatRuns.agentId, binding.agentId),
        sql`not (coalesce(${heartbeatRuns.runnerProfileJson}, '{}'::jsonb) ? ${PI_HISTORY_BRANCH_BINDING_KEY})`,
      ),
    );
}

/** Parse and validate a full settled receipt claim (`receipt: { key, sha256, versionId }`). */
export function parsePiHistorySettledReceiptClaim(
  raw: unknown,
  expectedProviderSessionId: string,
): PiHistorySettledReceiptClaim | null {
  const v = record(raw);
  const rcpt = record(v.receipt);
  if (
    typeof v.runId !== "string" ||
    !v.runId ||
    typeof rcpt.key !== "string" ||
    !rcpt.key ||
    typeof rcpt.sha256 !== "string" ||
    !/^[a-f0-9]{64}$/.test(rcpt.sha256) ||
    typeof rcpt.versionId !== "string" ||
    !rcpt.versionId ||
    (v.sessionId !== undefined && v.sessionId !== expectedProviderSessionId) ||
    typeof v.end !== "number" ||
    !Number.isSafeInteger(v.end) ||
    v.end <= 0 ||
    typeof v.throughSha256 !== "string" ||
    !/^[a-f0-9]{64}$/.test(v.throughSha256) ||
    typeof v.leafId !== "string" ||
    !v.leafId
  ) {
    return null;
  }
  const part =
    typeof v.part === "number" && Number.isSafeInteger(v.part) && v.part >= 2 ? v.part : undefined;
  return {
    runId: v.runId,
    ...(part !== undefined ? { part } : {}),
    receipt: {
      key: rcpt.key,
      sha256: rcpt.sha256,
      versionId: rcpt.versionId,
    },
    end: v.end,
    throughSha256: v.throughSha256,
    leafId: v.leafId,
  };
}
