import { and, eq, sql } from "drizzle-orm";
import { agentTaskSessions, heartbeatRuns, nativeRunResults, type Db, type issues } from "@paperclipai/db";
import { validatePrpStructuredRunResult, type PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { hasRetiredCaseHandoffContinuation } from "./native-session-resume.js";
import { nativeSha256 } from "./canonical.js";
import { recordedWorkAt, workedAfter } from "./native-run-order.fork.js";
import type { PaperclipControlPlaneBinding } from "./paperclip-control-plane-port.js";
import { readRunCancellation } from "../run-cancellation.js";
import { nativeCheckpointRunFailed } from "./native-accepted-outcome.js";
import { sharedAudienceSessionParams, type SharedAudienceCarry } from "../managed-ai-session-personal-use.js";

/** Prepared once by heartbeat; never copied into recovery metadata or receipts. */
export interface NativeTaskSessionPublicationContext {
  taskKey: string;
  adapterType: string;
  sessionParamsJson: Record<string, unknown> | null;
  /** An organization AI grant's conversation: the publication writes this run's audience record with the row. */
  sharedAudience?: SharedAudienceCarry;
  /**
   * Fork: what this run's session preparation decided about the task session row it read: its last run, and whether this
   * run's AI identity could have resumed it (taskSessionCredentialCompatible, the shared-audience rule included). Only then may
   * a stale row be taken over (staleTaskSessionReplaceable); absent, it never is.
   */
  staleTakeover?: { lastRunId: string | null; identityCompatible: boolean };
}

export const NATIVE_TASK_SESSION_PUBLICATION_KEY = "nativeTaskSessionPublication";
type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Outcome = "published" | "suppressed_reset" | "suppressed_newer" | "suppressed_authority" | "missing_stub" | "unsupported";
interface Receipt {
  schema: "paperclip.native-task-session-publication.v1";
  companyId: string;
  issueId: string;
  agentId: string;
  runId: string;
  taskKey: string;
  adapterType: string;
  sessionId: string;
  resultId: string;
  outcome: Outcome;
}

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}
const uuid = (value: unknown): value is string => typeof value === "string" && /^[a-f0-9]{8}(?:-[a-f0-9]{4}){3}-[a-f0-9]{12}$/i.test(value);
const outcomes: readonly string[] = ["published", "suppressed_reset", "suppressed_newer", "suppressed_authority", "missing_stub", "unsupported"];

function receiptFromProfile(profile: unknown): Receipt | null {
  const root = record(profile), value = record(root[NATIVE_TASK_SESSION_PUBLICATION_KEY]);
  if (value.schema !== "paperclip.native-task-session-publication.v1"
      || ![value.companyId, value.issueId, value.agentId, value.runId, value.sessionId, value.resultId].every(uuid)
      || typeof value.taskKey !== "string" || value.taskKey.length > 512
      || typeof value.adapterType !== "string" || !value.adapterType.length || value.adapterType.length > 128
      || !outcomes.includes(String(value.outcome)) || Object.keys(value).length !== 10) return null;
  const snapshot = record(root.sessionCheckpoint), identity = record(snapshot.identity);
  if (identity.runId !== value.runId || identity.companyId !== value.companyId || identity.issueId !== value.issueId
      || identity.agentId !== value.agentId || identity.sessionId !== value.sessionId) return null;
  return value as unknown as Receipt;
}

/** Only the exact server-written outcome may suppress heartbeat's late fallback. */
export function nativeTaskSessionPublicationHandled(profile: unknown, binding: {
  companyId: string; agentId: string; runId: string; taskKey: string; adapterType: string;
}): boolean {
  const receipt = receiptFromProfile(profile);
  return !!receipt && receipt.companyId === binding.companyId && receipt.agentId === binding.agentId
    && receipt.runId === binding.runId && receipt.taskKey === binding.taskKey
    && receipt.adapterType === binding.adapterType && ["published", "suppressed_reset", "suppressed_newer", "suppressed_authority", "missing_stub"].includes(receipt.outcome);
}

/**
 * An accepted failed result keeps its session as completeRun saves it. The status decision may schedule the task's
 * retry from the same commit, and completeRun can run long after it (a remote sandbox's teardown comes first): publish
 * the pointer here, before any retry can select a session.
 */
export function eligibleNativeTaskSessionPublication(snapshot: PersistedNativeSession): boolean {
  if (snapshot.activeTurnId != null || snapshot.pendingRuntimeRequests?.length) return false;
  return snapshot.goal == null && snapshot.semanticResult != null && snapshot.terminal?.runTerminalState === "succeeded"
    || snapshot.goal == null && snapshot.semanticResult != null && nativeCheckpointRunFailed(snapshot.terminal);
}

export type NativeTaskSessionPublicationRun = Pick<typeof heartbeatRuns.$inferSelect,
  "id" | "companyId" | "agentId" | "nativeIssueId" | "nativeSessionId" | "status" | "resultJson" | "contextSnapshot" | "startedAt" | "createdAt" | "runnerProfileJson">;
export type NativeTaskSessionPublicationIssue = Pick<typeof issues.$inferSelect,
  "id" | "companyId" | "executionRunId" | "conversationAgentId" | "conversationSessionGeneration">
  & Partial<Pick<typeof issues.$inferSelect, "assigneeAgentId">>;

/** The task session's configuration fingerprint (heartbeat/workspaces.ts SESSION_CONFIG_FINGERPRINT_KEY). */
function configFingerprint(params: unknown): string | null {
  const value = record(params).__paperclipConfigFingerprint;
  return typeof value === "string" && value.length > 0 ? value : null;
}

/**
 * Fork: a run outside the fresh-session fence (runner-goals.ts currentFreshSession) may still replace a task session
 * that nobody can resume: its saved fingerprint differs from this run's, so every run under the current configuration
 * resets it. It may only when nobody else can own the row: no run holds execution, the run is the assignee's, and the
 * earlier goal source is the same agent's terminal run on this task with no unfinished goal. Without this, every comment
 * on a blocked task whose row went stale starts another fresh session.
 */
async function staleTaskSessionReplaceable(tx: Transaction, input: {
  binding: PaperclipControlPlaneBinding;
  issue: NativeTaskSessionPublicationIssue;
  session: { goalSourceId: string | null; lastRunId: string | null; goalJson: unknown; sessionParamsJson: Record<string, unknown> | null };
  context: NativeTaskSessionPublicationContext;
}): Promise<boolean> {
  const { binding, issue, session, context } = input;
  // Within the saved session's identity only, and only the row this run's preparation read: another person's run that could not
  // have resumed it must never replace the writer's conversation.
  if (context.staleTakeover?.identityCompatible !== true || context.staleTakeover.lastRunId !== session.lastRunId) return false;
  // A run with no managed AI identity (the environment's own authentication) has nothing to compare, so preparation calls it
  // compatible; but a row it wrote carries no identity, and the writer's next managed run rejects that row
  // (managed-ai-session-personal-use.ts): a row saved under a managed identity is never taken over by such a run.
  if (session.sessionParamsJson?.paperclipAiCredentialIdentity != null
    && context.sessionParamsJson?.paperclipAiCredentialIdentity == null) return false;
  const stored = configFingerprint(session.sessionParamsJson), current = configFingerprint(context.sessionParamsJson);
  if (!stored || !current || stored === current) return false;
  if ((issue.executionRunId && issue.executionRunId !== binding.runId) || issue.assigneeAgentId !== binding.agentId) return false;
  if (session.goalJson != null && record(session.goalJson).status !== "complete") return false;
  if (!session.goalSourceId) return true;
  const priorRunId = session.goalSourceId.split(":").at(-1);
  if (!uuid(priorRunId)) return false;
  const [prior] = await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, priorRunId), eq(heartbeatRuns.companyId, binding.companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, binding.issueId),
  )).limit(1);
  return Boolean(prior && ["succeeded", "failed", "cancelled", "timed_out"].includes(prior.status));
}

export async function taskSessionLinkReplaceable(tx: Transaction, lastRunId: string | null, owner: {
  companyId: string; agentId: string; issueId: string; runId: string; startedAt: Date | null;
}): Promise<boolean> {
  // Fork: the pointer names the run that worked last. A start time kept from an earlier claim says nothing about it. Only
  // a prior run without a recorded turn or claim is still compared by its end: the two can't be ordered for certain.
  if (!lastRunId || lastRunId === owner.runId) return true;
  const [prior] = await tx.select({ companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId,
    issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId, finishedAt: heartbeatRuns.finishedAt,
    recorded: sql<boolean>`${recordedWorkAt()} is not null`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, owner.companyId), eq(heartbeatRuns.id, lastRunId))).limit(1);
  return Boolean(prior && prior.companyId === owner.companyId && prior.agentId === owner.agentId
    && (prior.nativeIssueId ?? prior.issueId) === owner.issueId && prior.finishedAt && owner.startedAt
    && (prior.recorded ? !await workedAfter(tx, { companyId: owner.companyId, runId: owner.runId, otherRunId: lastRunId })
      : prior.finishedAt <= owner.startedAt));
}

/** Caller holds coordinator → issue NO KEY UPDATE → run. This helper owns only
 * the task-row lock and UPDATE; never starts a transaction or creates a stub. */
export async function publishNativeTaskSessionInTransaction(tx: Transaction, input: {
  binding: PaperclipControlPlaneBinding;
  context: NativeTaskSessionPublicationContext;
  snapshot: PersistedNativeSession;
  run: NativeTaskSessionPublicationRun;
  issue: NativeTaskSessionPublicationIssue | null;
  resultId: string | null;
  recoveryReady?: boolean;
}): Promise<Receipt> {
  const { binding, context, snapshot, run, issue } = input;
  const existingReceipt = receiptFromProfile(run.runnerProfileJson);
  if (existingReceipt) {
    if (existingReceipt.companyId !== binding.companyId || existingReceipt.issueId !== binding.issueId
        || existingReceipt.agentId !== binding.agentId || existingReceipt.runId !== binding.runId
        || existingReceipt.sessionId !== snapshot.identity.sessionId || existingReceipt.taskKey !== context.taskKey
        || existingReceipt.adapterType !== context.adapterType || existingReceipt.resultId !== input.resultId) {
      throw new Error("native_task_session_publication_receipt_mismatch");
    }
    return existingReceipt;
  }
  if (record(run.runnerProfileJson)[NATIVE_TASK_SESSION_PUBLICATION_KEY] !== undefined) {
    throw new Error("native_task_session_publication_receipt_invalid");
  }
  if (!input.resultId) throw new Error("native_task_session_publication_result_missing");
  const [accepted] = await tx.select({ id: nativeRunResults.id, canonicalSha256: nativeRunResults.canonicalSha256,
    turnId: nativeRunResults.turnId }).from(nativeRunResults).where(and(
    eq(nativeRunResults.id, input.resultId), eq(nativeRunResults.runId, binding.runId),
    eq(nativeRunResults.companyId, binding.companyId), eq(nativeRunResults.issueId, binding.issueId),
    eq(nativeRunResults.completionContractId, binding.completionContractId), eq(nativeRunResults.schemaStatus, "accepted"),
  )).limit(1);
  if (!accepted) throw new Error("native_task_session_publication_result_mismatch");
  const receipt = (outcome: Outcome): Receipt => ({ schema: "paperclip.native-task-session-publication.v1",
    companyId: binding.companyId, issueId: binding.issueId, agentId: binding.agentId, runId: binding.runId,
    taskKey: context.taskKey, adapterType: context.adapterType, sessionId: snapshot.identity.sessionId,
    resultId: accepted.id, outcome });
  if (hasRetiredCaseHandoffContinuation(snapshot.semanticResult)) return receipt("unsupported");
  const validated = validatePrpStructuredRunResult(snapshot.semanticResult);
  if (!validated.ok || accepted.canonicalSha256 !== nativeSha256({
    binding, result: validated.result, terminal: snapshot.terminal, turnId: accepted.turnId ?? null,
  })) throw new Error("native_task_session_publication_result_mismatch");
  if (context.taskKey !== binding.issueId || input.recoveryReady === false) return receipt("unsupported");
  const cancellation = record(run.resultJson?.nativeCancellation), stop = readRunCancellation(run.resultJson);
  if (!issue || ["cancelled", "interrupted", "failed", "timed_out"].includes(run.status) || issue.companyId !== binding.companyId
      || run.resultJson?.startupCancellation || (stop?.source === "operator" && stop.expected)
      || (["run", "issue"].includes(String(cancellation.scope)) && ["pending", "acknowledged"].includes(String(cancellation.dispatchState)))
      || (issue.conversationAgentId && issue.conversationAgentId !== binding.agentId)) return receipt("suppressed_authority");
  if (issue.conversationAgentId
      && run.contextSnapshot?.conversationSessionGeneration !== issue.conversationSessionGeneration) return receipt("suppressed_reset");
  if (issue.executionRunId && issue.executionRunId !== binding.runId) return receipt("suppressed_newer");
  const [session] = await tx.select({ id: agentTaskSessions.id, goalSourceId: agentTaskSessions.goalSourceId,
    lastRunId: agentTaskSessions.lastRunId, goalJson: agentTaskSessions.goalJson,
    sessionParamsJson: agentTaskSessions.sessionParamsJson }).from(agentTaskSessions).where(and(
    eq(agentTaskSessions.companyId, binding.companyId), eq(agentTaskSessions.agentId, binding.agentId),
    eq(agentTaskSessions.adapterType, context.adapterType), eq(agentTaskSessions.taskKey, context.taskKey),
  )).for("update").limit(1);
  // Supported native turns synchronously project a stub before this terminal
  // snapshot. Absence can be an operator deletion; never recreate it later.
  if (!session) return receipt("missing_stub");
  const boundSources = [binding.sourceInstanceId, binding.controlPlaneSourceInstanceId]
    .filter((value): value is string => typeof value === "string" && value.length > 0)
    .map(source => `${source}:${binding.runId}`);
  // Fork: a stale row nobody else can own moves its goal source to this run, so the next run resuming this session follows it.
  const takeover = !session.goalSourceId || !boundSources.includes(session.goalSourceId);
  if (takeover && !await staleTaskSessionReplaceable(tx, { binding, issue, session, context })) return receipt("suppressed_newer");
  if (!await taskSessionLinkReplaceable(tx, session.lastRunId, { companyId: binding.companyId, agentId: binding.agentId,
    issueId: binding.issueId, runId: binding.runId, startedAt: run.startedAt })) return receipt("suppressed_newer");
  await tx.update(agentTaskSessions).set({
    sessionParamsJson: await sharedAudienceSessionParams(tx, { ...context.sessionParamsJson, sessionId: snapshot.identity.sessionId },
      context.sharedAudience, { companyId: binding.companyId, runId: binding.runId }),
    sessionDisplayId: snapshot.providerSessionId ?? snapshot.sessionId, lastRunId: binding.runId,
    ...(takeover && boundSources[0] ? { goalSourceId: boundSources[0] } : {}),
    lastError: null, updatedAt: new Date(),
  }).where(eq(agentTaskSessions.id, session.id));
  return receipt("published");
}
