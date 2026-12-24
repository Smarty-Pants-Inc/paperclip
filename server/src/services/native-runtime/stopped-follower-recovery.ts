import { and, eq, inArray, sql } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import { createNativeControllerRecovery, readNativeControllerRecovery } from "./native-controller-recovery.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { stoppedFollowerDidNoProviderWork } from "./stopped-follower.js";
import { workedAfter } from "./native-run-order.fork.js";
import type { DurablePrpCheckpoint, PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";

const object = (value: unknown): Record<string, unknown> =>
  value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};

/** The follower's journal holds no work command, or only the one completed run.attach that attached this run
 * to the session it restored (a warm follow-up after the warm window had closed: stoppedFollowerDidNoProviderWork
 * has already proved that journal is only that attach, Runner maintenance and pre-turn events). */
function onlyRestoredSessionAttach(journal: DurablePrpCheckpoint): boolean {
  if (journal.workCommandIds.length === 0) return true;
  if (journal.workCommandIds.length !== 1) return false;
  const [id] = journal.workCommandIds;
  return [...journal.records].some(([part, value]) => {
    if (!part.startsWith("command:")) return false;
    const command = object(JSON.parse(value));
    return command.commandId === id && command.type === "run.attach" && command.status === "completed";
  });
}

/**
 * Write the recovery record a stopped warm follow-up never wrote, so the next
 * run can restore the session it inherited. The follower took over the Runner
 * and was stopped before its first turn: its journal holds only the Stop's
 * drain and suspend, and the Runner is suspended under its identity. Called
 * only after the canonical restore refused that follower for the missing
 * record. Every proof must hold, else nothing is written and the refusal stands:
 * - the session's newest source is that follower (stoppedFollowerDidNoProviderWork);
 * - it inherited from a succeeded run of the same task and session that has a
 *   complete recovery record;
 * - its finalization ended by that Stop, with no result and no live lease;
 * - its journal names the same Runner and session as the predecessor's record, and holds no work command
 *   but, for a follow-up that restored the closed session, its own run.attach;
 * - its rebound checkpoint holds the predecessor's provider session;
 * - its admitted configuration digest equals the predecessor's recorded one.
 * The record is built from the follower's own checkpoint and journal, with the
 * predecessor's compatibility; every later restore check runs unchanged.
 */
export async function importStoppedFollowerRecovery(db: Db, input: {
  companyId: string; agentId: string; issueId: string; normalizedSessionId: string; currentRunId: string;
  configDigestOf: (admittedInput: unknown, recordedToolContractFingerprint?: unknown) => string | null;
}): Promise<boolean> {
  try {
    const [current] = await db.select({ createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.currentRunId))).limit(1);
    if (!current) return false;
    const source = await findNativeSessionResumeRun(db, { ...input, beforeCreatedAt: current.createdAt, includeProgressBarrier: true });
    if (!source || source.blockedByOpenPeer) return false;
    const follower = await stoppedFollowerDidNoProviderWork(db, { companyId: input.companyId, runId: source.id });
    if (!follower || follower.issueId !== input.issueId) return false;
    const written = await db.transaction(async tx => {
      const owners = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
        inArray(nativeRunFinalizations.runId, [source.id, follower.inheritedFromRunId]))).for("update");
      const owner = owners.find(row => row.runId === source.id);
      if (!owner || owner.phase !== "terminal_failure" || owner.failureCode !== "native_retry_cancelled"
        || owner.resultId || owner.leaseOwner) return false;
      const runs = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
        eq(heartbeatRuns.agentId, input.agentId), eq(heartbeatRuns.nativeIssueId, input.issueId),
        eq(heartbeatRuns.nativeSessionId, input.normalizedSessionId),
        inArray(heartbeatRuns.id, [source.id, follower.inheritedFromRunId]))).for("update");
      const run = runs.find(row => row.id === source.id), prior = runs.find(row => row.id === follower.inheritedFromRunId);
      // It was the follower's claim, not its place in the queue, that took over the completed writer.
      if (!run || !prior?.finishedAt || prior.status !== "succeeded"
        || !await workedAfter(tx, { companyId: input.companyId, runId: prior.id, otherRunId: run.id })) return false;
      const profile = object(run.runnerProfileJson), priorProfile = object(prior.runnerProfileJson);
      if (profile.nativeControllerRecovery != null) return false;
      const priorRecord = readNativeControllerRecovery(priorProfile.nativeControllerRecovery, priorProfile.sessionCheckpoint);
      if (!priorRecord?.checkpoint || priorRecord.checkpoint.runId !== prior.id
        || priorRecord.checkpoint.normalizedSessionId !== input.normalizedSessionId) return false;
      const journal = await loadNativeRunnerCheckpoint(tx, { companyId: input.companyId, issueId: input.issueId, runId: run.id });
      if (!journal || !onlyRestoredSessionAttach(journal)
        || journal.recoveryEvidence.runnerInstanceId !== priorRecord.checkpoint.runnerInstanceId
        || journal.recoveryEvidence.normalizedSessionId !== input.normalizedSessionId
        || run.runnerInstanceId !== priorRecord.checkpoint.runnerInstanceId) return false;
      const snapshot = object(profile.sessionCheckpoint), identity = object(snapshot.identity);
      if (identity.runId !== run.id || identity.companyId !== input.companyId || identity.agentId !== input.agentId
        || identity.issueId !== input.issueId || identity.sessionId !== input.normalizedSessionId
        || typeof snapshot.providerSessionId !== "string"
        || snapshot.providerSessionId !== object(priorProfile.sessionCheckpoint).providerSessionId) return false;
      if (input.configDigestOf(profile.nativeExecutionInput, profile.nativeToolContractFingerprint) !== priorRecord.configDigest) return false;
      const record = createNativeControllerRecovery(snapshot as unknown as PersistedNativeSession, {
        configDigest: priorRecord.configDigest, processConfigDigest: priorRecord.processConfigDigest ?? null,
      }, { runId: run.id, runnerInstanceId: journal.recoveryEvidence.runnerInstanceId, normalizedSessionId: input.normalizedSessionId });
      if (!readNativeControllerRecovery(record, snapshot)) return false;
      const updated = await tx.update(heartbeatRuns).set({ runnerProfileJson: { ...profile, nativeControllerRecovery: record }, updatedAt: new Date() })
        .where(and(eq(heartbeatRuns.id, run.id), sql`${heartbeatRuns.runnerProfileJson}->'nativeControllerRecovery' is null`))
        .returning({ id: heartbeatRuns.id });
      return updated.length === 1;
    });
    if (written) logger.info({ runId: input.currentRunId, sourceRunId: source.id, priorRunId: follower.inheritedFromRunId },
      "A follow-up stopped before its first turn now restores the session it inherited");
    return written;
  } catch {
    // The update binds the whole runner profile, so a database error can quote it: log no error text.
    logger.warn({ code: "stopped_follower_recovery_not_written", runId: input.currentRunId },
      "stopped follow-up recovery record was not written");
    return false;
  }
}
