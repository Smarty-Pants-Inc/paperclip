/**
 * #25981 fault (b): the product's Retry is accepted (202) but PARKS behind its own hold.
 *
 * A run finished its work and its result was accepted, but saving its files failed, so its native finalization ended in
 * terminal_failure and a system-owned export hold (native_workspace_sync_out_retry_exhausted) carries the save as a
 * systemRecovery record. A person fixes the cause and presses Retry. The Retry's wake must then either save the files
 * and apply the accepted result, or end in a definite, named refusal. It must never park as `deferred_issue_execution`
 * behind "finalizing_saved_result" with canRetry false: nothing can finish a terminal_failure finalization by waiting
 * (explicit-native-continuation.ts), so every Retry would re-park for ever.
 *
 * The stuck shape below is one the code proves reachable: the record's retries are spent while its deadline is still
 * ahead. The sweep reserves no attempt (system-recovery-state.ts reserveSystemRecoveryAttempt) and exhausts the record
 * only when the deadline has passed (workspace-recovery.ts), and a Retry renews only an *exhausted* record (task-retry.ts).
 */
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import request from "supertest";
import { describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { heartbeatService } from "./heartbeat.js";
import { SYSTEM_RECOVERY_MAX_RETRIES, readSystemRecovery } from "./system-recovery-state.js";
import { readWorkspaceRecovery } from "./workspace-recovery-receipt.js";
import { taskInterruptionPresentation } from "./task-interruption-presentation.js";
import { finalizeNativeRun } from "./native-runtime/native-run-finalizer.js";
import { acceptedRemoteExport, action, db, receiptOnlyRecoveryApp, recoverRunHolds, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("a Retry of a run whose saved files could not be saved", () => {
  useWorkspaceRecoveryFixture(targets);

  /** The save failed until its retries ran out, with the recovery window still open. */
  async function spentRetriesFixture() {
    const f = await acceptedRemoteExport();
    const recovery = readSystemRecovery((await action(f.actionId)).evidence)!;
    const spent = { ...recovery, revision: recovery.revision + 1, state: "scheduled" as const, attempts: SYSTEM_RECOVERY_MAX_RETRIES + 1,
      retriesUsed: SYSTEM_RECOVERY_MAX_RETRIES, nextAttemptAt: null, firstFailureAt: Date.now() - 60_000,
      deadlineAt: Date.now() + 6 * 3_600_000, failure: { code: "export_interrupted", retryClass: "retry_transient" as const,
        evidenceFingerprint: "spent" } };
    await db.update(issueRecoveryActions).set({ evidence: { ...(await action(f.actionId)).evidence, systemRecovery: spent } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", failureCode: "native_workspace_sync_out_retry_exhausted" })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    return f;
  }
  const retry = async (f: { issueId: string; runId: string }) => (await request(receiptOnlyRecoveryApp()).post(`/api/issues/${f.issueId}/retry`)
    .send({ observedRunId: f.runId, idempotencyKey: randomUUID() }).expect(202)).body as { requestId: string };
  const retryWake = async (f: { companyId: string; issueId: string }, requestId: string) =>
    (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, requestId)))[0]!;

  it("saves the files and applies the accepted result once the cause is cleared, instead of parking", async () => {
    const f = await spentRetriesFixture();
    // The sweep itself moves nothing: this is the stuck shape.
    await recoverRunHolds(f.input);
    expect(readSystemRecovery((await action(f.actionId)).evidence)).toMatchObject({ state: "scheduled", retriesUsed: SYSTEM_RECOVERY_MAX_RETRIES });
    const issue = (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;

    // The person's Retry, the cause now cleared (the save passes).
    const accepted = await retry(f);
    await recoverRunHolds(f.input);
    await heartbeatService(db).resumeTaskRetry(f.companyId, accepted.requestId);

    expect((await retryWake(f, accepted.requestId)).status, "the Retry's wake does not park behind its own hold").not.toBe("deferred_issue_execution");
    expect(readWorkspaceRecovery((await action(f.actionId)).evidence)?.status).toBe("recovered");
    await finalizeNativeRun({ db, runId: f.runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]).toMatchObject({ status: "done", executionRunId: null, checkoutRunId: null });
    expect((await run(f.runId)).status).toBe("succeeded");
  }, 60_000);

  it("leaves no parked wake and says why when the save still cannot pass", async () => {
    const f = await spentRetriesFixture();
    const target = targets.get(f.lease.id)!;
    target.runner!.syncOut = async () => { throw new Error("remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation"); };
    const accepted = await retry(f);
    await recoverRunHolds(f.input);
    await heartbeatService(db).resumeTaskRetry(f.companyId, accepted.requestId);
    const parked = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))
      .filter(wake => wake.status === "deferred_issue_execution"
        && (wake.payload?.executionWait as { reason?: string } | undefined)?.reason === "finalizing_saved_result");
    expect(parked, "no Retry parks behind finalizing_saved_result").toEqual([]);
    const issue = (await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!;
    expect(await taskInterruptionPresentation(db, issue)).toMatchObject({ canRetry: true });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!.status).not.toBe("running");
  }, 60_000);

  it("does not park behind a finished recovery record that no verified repair backs", async () => {
    const f = await acceptedRemoteExport();
    const recovery = readSystemRecovery((await action(f.actionId)).evidence)!;
    await db.update(issueRecoveryActions).set({ evidence: { ...(await action(f.actionId)).evidence,
      systemRecovery: { ...recovery, revision: recovery.revision + 1, state: "complete" as const } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure" }).where(eq(nativeRunFinalizations.runId, f.runId));
    const accepted = await retry(f);
    await heartbeatService(db).resumeTaskRetry(f.companyId, accepted.requestId);
    // A refusal that names its action may wait on the task, because another Retry replaces it. "Finalizing" may not:
    // a terminal_failure finalization is finished by nothing, and it withdraws Retry.
    const wake = await retryWake(f, accepted.requestId);
    expect((wake.payload?.executionWait as { reason?: string } | undefined)?.reason).not.toBe("finalizing_saved_result");
  }, 60_000);
});
