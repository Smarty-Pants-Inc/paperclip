// Fork suite. A native turn that ends cancelled before its result is committed still leaves
// its files in the sandbox. Saving those files through workspace recovery must continue the
// task fresh from them, settle the system hold, and hand the task to its next run.
import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { activityLog, completionContracts, heartbeatRuns, issueRecoveryActions, issueThreadInteractions,
  issues, nativeRunFinalizations, nativeRunResults } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { useWorkspaceRecoveryFixture, action, db, run, seed } from "./__tests__/workspace-recovery-fixture.js";
import { reconcileNativeFinalizations } from "./native-runtime/native-finalization-reconciler.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";
import { adoptHistoricalWorkspaceRecoveries } from "./workspace-recovery-backfill.js";
import { readSystemRecovery } from "./system-recovery-state.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    actual.resolveEnvironmentExecutionTarget(input),
    resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

describe("a cancelled native result after workspace recovery (fork)", () => {
  useWorkspaceRecoveryFixture(targets);

  async function cancelledTurnWithFailedSaves(input: { terminal?: "cancelled" | "succeeded"; yielded?: boolean } = {}) {
    const f = await seed("native", true, "keep_running");
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    const contractId = randomUUID(), resultId = randomUUID();
    await db.insert(completionContracts).values({ id: contractId, companyId: f.companyId, issueId: f.issueId,
      revision: 1, schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: {},
      canonicalSha256: contractId, createdByActorType: "system", createdByActorId: "test" });
    const startedAt = new Date(Date.now() - 60_000);
    await db.update(heartbeatRuns).set({ status: "running", finishedAt: null, error: null, errorCode: null,
      nativePhase: "observed", completionContractId: contractId, completionContractSha256: contractId,
      startedAt, createdAt: new Date(startedAt.getTime() - 60_000), resultJson: {},
      contextSnapshot: { issueId: f.issueId, wakeReason: "issue_assigned" } }).where(eq(heartbeatRuns.id, f.runId));
    const terminal = input.terminal ?? "cancelled";
    await db.insert(nativeRunResults).values({ id: resultId, companyId: f.companyId, issueId: f.issueId, runId: f.runId,
      completionContractId: contractId, serverFingerprint: resultId, schemaStatus: "accepted", canonicalSha256: resultId,
      resultJson: { summary: terminal === "cancelled" ? "The Pi run stopped before it completed." : "Finished.",
        terminal: { runTerminalState: terminal, turnTerminalState: terminal,
          reportedWorkDisposition: input.yielded ? "yielded" : terminal === "cancelled" ? "needs_review" : "done" } } });
    await db.update(nativeRunFinalizations).set({ phase: "workspace_finalizing", resultId, attempt: 1, leaseOwner: null,
      leaseExpiresAt: null, failureCode: null, failureDetail: null, nextAttemptAt: null })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    await db.update(issues).set({ status: "in_progress", executionRunId: f.runId }).where(eq(issues.id, f.issueId));
    const target = targets.get(f.lease.id)!;
    const execute = target.runner!.execute;
    let failSaves = true;
    target.runner!.execute = async request => {
      if (failSaves) throw new Error("remote_workspace_save_interrupted");
      return execute(request);
    };
    for (let attempt = 0; attempt < 3; attempt++) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) })
        .where(eq(nativeRunFinalizations.runId, f.runId));
      await reconcileNativeFinalizations(db, [f.runId], { environmentRuntime: f.environmentRuntime,
        skipObsoletePolicyReviews: true, skipAutomaticCompletionReviews: true });
    }
    failSaves = false;
    return { ...f, resultId, contractId };
  }

  async function recover(f: Awaited<ReturnType<typeof cancelledTurnWithFailedSaves>>) {
    const onRecovered = vi.fn(async () => {});
    await Promise.all(await reconcileRetainedWorkspaces(db, f.environmentRuntime, onRecovered) ?? []);
    return { onRecovered };
  }

  it("adopts only the files hold when a cancelled run has both a files hold and a continuation hold", async () => {
    const f = await seed("native", true, "keep_running");
    await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.id, f.actionId));
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: null, error: null,
      finishedAt: new Date(), resultJson: { workspaceRestoreRecovery: {
        schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [f.lease.id] } } })
      .where(eq(heartbeatRuns.id, f.runId));
    const base = { companyId: f.companyId, sourceIssueId: f.issueId, kind: "active_run_watchdog" as const,
      ownerType: "system" as const, returnOwnerAgentId: (await run(f.runId)).agentId };
    const continuation = (await db.insert(issueRecoveryActions).values({ ...base,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${f.runId}`,
      status: "resolved", outcome: "blocked", resolvedAt: new Date(),
      evidence: { runId: f.runId, automaticRecovery: { policy: "preserve_without_replay_v1", replay: "blocked", runId: f.runId } },
      nextAction: "Reconciliation follows the cancelled turn." }).returning())[0]!;
    const files = (await db.insert(issueRecoveryActions).values({ ...base,
      cause: "native_workspace_sync_out_retry_exhausted", fingerprint: `native-workspace:${f.runId}`,
      status: "active", evidence: { runId: f.runId }, nextAction: "Saved work is pending recovery." }).returning())[0]!;
    await adoptHistoricalWorkspaceRecoveries(db);
    const [updatedContinuation] = await db.select().from(issueRecoveryActions)
      .where(eq(issueRecoveryActions.id, continuation.id));
    const [updatedFiles] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, files.id));
    const [updatedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(updatedContinuation!.evidence.systemRecovery).toBeUndefined();
    expect(updatedFiles!.evidence.systemRecovery).toMatchObject({ sourceRunId: f.runId, state: "scheduled" });
    expect(updatedRun!.resultJson?.systemRecoveryAdoption).toMatchObject({ actionId: files.id });
  }, 60_000);

  it("continues a cancelled turn fresh from its recovered files and settles the hold", async () => {
    const f = await cancelledTurnWithFailedSaves();
    const before = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, f.companyId));
    const active = before.find(h => h.cause === "native_workspace_sync_out_retry_exhausted")!;
    const { onRecovered } = await recover(f);
    const after = await action(active.id);
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
    expect(readSystemRecovery(after.evidence)?.state).toBe("complete");
    expect(after).toMatchObject({ status: "resolved", outcome: "restored",
      evidence: { freshContinuation: { sourceRunId: f.runId, trigger: "held_recovery" }, continuationDelivery: "pending" } });
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("todo");
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.continued_from_saved_work")))).toHaveLength(1);
  }, 60_000);

  it.each([{ terminal: "succeeded" as const, yielded: false }, { terminal: "succeeded" as const, yielded: true }])(
    "still resumes the saved result, unchanged (yielded=$yielded)", async ({ terminal, yielded }) => {
      const f = await cancelledTurnWithFailedSaves({ terminal, yielded });
      const active = (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
        eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted"))))[0]!;
      await recover(f);
      const after = await action(active.id);
      const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
      expect(readSystemRecovery(after.evidence)?.state).toBe("complete");
      expect(after.evidence.freshContinuation).toBeUndefined();
      expect(coordinator!.phase).not.toBe("terminal_failure");
      expect(coordinator!.recoveryHistory.some(entry => entry.kind === "preserved_result_finalization")).toBe(true);
      expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
      expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
        eq(activityLog.action, "issue.continued_from_saved_work")))).toHaveLength(0);
    }, 60_000);

  it("leaves a person's own block in place after the files are saved", async () => {
    const f = await cancelledTurnWithFailedSaves();
    await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "pending", payload: { questions: [] } } as unknown as typeof issueThreadInteractions.$inferInsert);
    const active = (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted"))))[0]!;
    await recover(f);
    const after = await action(active.id);
    expect(readSystemRecovery(after.evidence)?.state).toBe("complete");
    expect(after).toMatchObject({ status: "active" });
    expect(after.evidence.freshContinuation).toBeUndefined();
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.issueId, f.issueId)))).toHaveLength(1);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.continued_from_saved_work")))).toHaveLength(0);
  }, 60_000);

  it("does not continue a person's Stop after the files are saved", async () => {
    const f = await cancelledTurnWithFailedSaves();
    await db.update(heartbeatRuns).set({ status: "cancelled", resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "board-user" },
        reason: "Stopped by person", recordedAt: new Date().toISOString() }, personStop: { requestedAt: new Date().toISOString() } })}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    const active = (await db.select().from(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, f.companyId),
      eq(issueRecoveryActions.cause, "native_workspace_sync_out_retry_exhausted"))))[0]!;
    await recover(f);
    const after = await action(active.id);
    expect(readSystemRecovery(after.evidence)?.state).toBe("complete");
    expect(after).toMatchObject({ status: "active" });
    expect(after.evidence.freshContinuation).toBeUndefined();
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("blocked");
    expect(await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
      eq(heartbeatRuns.issueId, f.issueId)))).toHaveLength(1);
    expect(await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.companyId),
      eq(activityLog.action, "issue.continued_from_saved_work")))).toHaveLength(0);
  }, 60_000);
});
