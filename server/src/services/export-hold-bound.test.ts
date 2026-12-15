import { execFileSync } from "node:child_process";
import { randomUUID } from "node:crypto";
import { rm, writeFile } from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { environmentLeases, environments, executionWorkspaces, issueRecoveryActions, issues, issueThreadInteractions } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease } from "@paperclipai/shared";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { HELD_RECOVERY_BOUND_MS, heldRecoveryStopAt } from "./held-recovery-stop-at.js";
import { requestTaskRetry } from "./task-retry.js";
import { saveRemoteWorkspace } from "./remote-workspaces.js";
import { exhaustedSystemRecoveryAction, readSystemRecovery, SYSTEM_RECOVERY_WINDOW_MS } from "./system-recovery-state.js";
import { nextWorkspaceRecoveryAt } from "./system-recovery.js";
import { RETAINED_SOURCE_FALLBACK_OUTCOME } from "./workspace-recovery-fallback.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";
import { acceptedRemoteExport, action, connectionString, db, recoverRunHolds, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

// The fixture's local sandbox targets, by lease: they run the sandbox's commands in its local directory.
const targets = new Map<string, AdapterSandboxExecutionTarget>();

const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

// An accepted native result whose workspace copy-back kept failing: the run's
// export-repair hold (native_workspace_sync_out_retry_exhausted), adopted by
// saved-work recovery, which spent every retry inside its window and handed
// the hold to the board ("Press Retry"). Nothing else ever settles it: it is
// neither a refused source nor a superseded result, so the task waits on a
// person indefinitely. Real PostgreSQL, the real recovery worker and fallback.
describe("an export-repair hold whose saving gave up", () => {
  useWorkspaceRecoveryFixture(targets);
  beforeEach(() => {
    vi.stubEnv("DATABASE_URL", connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "64".repeat(32));
  });
  afterEach(() => { vi.unstubAllEnvs(); });

  /** A live hold's saving gave up on a Git operation the save does not carry (2 attempts), or on a transient
   * failure after every retry. */
  const failures = {
    git_refusal: { attempts: 2, retriesUsed: 1, failure: { code: "export_interrupted" as const, retryClass: "user_action_required" as const,
      evidenceFingerprint: "g".repeat(64), cause: { label: "git_operation_in_progress", code: null, status: null } } },
    transient: { attempts: 6, retriesUsed: 5, failure: { code: "export_interrupted" as const, retryClass: "retry_transient" as const,
      evidenceFingerprint: "e".repeat(64) } },
  };
  async function exhaustedExportHold(deadlineAt: number, kind: keyof typeof failures = "git_refusal") {
    const f = await acceptedRemoteExport("retained");
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
    const checkpoint = await saveRemoteWorkspace({ db, workspace: await workspace(f.workspaceId), runId: f.runId,
      lease: lease as EnvironmentLease, target: targets.get(f.lease.id)!, assertOwned: async () => {}, boundary: "checkpoint" });
    await db.update(executionWorkspaces).set({ providerRef: f.remote }).where(eq(executionWorkspaces.id, f.workspaceId));
    await writeFile(path.join(f.remote, "unsaved.txt"), "work the copy-back never saved\n");
    // The run's terminal failure blocked the task.
    const finished = (await run(f.runId)).finishedAt!;
    await db.update(issues).set({ status: "blocked", blockedTransitionAt: new Date(finished.getTime() + 100) })
      .where(eq(issues.id, f.issueId));
    await db.update(issueRecoveryActions).set({ createdAt: finished }).where(eq(issueRecoveryActions.id, f.actionId));
    const current = await action(f.actionId);
    const state = readSystemRecovery(current.evidence)!;
    const exhausted = { ...state, revision: state.revision + 7, phase: "preserve_files" as const, state: "exhausted" as const,
      attemptId: randomUUID(), firstFailureAt: deadlineAt - SYSTEM_RECOVERY_WINDOW_MS, deadlineAt, nextAttemptAt: null,
      ...failures[kind] };
    const message = exhaustedSystemRecoveryAction(exhausted, current.evidence);
    await db.update(issueRecoveryActions).set({ ownerType: "board", nextAction: message, evidence: { ...current.evidence,
      systemRecovery: exhausted, workspaceRecovery: { schema: "paperclip.workspace-recovery.v1", runId: f.runId,
        status: "blocked", stage: "restoring_files", attempt: 6, attemptLimit: 6, retryable: true, requestIds: [], message } } })
      .where(eq(issueRecoveryActions.id, f.actionId));
    return { ...f, snapshotId: checkpoint.snapshotId };
  }
  /** The provider boundary only: a sandbox environment driver that runs the sandbox's commands locally. The real
   * execution-target resolver builds the target and reaches the sandbox through it. */
  const sandboxRuntime = async (f: Awaited<ReturnType<typeof exhaustedExportHold>>) => {
    await db.update(environments).set({ config: { provider: "fake" } }).where(eq(environments.id, f.lease.environmentId!));
    return environmentRuntimeService(db, { drivers: [{ driver: "sandbox",
      acquireRunLease: async () => { throw new Error("no new lease in recovery"); }, releaseRunLease: async () => null,
      resumeRunLease: f.runtime.resumeRunLease, retryPendingSandboxTeardown: f.runtime.retryPendingSandboxTeardown,
      resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: ["environmentSyncIn", "environmentSyncOut"],
        declared: null, narrowing: null }),
      supportsSync: () => true,
      execute: async input => targets.get(input.lease.id)!.runner!.execute({ command: input.command, args: input.args, cwd: input.cwd,
        env: input.env, stdin: input.stdin, timeoutMs: input.timeoutMs }),
      syncIn: async input => targets.get(input.lease.id)!.runner!.syncIn!(input.operations, { minimumTimeoutMs: input.minimumTimeoutMs }),
      syncOut: async input => targets.get(input.lease.id)!.runner!.syncOut!(input.operations, { minimumTimeoutMs: input.minimumTimeoutMs }),
    }] });
  };
  const worker = async (f: Awaited<ReturnType<typeof exhaustedExportHold>>) => {
    const work = await reconcileRetainedWorkspaces(db, await sandboxRuntime(f), async () => undefined, true);
    await Promise.all(work ?? []);
  };

  it.each([["a Git operation the save does not carry", "git_refusal"], ["a transient failure after every retry", "transient"]] as const)(
    "saving gave up on %s: continues from the last save once its recovery bound has passed, the unsaved files attached", async (_why, kind) => {
    const f = await exhaustedExportHold(Date.now() - 60_000, kind);
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(f.actionId);
    expect(await nextWorkspaceRecoveryAt(db), "the recovery worker is due for it").toBeLessThanOrEqual(Date.now());
    await worker(f);
    const settled = await action(f.actionId);
    expect(settled).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME });
    expect(settled.evidence.executionReconciliation).toMatchObject({ runId: f.runId,
      retainedSourceFallback: { outcome: RETAINED_SOURCE_FALLBACK_OUTCOME, snapshotId: f.snapshotId, quarantine: { state: "captured" } } });
    expect(String(settled.nextAction)).toMatch(/could not save the previous run's unsaved files, so the task continues from the last saved version/);
    expect(await getExecutionBlocker(db, f.companyId, f.issueId), "nothing holds the task").toBeNull();
    expect((await db.select().from(issues).where(eq(issues.id, f.issueId)))[0]!.status).toBe("todo");
  }, 60_000);

  it("saving gave up on a rebase stopped in the sandbox: the unsaved files are captured without the repository metadata, then it continues", async () => {
    const f = await exhaustedExportHold(Date.now() - 60_000);
    // A real Git rebase stopped on a conflict in the sandbox: the state the save refused.
    const env = { ...process.env, GIT_AUTHOR_NAME: "Worker", GIT_AUTHOR_EMAIL: "worker@example.test", GIT_COMMITTER_NAME: "Worker",
      GIT_COMMITTER_EMAIL: "worker@example.test", GIT_CONFIG_NOSYSTEM: "1", HOME: f.remote };
    const git = (...args: string[]) => execFileSync("git", args, { cwd: f.remote, env, stdio: "pipe" });
    git("init", "-q");
    await writeFile(path.join(f.remote, "count.md"), "1\n"); git("add", "count.md"); git("commit", "-q", "-m", "base");
    const base = git("rev-parse", "--abbrev-ref", "HEAD").toString().trim();
    git("checkout", "-q", "-b", "topic");
    await writeFile(path.join(f.remote, "count.md"), "1\n2 from topic\n"); git("commit", "-q", "-am", "topic");
    git("checkout", "-q", base);
    await writeFile(path.join(f.remote, "count.md"), "1\n2 from base\n"); git("commit", "-q", "-am", "base 2");
    git("checkout", "-q", "topic");
    expect(() => git("rebase", base), "the rebase stops on its conflict").toThrow();
    expect(execFileSync("git", ["rev-parse", "--git-path", "rebase-merge"], { cwd: f.remote, env }).toString().trim()).toBe(".git/rebase-merge");
    await worker(f);
    const settled = await action(f.actionId);
    expect(settled).toMatchObject({ status: "resolved", outcome: "restored", resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME });
    expect(settled.evidence.executionReconciliation, "the unsaved files are attached")
      .toMatchObject({ retainedSourceFallback: { quarantine: { state: "captured" } } });
    expect(await getExecutionBlocker(db, f.companyId, f.issueId), "nothing holds the task").toBeNull();
  }, 60_000);

  it("saving gave up and the unsaved files cannot be read: it keeps waiting, never continued without them", async () => {
    const f = await exhaustedExportHold(Date.now() - 60_000);
    // The sandbox's files are gone, so they cannot be read and attached.
    await rm(f.remote, { recursive: true, force: true });
    await worker(f);
    const held = await action(f.actionId);
    expect(held.status, "not continued from the last save without the unsaved files").toBe("active");
    expect(held.evidence.executionReconciliation, "not continued").toBeUndefined();
    expect(held.evidence.retainedSourceFallbackCheck, "checked again later").toMatchObject({ reason: "unsaved_files_unreadable",
      nextCheckAt: expect.any(Number) });
    expect((await getExecutionBlocker(db, f.companyId, f.issueId))?.recoveryActionId).toBe(f.actionId);
  }, 60_000);

  it("with no deadline recorded, its bound is its first failure plus the window: the time the task page shows", async () => {
    const f = await exhaustedExportHold(Date.now() - 60_000, "transient");
    const current = await action(f.actionId);
    const state = readSystemRecovery(current.evidence)!;
    const firstFailureAt = Date.now() - HELD_RECOVERY_BOUND_MS - 60_000;
    await db.update(issueRecoveryActions).set({ evidence: { ...current.evidence,
      systemRecovery: { ...state, firstFailureAt, deadlineAt: null } } }).where(eq(issueRecoveryActions.id, f.actionId));
    expect(heldRecoveryStopAt((await action(f.actionId)).evidence), "the task page's stop time").toBe(firstFailureAt + HELD_RECOVERY_BOUND_MS);
    expect(await nextWorkspaceRecoveryAt(db), "the recovery worker is due for it").toBeLessThanOrEqual(Date.now());
    await worker(f);
    expect(await action(f.actionId)).toMatchObject({ status: "resolved", resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME });
  }, 60_000);

  it.each([["a question waits for the board", "question"], ["the task is in review", "review"]] as const)(
    "past its bound, it does not continue while %s", async (_why, decision) => {
    const f = await exhaustedExportHold(Date.now() - 60_000);
    if (decision === "question") await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "pending",
      payload: { version: 1, questions: [{ id: "keep", prompt: "Keep the unsaved files?", selectionMode: "single", required: true,
        options: [{ id: "yes", label: "Yes" }] }] } });
    else await db.update(issues).set({ status: "in_review" }).where(eq(issues.id, f.issueId));
    await worker(f);
    const held = await action(f.actionId);
    expect(held.status, "the board's decision comes first").toBe("active");
    expect(held.evidence.executionReconciliation, "not continued").toBeUndefined();
    expect(held.evidence.retainedSourceFallbackCheck, "checked again later").toMatchObject({
      reason: decision === "question" ? "question_pending" : "in_review", nextCheckAt: expect.any(Number) });
  }, 60_000);

  it("a person's Retry after the bound starts a new budget: while its save keeps failing, the hold is not settled on the old bound", async () => {
    const f = await exhaustedExportHold(Date.now() - 60_000, "transient");
    expect(heldRecoveryStopAt((await action(f.actionId)).evidence)).toBeLessThanOrEqual(Date.now());
    // The copy-back keeps failing on the new attempt too.
    targets.get(f.lease.id)!.runner!.syncOut = async () => { throw new Error("sandbox file transfer failed: connection reset"); };
    const before = readSystemRecovery((await action(f.actionId)).evidence)!;
    await requestTaskRetry({ db, companyId: f.companyId, issueId: f.issueId, actorId: "board", observedRunId: f.runId,
      idempotencyKey: randomUUID() });
    const environmentRuntime = await sandboxRuntime(f);
    for (let i = 0; i < 4; i++) { await recoverRunHolds({ ...f.input, environmentRuntime }); await worker(f); }
    const held = await action(f.actionId);
    expect(held.resolutionNote, "not continued from the last save on the old bound").not.toBe(RETAINED_SOURCE_FALLBACK_OUTCOME);
    expect(held.status).toBe("active");
    const state = readSystemRecovery(held.evidence)!;
    expect(state.generationId, "the Retry started a new generation").not.toBe(before.generationId);
    // Its stop, if any, is the new generation's own: never the old bound.
    const stopAt = heldRecoveryStopAt(held.evidence);
    expect(stopAt === null || stopAt > Date.now() + 25 * 60_000, JSON.stringify({ stopAt, state })).toBe(true);
  }, 60_000);

  it("keeps waiting before its bound, and the worker is due again exactly at the bound", async () => {
    const deadlineAt = Date.now() + 10 * 60_000;
    const f = await exhaustedExportHold(deadlineAt);
    await worker(f);
    const waiting = await action(f.actionId);
    expect(waiting).toMatchObject({ status: "active", ownerType: "board" });
    expect(readSystemRecovery(waiting.evidence)?.state).toBe("exhausted");
    expect(await nextWorkspaceRecoveryAt(db), "the worker returns when the bound passes").toBe(deadlineAt);
    expect(heldRecoveryStopAt(waiting.evidence), "the time the task page shows").toBe(deadlineAt);
  }, 60_000);
});
