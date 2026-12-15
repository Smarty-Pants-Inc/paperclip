import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { environmentLeases, environments, executionWorkspaces, issueRecoveryActions, issues } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease } from "@paperclipai/shared";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { getExecutionBlocker } from "./execution-blocker.js";
import { saveRemoteWorkspace } from "./remote-workspaces.js";
import { exhaustedSystemRecoveryAction, readSystemRecovery, SYSTEM_RECOVERY_WINDOW_MS } from "./system-recovery-state.js";
import { nextWorkspaceRecoveryAt } from "./system-recovery.js";
import { RETAINED_SOURCE_FALLBACK_OUTCOME } from "./workspace-recovery-fallback.js";
import { reconcileRetainedWorkspaces } from "./workspace-recovery.js";
import { acceptedRemoteExport, action, connectionString, db, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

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

  it("keeps waiting before its bound, and the worker is due again exactly at the bound", async () => {
    const deadlineAt = Date.now() + 10 * 60_000;
    const f = await exhaustedExportHold(deadlineAt);
    await worker(f);
    const waiting = await action(f.actionId);
    expect(waiting).toMatchObject({ status: "active", ownerType: "board" });
    expect(readSystemRecovery(waiting.evidence)?.state).toBe("exhausted");
    expect(await nextWorkspaceRecoveryAt(db), "the worker returns when the bound passes").toBe(deadlineAt);
  }, 60_000);
});
