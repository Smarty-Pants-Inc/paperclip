import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { environmentLeases, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { EnvironmentLease } from "@paperclipai/shared";
import { getExecutionBlocker } from "./execution-blocker.js";
import { deliverReconciledExecutions } from "./execution-recovery-resolution.js";
import { saveRemoteWorkspace } from "./remote-workspaces.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { RETAINED_SOURCE_FALLBACK_OUTCOME } from "./workspace-recovery-fallback.js";
import { acceptedRemoteExport, action, connectionString, db, run, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

// The fixture's sandbox stands in for the provider: its target is the local copy.
const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async importOriginal => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

const workspace = async (id: string) => (await db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, id)))[0]!;

/**
 * R0d RED5: a person stopped a run mid-turn while its sandbox was already gone.
 * The run's unsaved files cannot be verified, so the retained-source fallback
 * settles the file hold from the last save. The Stop stands: the stopped turn is
 * never re-run, and the task waits for the person's next message.
 */
describe("a person's Stop under the retained-source fallback", () => {
  useWorkspaceRecoveryFixture(targets);
  beforeEach(() => {
    vi.stubEnv("DATABASE_URL", connectionString);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "63".repeat(32));
  });
  afterEach(() => { vi.unstubAllEnvs(); });

  /** A run saved a checkpoint, wrote more files and could not save them; its
   * sandbox lease history crosses into another task, so every attempt refuses
   * the source as allocation_ownership_ambiguous (unverifiable). */
  async function unverifiableRetainedSource() {
    const f = await acceptedRemoteExport("retained");
    const [lease] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, f.lease.id));
    await saveRemoteWorkspace({ db, workspace: await workspace(f.workspaceId), runId: f.runId,
      lease: lease as EnvironmentLease, target: targets.get(f.lease.id)!, assertOwned: async () => {}, boundary: "checkpoint" });
    await db.update(executionWorkspaces).set({ providerRef: f.remote }).where(eq(executionWorkspaces.id, f.workspaceId));
    await writeFile(path.join(f.remote, "unverified.txt"), "unsaved work\n");
    const finished = (await run(f.runId)).finishedAt!;
    await db.update(issues).set({ blockedTransitionAt: new Date(finished.getTime() + 100) }).where(eq(issues.id, f.issueId));
    await db.update(issueRecoveryActions).set({ createdAt: finished }).where(eq(issueRecoveryActions.id, f.actionId));
    const [parent] = await db.insert(issues).values({ companyId: f.companyId, title: "Parent task" }).returning();
    await db.update(issues).set({ parentId: parent.id }).where(eq(issues.id, f.issueId));
    await db.insert(environmentLeases).values({ companyId: f.companyId, environmentId: lease.environmentId, issueId: parent.id,
      provider: "daytona", providerLeaseId: f.providerLeaseId, status: "expired", leasePolicy: "reuse_by_environment",
      cleanupStatus: "success", releasedAt: new Date(), metadata: { remoteCwd: path.dirname(f.remote) } });
    await db.update(nativeRunFinalizations).set({ failureCode: "native_workspace_sync_out_retry_exhausted" })
      .where(eq(nativeRunFinalizations.runId, f.runId));
    return f;
  }

  it.each([
    ["a recorded user cancellation", (finishedAt: Date) => ({ cancelledByActorType: "user", cancelledByUserId: "operator",
      cancellation: { source: "operator", expected: true, initiator: { type: "user", id: "operator" },
        reason: "Cancelled by a board operator", recordedAt: new Date(finishedAt.getTime() - 2_000).toISOString() } })],
    ["only the person's Stop press (the R0d record shape without a cancellation)", (finishedAt: Date) => ({
      personStop: { requestedAt: new Date(finishedAt.getTime() - 12_000).toISOString(), userId: "operator",
        interrupt: { state: "unconfirmed", fallback: "cancel_requested" } } })],
  ] as const)("settles the hold from the last save without re-running the stopped turn: %s", async (_label, stop) => {
    const f = await unverifiableRetainedSource();
    const source = await run(f.runId);
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled",
      resultJson: { ...source.resultJson, stopReason: "cancelled", ...stop(source.finishedAt!) } })
      .where(eq(heartbeatRuns.id, f.runId));

    await recoverRetainedWorkspace(f.input);

    const settled = await action(f.actionId);
    expect(settled).toMatchObject({ status: "resolved", resolutionNote: RETAINED_SOURCE_FALLBACK_OUTCOME });
    expect(settled.evidence.continuationDelivery).toBe("not_requested");
    const wake = vi.fn(async () => ({ id: randomUUID() }));
    await deliverReconciledExecutions(db, wake as never);
    expect(wake.mock.calls.filter(call => (call as unknown[])[0] === source.agentId)).toHaveLength(0);
    // The files are settled and nothing else holds the task: the next message runs.
    expect(await getExecutionBlocker(db, f.companyId, f.issueId)).toBeNull();
  }, 60_000);

  // The system writes startupCancellation too (a native startup timeout's cleanup,
  // budget enforcement): that alone is not a person's Stop.
  it("still continues a run whose only stop marker is a system startup cancellation", async () => {
    const f = await unverifiableRetainedSource();
    const source = await run(f.runId);
    await db.update(heartbeatRuns).set({ resultJson: { ...source.resultJson,
      startupCancellation: { requestedAt: new Date(source.finishedAt!.getTime() - 1_000).toISOString() } } })
      .where(eq(heartbeatRuns.id, f.runId));
    await recoverRetainedWorkspace(f.input);
    expect((await action(f.actionId)).evidence.continuationDelivery).toBe("pending");
  }, 60_000);

  // A company pause (by a person) stops runs through the control plane: a system cancellation, the pause's own record and the
  // startup fence run-control writes (no requestedBy; only a run's own Stop click carries a cancellation request). A pause is not a Stop:
  // after the unpause the preserved work continues.
  it("still continues a run a company pause cancelled (a pause is not a person's Stop)", async () => {
    const f = await unverifiableRetainedSource();
    const source = await run(f.runId);
    const at = new Date(source.finishedAt!.getTime() - 2_000).toISOString();
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "cancelled", resultJson: { ...source.resultJson, stopReason: "cancelled",
      cancellation: { source: "control_plane", expected: true, initiator: { type: "system" }, reason: "Cancelled due to agent lifecycle stop", recordedAt: at },
      pauseStop: { holds: ["company_paused"], companyPauseReason: null },
      startupCancellation: { requestedAt: at, errorCode: "cancelled", beforeNativeSelection: false } } }).where(eq(heartbeatRuns.id, f.runId));
    await recoverRetainedWorkspace(f.input);
    expect((await action(f.actionId)).evidence.continuationDelivery).toBe("pending");
  }, 60_000);

  it("still continues a run that no person stopped (the fallback's own purpose)", async () => {
    const f = await unverifiableRetainedSource();
    await recoverRetainedWorkspace(f.input);
    const settled = await action(f.actionId);
    expect(settled.evidence.continuationDelivery).toBe("pending");
    const wake = vi.fn(async () => ({ id: randomUUID() }));
    await deliverReconciledExecutions(db, wake as never);
    expect(wake.mock.calls.filter(call => (call as unknown[])[0] === settled.returnOwnerAgentId)).toHaveLength(1);
  }, 60_000);
});
