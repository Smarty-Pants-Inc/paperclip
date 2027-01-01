import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { environmentLeases, heartbeatRuns } from "@paperclipai/db";
import { action, db, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";
import { classifyEnvironmentCapabilities, environmentRuntimeService } from "./environment-runtime.js";
import { prepareHistoricalSandboxStopVerification, settleStopOnlyCleanup } from "./sandbox-stop-and-retain.js";
import { updateSystemRecovery } from "./system-recovery.js";
import { readSystemRecovery, SYSTEM_RECOVERY_MAX_RETRIES } from "./system-recovery-state.js";
import { reconcileRetainedWorkspaces, recoverRetainedWorkspace, retainedWorkspaceCandidates } from "./workspace-recovery.js";

const targets = new Map<string, AdapterSandboxExecutionTarget>();
const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
const state = async (id: string) => readSystemRecovery((await action(id)).evidence)!;
const unfinished = async () => (await retainedWorkspaceCandidates(db, undefined, true)).map(row => row.action.id);

async function confirmStop(id: string) {
  const row = await lease(id);
  const pending = row.status === "pending_cleanup" ? row : await prepareHistoricalSandboxStopVerification(db, row);
  expect(pending).toBeTruthy();
  const released = await settleStopOnlyCleanup(db, pending!, { attemptId: String(pending!.metadata!.pendingCleanupAttemptId),
    receipt: { providerLeaseId: row.providerLeaseId, state: "stopped" } });
  expect(released?.status).toBe("released");
  return released!;
}

describe("a stop confirmed between attempts to save a failed run's files", () => {
  useWorkspaceRecoveryFixture(targets);
  afterEach(() => { vi.useRealTimers(); });

  it("finishes the save on the next pass after cleanup confirms its last stop", async () => {
    const f = await seed();
    const now = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now });
    // Run the file commands in the fixture's sandbox. Neither stop at the end of the copy gets confirmation.
    const runtime = environmentRuntimeService(db, { drivers: [{ driver: "sandbox", ...f.runtime,
      acquireRunLease: vi.fn(), releaseRunLease: vi.fn(),
      resolveCapabilities: async () => classifyEnvironmentCapabilities({ verifiedMethods: [], declared: null, narrowing: null }),
      execute: ({ command, args, cwd, env, stdin, timeoutMs }) => targets.get(f.lease.id)!.runner!.execute({ command, args, cwd, env, stdin, timeoutMs }),
    }] });
    f.runtime.retryPendingSandboxTeardown.mockResolvedValueOnce({ providerLeaseId: f.providerLeaseId, state: "unknown" })
      .mockRejectedValueOnce(new Error("stop not confirmed"));
    await recoverRetainedWorkspace({ ...f.input, environmentRuntime: runtime });
    const held = await state(f.actionId);
    expect(held).toMatchObject({ state: "awaiting_evidence", phase: "preserve_files", failure: { code: "agent_stop_unconfirmed" } });
    expect(held.nextAttemptAt).toBeGreaterThan(now + 1_000);
    expect(await unfinished()).not.toContain(f.actionId);
    vi.setSystemTime(now + 1_000);
    await confirmStop(f.lease.id);
    expect.soft(await unfinished()).toContain(f.actionId);
    const recovered = vi.fn(async () => {});
    await Promise.all(await reconcileRetainedWorkspaces(db, runtime, recovered, true) ?? []);
    expect(await state(f.actionId)).toMatchObject({ state: "complete", generationId: held.generationId,
      deadlineAt: held.deadlineAt, attempts: 2, retriesUsed: 1 });
    expect(recovered).toHaveBeenCalledTimes(1);
    expect(await readFile(join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
  }, 30_000);

  async function stillOwned() {
    const f = await seed();
    const now = Date.now();
    vi.useFakeTimers({ toFake: ["Date"], now });
    await db.update(heartbeatRuns).set({ controllerLeaseExpiresAt: new Date(now + 60_000) }).where(eq(heartbeatRuns.id, f.runId));
    await recoverRetainedWorkspace(f.input);
    expect(await state(f.actionId)).toMatchObject({ state: "awaiting_evidence", failure: { code: "agent_stop_unconfirmed" } });
    return f;
  }

  it("counts each fresh receipt once and never opens a live writer's sandbox or adds a retry", async () => {
    const f = await stillOwned(), held = await state(f.actionId);
    for (let retry = 1; retry <= SYSTEM_RECOVERY_MAX_RETRIES; retry++) {
      vi.setSystemTime(Date.now() + 1_000);
      expect(await unfinished()).not.toContain(f.actionId);
      await recoverRetainedWorkspace(f.input);
      expect((await state(f.actionId)).attempts).toBe(retry);
      await confirmStop(f.lease.id);
      expect(await unfinished()).toContain(f.actionId);
      await recoverRetainedWorkspace(f.input);
      expect(await state(f.actionId)).toMatchObject({ attempts: retry + 1, retriesUsed: retry, deadlineAt: held.deadlineAt,
        generationId: held.generationId, state: retry === SYSTEM_RECOVERY_MAX_RETRIES ? "exhausted" : "awaiting_evidence" });
    }
    vi.setSystemTime(Date.now() + 1_000);
    await confirmStop(f.lease.id);
    expect(await unfinished()).not.toContain(f.actionId);
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
  });

  it("ignores another allocation and destruction, and keeps the provider's wait", async () => {
    const f = await stillOwned(), held = await state(f.actionId);
    const cooldown = Date.now() + 10_000;
    expect(await updateSystemRecovery(db, f, held, { ...held, revision: held.revision + 1, providerCooldownAt: cooldown })).toBe(true);
    vi.setSystemTime(Date.now() + 1_000);
    const released = await confirmStop(f.lease.id);
    const receipt = released.metadata!.remoteExecutionTermination as Record<string, unknown>;
    for (const invalid of [{ ...receipt, providerLeaseId: "other" }, { ...receipt, state: "destroyed" }]) {
      await db.update(environmentLeases).set({ metadata: { ...released.metadata, remoteExecutionTermination: invalid } })
        .where(eq(environmentLeases.id, f.lease.id));
      expect(await unfinished()).not.toContain(f.actionId);
    }
    await db.update(environmentLeases).set({ metadata: released.metadata }).where(eq(environmentLeases.id, f.lease.id));
    await recoverRetainedWorkspace(f.input);
    expect(await state(f.actionId)).toMatchObject({ attempts: 1, nextAttemptAt: cooldown, deadlineAt: held.deadlineAt });
    expect(await unfinished()).not.toContain(f.actionId);
    vi.setSystemTime(cooldown);
    expect(await unfinished()).toContain(f.actionId);
  });
});
