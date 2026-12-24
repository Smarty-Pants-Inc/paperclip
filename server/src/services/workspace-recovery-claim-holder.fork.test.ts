// Fork: the saving of a stopped run's files holds a claim on its sandbox for fifteen minutes. The claim names the server that holds it,
// so that the next server goes on at once when that one has ended in the middle.
import { spawn } from "node:child_process";
import { readFile } from "node:fs/promises";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { environmentLeases, issueRecoveryActions } from "@paperclipai/db";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { currentControllerProcessStamp } from "./controller-process-identity.js";
import { recheckSettlingKinds } from "./recovery/ownership-invariant-report.js";
import { readSystemRecovery } from "./system-recovery-state.js";
import { recoverRetainedWorkspace } from "./workspace-recovery.js";
import { action, db, seed, useWorkspaceRecoveryFixture } from "./__tests__/workspace-recovery-fixture.js";

const targets = vi.hoisted(() => new Map<string, AdapterSandboxExecutionTarget>());
vi.mock("./environment-execution-target.js", async (importOriginal) => {
  const actual = await importOriginal<typeof import("./environment-execution-target.js")>();
  return { ...actual, resolveEnvironmentExecutionTarget: async (input: Parameters<typeof actual.resolveEnvironmentExecutionTarget>[0]) =>
    (input.leaseId ? targets.get(input.leaseId) : undefined) ?? actual.resolveEnvironmentExecutionTarget(input) };
});

async function endedPid(): Promise<number> {
  const child = spawn(process.execPath, ["-e", "setInterval(() => {}, 1000)"], { stdio: "ignore" }), pid = child.pid!;
  await new Promise<void>(resolve => { child.once("exit", () => resolve()); child.kill("SIGKILL"); });
  return pid;
}

describe("the claim of a file save on its sandbox (fork)", () => {
  useWorkspaceRecoveryFixture(targets);
  const lease = async (id: string) => (await db.select().from(environmentLeases).where(eq(environmentLeases.id, id)))[0]!;
  type Moment = "stops the sandbox" | "reads the files";

  /** A run that ended without a stop receipt, so its save first stops the sandbox and then opens it again to read the files. */
  async function owed(moment: Moment, then: () => void = () => undefined) {
    const f = await seed();
    await db.update(environmentLeases).set({ status: "active", releasedAt: null, cleanupStatus: null,
      metadata: sql`${environmentLeases.metadata} - 'remoteExecutionTermination' - 'sandboxStopAndRetainReceipt' - 'sandboxStopAndRetain'` }).where(eq(environmentLeases.id, f.lease.id));
    const held: Awaited<ReturnType<typeof lease>>[] = [], step = moment === "stops the sandbox" ? f.runtime.retryPendingSandboxTeardown : f.runtime.resumeRunLease;
    const does = step.getMockImplementation() as unknown as (input: never) => Promise<never>;
    step.mockImplementationOnce((async (input: never) => { held.push(await lease(f.lease.id)); then(); return does(input); }) as never);
    return { ...f, held, state: async () => readSystemRecovery((await action(f.actionId)).evidence) };
  }

  it.each<Moment>(["stops the sandbox", "reads the files"])("names this server while it %s, and nobody once the files are saved", async moment => {
    const f = await owed(moment);
    await recoverRetainedWorkspace(f.input);
    expect(f.held).toHaveLength(1);
    expect(f.held[0]!.metadata).toMatchObject({ pendingCleanupInFlight: true,
      pendingCleanupController: { bootId: currentControllerProcessStamp().bootId, pid: process.pid, attemptId: f.held[0]!.metadata!.pendingCleanupAttemptId } });
    expect((await f.state())?.state).toBe("complete");
    expect((await lease(f.lease.id)).metadata).not.toHaveProperty("pendingCleanupController");
  });

  /** The holder ends in the middle: what it had written is all there is. */
  async function leftBehind(moment: Moment) {
    const f = await owed(moment, () => { throw new Error("the server ended"); });
    const before = (await action(f.actionId)).evidence;
    await recoverRetainedWorkspace(f.input);
    expect(f.held).toHaveLength(1);
    const { id, ...row } = f.held[0]!;
    await db.update(issueRecoveryActions).set({ evidence: before }).where(eq(issueRecoveryActions.id, f.actionId));
    return { ...f, row, put: (metadata: Record<string, unknown> | null) => db.update(environmentLeases).set({ ...row, metadata }).where(eq(environmentLeases.id, id)) };
  }

  it.each<Moment>(["stops the sandbox", "reads the files"])("the server ends while it %s: the next one saves the files at once", async moment => {
    const f = await leftBehind(moment), holder = f.row.metadata!.pendingCleanupController as Record<string, unknown> | undefined;
    await f.put({ ...f.row.metadata, ...(holder ? { pendingCleanupController: { ...holder, bootId: "the-server-before", pid: await endedPid(), processStartedAt: null } } : {}) });
    expect(Number((await lease(f.lease.id)).metadata!.pendingCleanupLeaseExpiresAtMs)).toBeGreaterThan(Date.now() + 10 * 60_000);
    await recheckSettlingKinds(db);
    await recoverRetainedWorkspace(f.input);
    expect(await f.state()).toMatchObject({ state: "complete" });
    expect(await readFile(path.join(f.host, "saved.txt"), "utf8")).toBe("finished work\n");
  });

  it("the holder still works: its claim stands, and nobody touches the sandbox", async () => {
    const f = await leftBehind("reads the files");
    await f.put(f.row.metadata);
    f.runtime.retryPendingSandboxTeardown.mockClear();
    f.runtime.resumeRunLease.mockClear();
    await recheckSettlingKinds(db);
    await recoverRetainedWorkspace(f.input);
    expect(await f.state()).toMatchObject({ state: "awaiting_evidence", failure: { code: "agent_stop_unconfirmed" } });
    expect(f.runtime.retryPendingSandboxTeardown).not.toHaveBeenCalled();
    expect(f.runtime.resumeRunLease).not.toHaveBeenCalled();
  });
});
