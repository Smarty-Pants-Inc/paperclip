// Fork: a server that is drained starts nothing, but the turns it already has end there. One such turn was over, and the first save of its
// files failed. The drained server's passes rested, every other server saw that its owner lives, and nobody ever tried the save again.
// Real queue, workers, PostgreSQL, executor and Runner. The provider is a stand-in at its plug-in's RPC edge; it refuses the first save.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { controllerInstances, nativeRunFinalizations, workspaceOperations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { startTaskDrain, stopTaskDrain } from "../task-admission.js";

describeEmbeddedPostgres("a finished turn whose first save failed on a drained server", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopPasses = async () => {};
  beforeEach(() => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); });
  afterEach(async () => {
    stopTaskDrain();
    await stopPasses();
    await t?.close();
  });

  const state = async (runId: string) => {
    const [row] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const saves = await t.db.select({ status: workspaceOperations.status }).from(workspaceOperations)
      .where(and(eq(workspaceOperations.heartbeatRunId, runId), eq(workspaceOperations.phase, "workspace_finalize")));
    return { run: (await t.runs()).find(run => run.id === runId)!.status, phase: row!.phase, nextAttemptAt: row!.nextAttemptAt, tries: saves.length };
  };
  /** The turn ends on this drained server, and the provider refuses the first save of its files. */
  async function unsavedTurn() {
    t = await refusingSandboxTask(fixture, { ownCompany: true });
    let refused = 0;
    t.provider.refuse = async ({ direction, from }) => {
      if (direction !== "out" || !from.endsWith("/workspace.pcws") || !(await t.turns()).length) return false;
      startTaskDrain();
      return ++refused > 0;
    };
    const [run] = await t.wake();
    t.provider.refuse = () => false;
    expect(refused, JSON.stringify(t.transfers)).toBeGreaterThan(0);
    expect(await state(run!.id)).toMatchObject({ run: "running", phase: "retryable_failure", nextAttemptAt: expect.any(Date) });
    return run!.id;
  }
  /** The two passes that finish such a turn, as index.ts registers them. */
  async function startPasses() {
    const errors: unknown[] = [], work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => errors.push(error) });
    const passes = [t.heartbeat.registerNativeWorkspaceFinalizationWork(work, () => true), t.heartbeat.registerNativeResultCommitWork(work, () => true)];
    stopPasses = async () => { stopPasses = async () => {}; await work.stop(); };
    await Promise.all(passes.map(pass => pass.ready));
  }
  const ends = (runId: string) => expect.poll(async () => (await state(runId)).run, { timeout: 90_000, interval: 500 }).toBe("succeeded");

  boxIt("is saved again and ends there, while the server stays drained", async () => {
    const runId = await unsavedTurn(), { tries } = await state(runId);
    await startPasses();
    await ends(runId);
    expect(await state(runId)).toMatchObject({ phase: "committed", tries: tries + 1 });
  }, 240_000);

  boxIt("stays with the others when it is another server's, also when that one has gone", async () => {
    const runId = await unsavedTurn(), other = randomUUID();
    await t.db.insert(controllerInstances).values({ bootId: other, processSpace: "another server", pid: 1, leaseExpiresAt: new Date(), stoppedAt: new Date() });
    const owner = (bootId: string) => t.db.update(nativeRunFinalizations).set({ controllerBootId: bootId, nextAttemptAt: new Date() })
      .where(eq(nativeRunFinalizations.runId, runId));
    await owner(other);
    const before = await state(runId);
    await startPasses();
    await new Promise(resolve => setTimeout(resolve, 5_000));
    expect(await state(runId)).toEqual(before);
    // The same row under this server's own name is due at once.
    await stopPasses();
    await owner(String(currentControllerBootId()));
    await startPasses();
    await ends(runId);
  }, 240_000);
});
