// The sandbox of a warm conversation stopped by itself and runs again, without its Runner. The server lets that session go without the
// close that collects what the agent changed in its own files. Whoever wants to delete the sandbox afterwards stops and keeps it instead.
// Real queue, worker, PostgreSQL, routes, executor and Runner. The sandbox provider and the model are stand-ins; this provider deletes.
import { appendFile, readdir, readFile } from "node:fs/promises";
import { join } from "node:path";
import { desc, eq, sql } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { environmentLeases, environments, nativeHarnessBackups } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { sandboxBoard } from "../../__tests__/helpers/sandbox-board.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { settleRetainedOrphanSandbox } from "../environment-retained-orphan-settlement.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { cleanUpReplacedSandboxes } from "../replaced-sandbox-cleanup.js";
import { stopWarmSandboxesPastWindow } from "../warm-sandbox-expiry.js";
import { idleWarmNativeSessionOwners } from "./native-session-executor.js";

const LATER = "Check each invoice twice.\n", LEFT = "They are still in the sandbox.";

describeEmbeddedPostgres("a sandbox whose warm session was only let go", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, end: (() => Promise<void>) | undefined;
  afterEach(async () => { await end?.(); end = undefined; await t?.close(); });

  const change = (values: Record<string, unknown>) => t.db.update(environments).set({
    config: sql`${environments.config} || ${JSON.stringify(values)}::jsonb`, updatedAt: new Date() }).where(eq(environments.id, t.environmentId));
  const lease = async (box: string) => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.providerLeaseId, box))
    .orderBy(desc(environmentLeases.acquiredAt)))[0]!;
  const held = (box: string) => idleWarmNativeSessionOwners().some(owner => owner.providerLeaseId === box);

  /** A finished and saved turn, a later change of the agent's own file, and a sandbox that stopped by itself and runs again. */
  async function restartedByItself(idleTimeoutMs?: number) {
    t = await refusingSandboxTask(fixture, { ownProcesses: true, agentFiles: true, awaitReview: true, idleTimeoutMs });
    const work = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, work, { directDatabaseUrl: fixture.current.temporary.connectionString });
    end = async () => { await signals.stop(); await work.stop(); };
    Object.assign(t.provider, { reopenRecordedFolder: true, uploadsReplaceReadOnly: true, bootsAnew: true });
    await change({ type: "small" });
    await signals.ready();
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    const [box, { outside }] = [...t.boxes][0]!, disk = outside("/box");
    const entry = (await readdir(disk, { recursive: true })).find(path => path.includes(`/agent-files/${t.agentId}/`) && path.endsWith("/AGENTS.md"))!;
    await appendFile(join(disk, entry), LATER);
    const messages = async () => (await t.heartbeat.listEvents(first!.id, 0, 1000)).map(event => event.message ?? "");
    const sandbox = { driverKey: "boat", companyId: t.companyId, environmentId: t.environmentId, config: {}, providerLeaseId: box };
    t.provider.inspect = () => t.running.has(box) ? "active" : "stopped";
    await t.pluginWorkerManager.call("", "environmentStopLease", sandbox);
    await expect.poll(async () => (await messages()).some(message => message.includes("state=closed")), { timeout: 120_000 }).toBe(true);
    await t.pluginWorkerManager.call("", "environmentResumeLease", sandbox);
    t.provider.inspect = undefined;
    t.cleanup.length = 0;
    return { box, messages, said: async () => (await messages()).some(message => message.includes(LEFT)),
      late: async () => t.boxes.has(box) && (await readFile(join(disk, entry), "utf8")).includes(LATER) };
  }
  /** The server's own passes over what is to be stopped or deleted. */
  const sweep = async () => { for (let pass = 0; pass < 3; pass++) await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); };
  const close = () => sandboxBoard(t.db, t.pluginWorkerManager, t).close("done");
  async function stoppedAndKept({ box, late }: Awaited<ReturnType<typeof restartedByItself>>) {
    await expect.poll(async () => { await sweep(); return [t.boxes.has(box), t.running.has(box)]; }, { timeout: 60_000, interval: 500 }).toEqual([true, false]);
    expect(t.cleanup.filter(call => call.providerLeaseId === box).map(call => call.method)).not.toContain("environmentDestroyLease");
    expect(await late(), "the late change is in the sandbox").toBe(true);
    expect(await lease(box)).toMatchObject(t.provider.cannotStop ? { status: "retained", cleanupStatus: "success", metadata: { sandboxPutAway: { until: expect.any(String) } } }
      : { status: "released", cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
  }
  async function settleOrphans() {
    for (const row of await t.db.select().from(environmentLeases)) await settleRetainedOrphanSandbox(t.db,
      { recordId: row.id, runId: row.heartbeatRunId } as Parameters<typeof settleRetainedOrphanSandbox>[1], { now: new Date(), proof: { reason: "test" } as never });
    await stopWarmSandboxesPastWindow(t.db, new Date(Date.now() + 24 * 60 * 60_000));
    await cleanUpReplacedSandboxes(t.db);
    await sweep();
  }

  // A provider without a stop can only put it away for its next use, or delete it.
  boxIt.each([["stops it", false], ["has no stop", true]] as const)("is stopped and kept when a person closes the task, and goes when its time is over: its provider %s", async (_how, cannotStop) => {
    const task = await restartedByItself();
    t.provider.cannotStop = cannotStop;
    expect(held(task.box), "the closing of the task lets it go").toBe(true);
    await close();
    await expect.poll(() => held(task.box), { timeout: 60_000 }).toBe(false);
    await stoppedAndKept(task);
    expect(await task.said()).toBe(true);
    // Neither another close of the task nor the clean-up of sandboxes that nobody needs takes it before.
    await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
    await settleOrphans();
    await stoppedAndKept(task);
    for (const mark of ["warmSessionLetGo", "sandboxPutAway"]) await t.db.update(environmentLeases)
      .set({ metadata: sql`jsonb_set(${environmentLeases.metadata}, ${`{${mark},until}`}::text[], '"2026-01-01T00:00:00.000Z"')` }).where(sql`${environmentLeases.metadata} ? ${mark}`);
    await settleOrphans();
    expect(t.boxes.has(task.box)).toBe(false);
  }, 300_000);

  // Nothing in this server's memory knows of the session any more, as on another server or after a restart.
  boxIt("is stopped and kept when the server had let it go before the task was closed", async () => {
    const task = await restartedByItself(45_000);
    await expect.poll(() => held(task.box), { timeout: 150_000 }).toBe(false);
    await expect.poll(task.said, { timeout: 30_000 }).toBe(true);
    await close();
    await stoppedAndKept(task);
  }, 400_000);

  // A stop of the sandbox can be on record from before it started again by itself.
  boxIt.each(["", " and a stop of this one is on record"])("is stopped and kept when the environment's settings have changed, the next message takes another one%s", async recorded => {
    const task = await restartedByItself();
    if (recorded) {
      const { id, companyId, heartbeatRunId, provider } = await lease(task.box);
      await t.db.update(environmentLeases).set({ status: "released", cleanupStatus: "success", releasedAt: new Date(), metadata: sql`${environmentLeases.metadata} || ${JSON.stringify({
        remoteExecutionTermination: { schema: "paperclip.remote-termination.v1", companyId, runId: heartbeatRunId, leaseId: id, provider,
          providerLeaseId: task.box, state: "stopped", confirmedAt: new Date().toISOString() } })}::jsonb` }).where(eq(environmentLeases.id, id));
    }
    await change({ type: "large" });
    await t.say("Please check April too.");
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? "second turn").toBe("succeeded");
    expect((await lease(task.box)).heartbeatRunId).not.toBe(last.id);
    await stoppedAndKept(task);
  }, 300_000);

  boxIt("stays held when that can't be written down, and is stopped and kept later", async () => {
    const task = await restartedByItself();
    await t.db.execute(sql.raw("create function refuse_let_go() returns trigger as $$ begin raise exception 'refused by the test'; end $$ language plpgsql"));
    await t.db.execute(sql.raw(`create trigger refuse_let_go before update on environment_leases for each row
      when (new.metadata ? 'warmSessionLetGo' and not old.metadata ? 'warmSessionLetGo') execute function refuse_let_go()`));
    try {
      await close();
      await expect.poll(async () => (await task.messages()).some(message => message.includes("The warm session's close failed")), { timeout: 60_000 }).toBe(true);
      await sweep();
      expect([t.boxes.has(task.box), held(task.box), await task.said()]).toEqual([true, true, false]);
    } finally { await t.db.execute(sql.raw("drop trigger refuse_let_go on environment_leases; drop function refuse_let_go()")); }
    await expect.poll(async () => {
      await environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }).destroyReusableSandboxLeases({ companyId: t.companyId, issueId: t.issueId });
      return held(task.box);
    }, { timeout: 60_000, interval: 1_000 }).toBe(false);
    await stoppedAndKept(task);
    expect(await task.said()).toBe(true);
  }, 300_000);
});
