// Fork: a server starts anew and takes up the runs of the one before it, and its sandbox add-on has not come up. An ordinary
// start brings the add-on up first; a run that was taken up went on without it and fell. Real queue, worker, PostgreSQL, object
// store, executor, Runner and restart recovery; the other server is a process of its own. The add-on's loader, the sandbox
// provider and the model are stand-ins.
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { issueRecoveryActions, issues, plugins } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import type { PluginLoader } from "../plugin-loader.js";
import { startPluginWorkerSync } from "../plugin-worker-sync.js";
import { PluginWorkerUnavailableError } from "../plugin-worker-unavailable-error.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a run that is taken up while the server's sandbox add-on is down", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSync: undefined | (() => void);
  afterEach(async () => { stopSync?.(); stopSync = undefined; await t?.close(); });

  /** This server's add-on is down. Each start takes three seconds, longer than an ordinary start waits at a time; the first ones fail. */
  async function addOn(failingStarts: number, running: "down" | "an older version" = "down") {
    const manager = t.pluginWorkerManager as unknown as Record<string, unknown>;
    const { call, getWorker } = manager as { call: (...args: unknown[]) => Promise<unknown>; getWorker: () => unknown };
    let up = running !== "down", starts = 0;
    Object.assign(manager, { isRunning: () => up, getWorker: () => up ? getWorker() : null,
      call: (...args: unknown[]) => {
        if (up) return call(...args);
        return Promise.reject(new PluginWorkerUnavailableError({ pluginId: String(args[0]), workerStatus: null, message: "The add-on's worker is not running." }));
      } });
    const [plugin] = await t.db.select().from(plugins);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    stopSync = startPluginWorkerSync(t.db, t.pluginWorkerManager, { runtimePluginIds: () => [plugin!.id], isRuntimeCurrent: () => up && running === "down",
      reconcileRuntime: async () => {
        if (up && running === "down") return true;
        const start = ++starts;
        await new Promise(resolve => setTimeout(resolve, 3_000));
        up = start > failingStarts;
        return up;
      } } as unknown as PluginLoader);
    return { starts: () => starts, comeUp: () => { up = true; } };
  }

  /** Another server is killed while it starts the run for a person's message, or in its turn, which the sandbox then ends alone. */
  async function cutOff(where: "start" | "turn") {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "false");
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    t = await refusingSandboxTask(fixture);
    const other = await t.otherServer();
    let cut = false;
    if (where === "start") t.provider.refuse = ({ direction }) => { if (direction === "in" && !cut) { cut = true; other.child.kill("SIGKILL"); } return false; };
    void t.say(WORDS, {}, other.wakeup).catch(() => undefined);
    if (where === "turn") {
      await expect.poll(() => t.heard(WORDS), { timeout: 90_000, interval: 10 }).toBe(1);
      other.child.kill("SIGKILL");
    } else await expect.poll(() => cut, { timeout: 90_000 }).toBe(true);
    return (await t.runs()).at(-1)!;
  }
  /** What the server does at its start: it takes up what the one before it left. */
  const takeUp = (runId: string) => expect.poll(async () => (await t.heartbeat.recoverNativeRunsAfterRestart(new Date(), [runId])).claims.length,
    { timeout: 60_000, interval: 500 }).toBe(1);

  boxIt.each([["the first start is slow", 0], ["the first start fails", 1]] as const)("goes on once the add-on is up: %s", async (_, failing) => {
    const run = await cutOff("start");
    const { starts } = await addOn(failing);
    await takeUp(run.id);
    await t.heartbeat.drainActiveRunExecutions();
    const [after] = await t.runs();
    expect(after!.status, after!.error ?? "the run").toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    expect(await t.answerCount()).toBe(1);
    expect(starts()).toBe(failing + 1);
  }, 240_000);

  boxIt("says what it says today when the add-on doesn't come up", async () => {
    const run = await cutOff("start");
    const { starts } = await addOn(Infinity);
    await takeUp(run.id);
    await t.heartbeat.drainActiveRunExecutions();
    const [after] = await t.runs();
    expect(after).toMatchObject({ status: "failed", error: expect.stringContaining("but its worker is not running") });
    expect(await t.heard(WORDS)).toBe(0);
    expect(starts(), "it doesn't wait for ever").toBe(2);
  }, 240_000);

  // The server that let the run fall can do no more. The regular passes of a server whose add-on is up look after the files, and
  // the message goes to the next free server: here a third one, a process of its own.
  boxIt.each([
    ["while the server started it", "start", true], ["while the server started it, and its files can't be verified", "start", false],
    ["in its turn", "turn", true],
  ] as const)("a run that fell is continued by a third server with an add-on, without a person: cut off %s", async (_, where, filesFound) => {
    const run = await cutOff(where);
    t.provider.reopenRecordedFolder = filesFound;
    const third = await t.otherServer();
    const { comeUp } = await addOn(Infinity);
    await takeUp(run.id);
    await t.heartbeat.drainActiveRunExecutions();
    // A run whose turn went on in its sandbox is handed back three times at most, each time this server can't prepare it. Then it fails.
    for (let again = 0; again < 3 && (await t.runs())[0]!.status === "running"; again++) {
      await takeUp(run.id);
      await t.heartbeat.drainActiveRunExecutions();
    }
    expect((await t.runs()).map(row => row.status)).toEqual(["failed"]);
    const before = await t.heard(WORDS);
    comeUp();
    const runtime = environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager });
    for (let minutes = 0; (await t.runs()).at(-1)!.status !== "succeeded" && minutes <= 90; minutes += 10) {
      // The next look at the files goes by the real clock.
      for (const hold of await t.holds()) {
        const recovery = hold.evidence.systemRecovery as { nextAttemptAt?: number | null } | undefined;
        if (recovery?.nextAttemptAt) await t.db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence,
          systemRecovery: { ...recovery, nextAttemptAt: Date.now() - 1_000 } } }).where(eq(issueRecoveryActions.id, hold.id));
      }
      await t.heartbeat.sweepOrphanedActiveLeases({ backoffMs: 0, companyId: t.companyId });
      await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
      await Promise.all(await reconcileRetainedWorkspaces(t.db, runtime, t.heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
      // The case before left a run fallen on this database. Its task is not this one's, and it says the same words to the model.
      await deliverReconciledExecutions(t.db, (async (agentId: string, wake: never) => { if (agentId === t.agentId) await third.wakeup(agentId, wake); return null; }) as never);
    }
    const [fallen, next, ...more] = await t.runs();
    expect([fallen!.status, next?.status, more.length], next?.error ?? "the next run").toEqual(["failed", "succeeded", 0]);
    expect(await t.heard(WORDS)).toBe(before + 1);
    expect(await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId))).toEqual([{ status: "done" }]);
  }, 600_000);

  boxIt("leaves an add-on alone that is up in an older version: a turn may be at work through it", async () => {
    const run = await cutOff("start");
    const { starts } = await addOn(0, "an older version");
    await takeUp(run.id);
    await t.heartbeat.drainActiveRunExecutions();
    const [after] = await t.runs();
    expect(after!.status, after!.error ?? "the run").toBe("succeeded");
    expect(starts()).toBe(0);
  }, 240_000);

  boxIt("collects the answer of a turn that went on without a server", async () => {
    const run = await cutOff("turn");
    expect((await t.runs())[0]!.status, "the server was gone before the turn's end").toBe("running");
    const { starts } = await addOn(1);
    await takeUp(run.id);
    await t.heartbeat.drainActiveRunExecutions();
    const [after] = await t.runs();
    expect(after!.status, after!.error ?? "the run").toBe("succeeded");
    expect(await t.heard(WORDS), "asked once").toBe(1);
    expect(await t.answerCount()).toBe(1);
    expect(starts()).toBe(2);
  }, 240_000);
});
