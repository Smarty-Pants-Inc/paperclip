// Fork: a task's stopped sandbox can take minutes to wake. When another server sent the wake, the provider doesn't time out: it answers
// that the sandbox "is still provisioning at its start deadline". The start waits for it as long as after a time-out, and the task goes on
// in the same run, sandbox and conversation. Real queue, worker, PostgreSQL, object store, executor and Runner; only the provider and the
// model are stand-ins. The limits are the real ones: each answer of the provider moves the server's clock on by the time it took.
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, expect, vi } from "vitest";
import { environmentLeases, environments, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, nativeHarnessBackups } from "@paperclipai/db";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { onlyCopyWait } from "../reusable-sandbox-resume-replacement.js";
import { closeWarmNativeSessionsForEnvironment, warmRetirementSaveWait } from "./native-session-executor.js";

type Task = Awaited<ReturnType<typeof refusingSandboxTask>>;
const ANSWER_MS = 50_000, NEVER = Number.POSITIVE_INFINITY, WAKING = "Boat sandbox is still provisioning at its start deadline";

describeEmbeddedPostgres("a kept sandbox that another server is waking", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  const { delaysMs } = warmRetirementSaveWait, usual = { ...onlyCopyWait };
  // A session whose save is refused is closed after one repeat. The wait for an unsaved answer keeps its ten minutes and asks each second.
  warmRetirementSaveWait.delaysMs = [100];
  onlyCopyWait.everyMs = 1_000;
  afterAll(() => { warmRetirementSaveWait.delaysMs = delaysMs; Object.assign(onlyCopyWait, usual); });

  let t: Task, clock: { mockRestore(): void } | undefined;
  const realTime = () => { clock?.mockRestore(); clock = undefined; };
  afterEach(async () => {
    realTime();
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "s3");
    await t?.close();
  }, 120_000);

  const saves = async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)))
    .filter(row => row.status === "current").map(row => row.runId);

  /** Two answered turns. Then nobody writes for a while, and the box is stopped. */
  async function asleep(newestAnswer: "saved" | "only in the box" | "on the server's disk") {
    t = await refusingSandboxTask(fixture);
    // The provider may take five minutes for a start, as Boat may.
    await t.db.update(environments).set({ config: sql`${environments.config} || '{"timeoutMs":300000}'::jsonb` }).where(eq(environments.id, t.environmentId));
    await t.say("Check March.");
    const first = (await t.drain())[0]!;
    expect(first.status, first.error ?? "first turn").toBe("succeeded");
    const [box] = [...t.boxes.keys()];
    if (newestAnswer === "only in the box") {
      await expect.poll(saves, { timeout: 15_000 }).toEqual([first.id]);
      t.provider.refuse = ({ providerLeaseId, direction, to }) => providerLeaseId === box && direction === "out" && to.includes("/failover-backups/");
    }
    await t.say("Check April too.");
    const second = (await t.drain())[1]!;
    expect(second.status, second.error ?? "second turn").toBe("succeeded");
    if (newestAnswer === "saved") await expect.poll(saves, { timeout: 15_000 }).toEqual([second.id]);
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box!));
    await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(box!); }, { timeout: 60_000, interval: 1_000 }).toBe(false);
    await expect.poll(async () => {
      const { closed, busy, failed } = await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      return closed + busy + failed;
    }, { timeout: 60_000, interval: 1_000 }).toBe(0);
    return box!;
  }

  /** The next message meets a box that needs so long to wake. */
  async function write(wakesAfterMs: number, { context = {}, says = WAKING }: { context?: Record<string, unknown>; says?: string } = {}) {
    const now = Date.now.bind(Date);
    let waited = 0;
    clock = vi.spyOn(Date, "now").mockImplementation(() => now() + waited);
    t.provider.before = async method => {
      if (method !== "environmentResumeLease") return;
      if (waited >= wakesAfterMs) return realTime();
      waited += ANSWER_MS;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: says });
    };
    await t.say("Please go on.", context);
    const runs = await t.drain();
    const notices = (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runs[2]!.id),
      eq(heartbeatRunEvents.eventType, "native.runner_connection"))).orderBy(asc(heartbeatRunEvents.id))).map(event => event.payload?.state);
    return { waited, notices, runs: runs.slice(2).map(run => `${run.status} ${run.errorCode ?? ""}`.trim()), boxes: [...t.boxes.keys()],
      conversations: new Set((await t.turns()).map(turn => turn.thread)).size, knows: (await t.turns()).at(-1)!.before };
  }

  boxIt("goes on in the same box after 200 seconds when the newest answer is saved", async () => {
    const box = await asleep("saved");
    expect(await write(200_000)).toEqual({ waited: 200_000, notices: [], runs: ["succeeded"], boxes: [box], conversations: 1, knows: 2 });
  }, 240_000);

  boxIt("goes on in the same box after 200 seconds when no version of its files is saved", async () => {
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    const box = await asleep("on the server's disk");
    expect(await t.db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots)
      .innerJoin(executionWorkspaces, eq(executionWorkspaces.id, executionWorkspaceSnapshots.executionWorkspaceId))
      .where(eq(executionWorkspaces.sourceIssueId, t.issueId))).toEqual([]);
    expect(await write(200_000)).toEqual({ waited: 200_000, notices: [], runs: ["succeeded"], boxes: [box], conversations: 1, knows: 2 });
  }, 240_000);

  boxIt("still tells the person that it waits when only the box has the newest answer", async () => {
    const box = await asleep("only in the box");
    expect(await write(200_000)).toEqual({ waited: 200_000, notices: ["not_responding", "back"], runs: ["succeeded"], boxes: [box], conversations: 1, knows: 2 });
  }, 240_000);

  boxIt("goes on in a new box after five and a half minutes when the old one never wakes", async () => {
    const box = await asleep("saved");
    const { waited, boxes, ...rest } = await write(NEVER);
    expect(rest).toEqual({ notices: [], runs: ["succeeded"], conversations: 1, knows: 2 });
    expect(boxes.filter(id => id !== box)).toHaveLength(1);
    expect(waited).toBeGreaterThanOrEqual(330_000);
    expect(waited).toBeLessThan(330_000 + ANSWER_MS);
  }, 240_000);

  boxIt("doesn't wait longer than before when the person begins a new conversation", async () => {
    const box = await asleep("saved");
    const { waited, boxes, runs } = await write(NEVER, { context: { forceFreshSession: true } });
    expect(runs).toEqual(["succeeded"]);
    expect(boxes.filter(id => id !== box)).toHaveLength(1);
    expect(waited).toBeLessThanOrEqual(100_000);
    expect((await t.turns()).at(-1)!.before).toBe(0);
  }, 240_000);

  boxIt("doesn't wait longer than before for a new conversation when no version of its files is saved", async () => {
    vi.stubEnv("PAPERCLIP_STORAGE_PROVIDER", "local_disk");
    const box = await asleep("on the server's disk");
    const { waited, boxes } = await write(NEVER, { context: { forceFreshSession: true } });
    expect(boxes, "nothing replaces a box with unsaved files").toEqual([box]);
    expect(waited).toBeLessThanOrEqual(100_000);
  }, 240_000);

  // Waiting longer helps only a box that is on its way up.
  boxIt.each(["The stopped Daytona sandbox is still settling cancelled work. Retry shortly.", "Sandbox state change in progress",
    "Daytona sandbox is still stopping at its start deadline", "Boat sandbox is still error at its start deadline"])("doesn't wait longer than before when the provider says: %s", async says => {
    const box = await asleep("saved");
    const { waited, boxes, runs } = await write(NEVER, { says });
    expect(runs).toEqual(["succeeded"]);
    expect(boxes.filter(id => id !== box)).toHaveLength(1);
    expect(waited).toBeLessThanOrEqual(100_000);
  }, 240_000);

  boxIt("ends the long wait when the person stops it, and the next message goes on in the same box", async () => {
    const box = await asleep("saved"), now = Date.now.bind(Date);
    let asked = 0;
    clock = vi.spyOn(Date, "now").mockImplementation(() => now() + Math.min(asked, 2) * ANSWER_MS);
    t.provider.before = async method => {
      if (method !== "environmentResumeLease") return;
      asked++;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: WAKING });
    };
    await t.say("Please go on.");
    let over = false;
    const start = t.drain().finally(() => { over = true; });
    await expect.poll(() => asked, { timeout: 30_000, interval: 50 }).toBeGreaterThanOrEqual(4);
    await t.heartbeat.cancelRun((await t.runs())[2]!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    await expect.poll(() => over, { timeout: 20_000, interval: 100 }).toBe(true);
    await start;
    realTime();
    expect([...t.boxes.keys()], "no new box for a stopped run").toEqual([box]);
    // The other server's wake has started the box. Nobody writes, so it is stopped again.
    t.provider.before = undefined;
    t.running.add(box);
    await t.db.update(environmentLeases).set({ lastUsedAt: new Date(Date.now() - 60 * 60_000) }).where(eq(environmentLeases.providerLeaseId, box));
    await expect.poll(async () => { await t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 }); return t.running.has(box); }, { timeout: 30_000, interval: 1_000 }).toBe(false);
    await t.say("And May?");
    expect((await t.drain()).slice(2).map(run => run.status)).toEqual(["cancelled", "succeeded"]);
    expect([...t.boxes.keys()]).toEqual([box]);
    expect((await t.turns()).at(-1)!.before).toBe(2);
  }, 240_000);
});
