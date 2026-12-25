// Fork: a person writes on the task of a GitHub review that is running, and a newer version replaces that review. Nobody stopped the person's
// message: once the old review is proven stopped and its files are saved, the message starts by itself. A person's own Stop keeps it waiting. Real queue, PostgreSQL, executor,
// Runner, file save and hold; the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { eq, sql } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect, vi } from "vitest";
import { heartbeatRuns } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { joinSplitServers } from "../../__tests__/helpers/split-server.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { agentRoutes } from "../../routes/agents.js";

/** The save waits for the proof of the stop. A look that comes too early is repeated after 30 seconds, then after 60 more. */
const SAVED_MS = 180_000;

describeEmbeddedPostgres("a person's message on the task of a replaced review", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, leave: (() => Promise<void>) | undefined, frozen: number[] = [];
  afterEach(async () => {
    for (const pid of frozen.splice(0)) try { process.kill(pid, "SIGCONT"); } catch { /* gone */ }
    await leave?.(); leave = undefined; vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", ""); await t?.close();
  });

  /** A review that has written a file and is still in its turn. */
  async function review(shared: boolean) {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", shared ? "true" : "");
    t = await refusingSandboxTask(fixture);
    if (shared) leave = await joinSplitServers(t.db, fixture.current.temporary.connectionString);
    t.provider.reopenRecordedFolder = true;
    await t.writeMonthOnNextTurn();
    await t.holdNextTurn();
    void t.say("Review the change.").catch(() => undefined);
    void t.heartbeat.resumeQueuedRuns();
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    return (await t.runs())[0]!;
  }
  const replace = (runId: string) => t.heartbeat.cancelRun(runId, "A newer change replaced this review",
    { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true });
  /** Stop on the task's page. The model has not answered the turn yet, so the press is held for it, and the run goes on. */
  async function press(runId: string) {
    const page = express();
    page.use(express.json());
    page.use((req, _res, next) => {
      req.actor = { type: "board", source: "session", userId: t.owner, companyIds: [t.companyId], isInstanceAdmin: false } as never;
      next();
    });
    page.use("/api", agentRoutes(t.db));
    page.use(errorHandler);
    const answer = request(page).post(`/api/heartbeat-runs/${runId}/cancel`).send({}).then(response => response);
    await expect.poll(async () => (await t.runs())[0]!.resultJson, { timeout: 30_000, interval: 50 }).toMatchObject({ personStop: {}, personStopHeld: {} });
    return answer;
  }
  /** The box's Runner neither answers nor ends. */
  function freezeRunner() {
    const network = readlinkSync(`/proc/${[...t.boxes.values()].at(-1)!.pid}/ns/net`);
    frozen = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("paperclip-runnerd"); } catch { return false; }
    }).map(Number);
    expect(frozen).not.toEqual([]);
    for (const pid of frozen) process.kill(pid, "SIGSTOP");
  }
  /** What a server's own clock does, and nothing else. */
  async function passes() {
    await t.heartbeat.reapOrphanedRuns();
    await t.heartbeat.sweepPendingCleanupLeases();
    await t.heartbeat.resumeQueuedRuns();
  }
  const saved = async () => (await t.holds()).some(hold => (hold.evidence.systemRecovery as { state?: string } | undefined)?.state === "complete");

  boxIt.each([
    ["before the review is replaced", false], ["before the review is replaced", true], ["after the review is replaced", false], ["after the review is replaced", true],
  ])("starts by itself, once, on the saved files: written %s, shared work: %s", async (when, shared) => {
    const run = await review(shared);
    if (when.startsWith("before")) await t.say("Look at April too.");
    await replace(run.id);
    if (when.startsWith("after")) await t.say("Look at April too.");
    await expect.poll(async () => { await passes(); return [await saved(), await t.heard("Look at April too."), (await t.runs()).at(-1)!.status]; },
      { timeout: SAVED_MS, interval: 1_000 }).toEqual([true, 1, "succeeded"]);
    const [box] = t.boxes.values();
    expect(t.boxes.size).toBe(1);
    expect(readdirSync(box!.outside("/box"), { recursive: true }).filter(name => String(name).endsWith("/month.txt"))).toHaveLength(1);
    await passes();
    expect((await t.runs()).map(({ status }) => status)).toEqual(["cancelled", "succeeded"]);
  }, 300_000);

  /** The save is done, the pass that follows it has been here, and nothing has started. */
  async function expectWaits() {
    await expect.poll(async () => { await passes(); return saved(); }, { timeout: SAVED_MS, interval: 1_000 }).toBe(true);
    await t.heartbeat.resumeRemoteStopComments((await t.runs())[0] as never);
    await passes();
    expect((await t.runs()).map(({ status }) => status)).toEqual(["cancelled"]);
    expect(await t.heard("Look at April too.")).toBe(0);
  }

  boxIt.each([false, true])("control: waits when a person stopped the run after it was written, shared work: %s", async shared => {
    const run = await review(shared);
    await t.say("Look at April too.");
    await t.heartbeat.cancelRun(run.id, "Stopped", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    await expectWaits();
  }, 300_000);

  // The replacement ends the run, and its record names the system only. The person's press stands beside it.
  boxIt.each([["before the replacement", false], ["before the replacement", true], ["during the replacement", false], ["during the replacement", true]] as const)(
    "waits when a person pressed Stop on the page %s, shared work: %s", async (when, shared) => {
    const run = await review(shared);
    await t.say("Look at April too.");
    if (when === "before the replacement") {
      await press(run.id);
      await replace(run.id);
    } else {
      // The replacement's first write is in, and the press comes right behind it: both wait for the run's row, in this order.
      freezeRunner();
      const waiting = async () => Number((await t.db.execute(sql`select count(*) as n from pg_stat_activity where wait_event_type = 'Lock'`))[0]!.n);
      let replaced!: ReturnType<typeof replace>, pressed!: ReturnType<typeof press>;
      await t.db.transaction(async tx => {
        await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)).for("update");
        const others = await waiting();
        replaced = replace(run.id);
        await expect.poll(waiting, { timeout: 30_000, interval: 50 }).toBeGreaterThan(others);
        pressed = press(run.id);
        await expect.poll(waiting, { timeout: 30_000, interval: 50 }).toBeGreaterThan(others + 1);
      });
      await pressed;
      await replaced;
    }
    expect((await t.runs())[0]).toMatchObject({ errorCode: "github_review_superseded", resultJson: { personStop: {}, personStopHeld: {} } });
    await expectWaits();
  }, 300_000);

  boxIt.each([false, true])("starts by itself, once, when it was written after a person's Stop and before the replacement, shared work: %s", async shared => {
    const run = await review(shared);
    await press(run.id);
    await t.say("Look at April too.");
    await replace(run.id);
    await expect.poll(async () => { await passes(); return [await t.heard("Look at April too."), (await t.runs()).at(-1)!.status]; },
      { timeout: SAVED_MS, interval: 1_000 }).toEqual([1, "succeeded"]);
    expect((await t.runs()).map(({ status }) => status)).toEqual(["cancelled", "succeeded"]);
  }, 300_000);
});
