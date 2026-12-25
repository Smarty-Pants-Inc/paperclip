// Fork: a run is stopped on one server while another one has it. The first one also stops the sandbox, and does not wait for the run's own
// server: that one can go on for minutes with a Runner whose connection the stop has cut. Whatever it still asks the sandbox wakes it and
// undoes the stop, and the task's next run waits. Two server processes that share the work, real queue, PostgreSQL, executor, Runner and
// bridge; the sandbox provider and the model are stand-ins. An order is seen in the box itself, whichever server sent it.
import { subscribe, unsubscribe } from "node:diagnostics_channel";
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import type { ChildProcess } from "node:child_process";
import { eq } from "drizzle-orm";
import { afterEach, expect, vi } from "vitest";
import { environmentLeases } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";

/** A provider's stop takes its time; the run's monitor asks each second. */
const STOP_MS = 4_000;

describeEmbeddedPostgres("the sandbox of a run that another server stops", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  /** What the servers sent into a box, what the provider's stops came to, and when a next run opened a box again. */
  const orders: { at: number; what: string }[] = [], opened: number[] = [];
  let stops: { from: number; undoneBy: string[] }[] = [];
  const onCommand = (message: unknown) => {
    const { process: child } = message as { process: ChildProcess };
    process.nextTick(() => {
      if (child.spawnfile === "nsenter") orders.push({ at: Date.now(), what: child.spawnargs.join(" ").replace(/^.*? -- /, "").replace(/\s+/g, " ").slice(-120) });
    });
  };
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, frozen: number[] = [];
  afterEach(async () => {
    for (const pid of frozen.splice(0)) try { process.kill(pid, "SIGCONT"); } catch { /* gone */ }
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "");
    await t?.close();
    unsubscribe("child_process", onCommand);
  });

  /** The box's Runner neither answers nor ends. */
  function freezeRunner() {
    const network = readlinkSync(`/proc/${[...t.boxes.values()].at(-1)!.pid}/ns/net`);
    frozen = readdirSync("/proc").filter(id => /^\d+$/.test(id)).filter(id => {
      try { return readlinkSync(`/proc/${id}/ns/net`) === network && readFileSync(`/proc/${id}/cmdline`, "utf8").includes("paperclip-runnerd"); } catch { return false; }
    }).map(Number);
    expect(frozen).not.toEqual([]);
    for (const pid of frozen) process.kill(pid, "SIGSTOP");
  }
  /** As the provider does: a stop cuts the box's connections and takes its time. An order to the box meanwhile wakes it, and all in it lives on. */
  function providerStops(begun: () => void) {
    let stopping = false;
    // A stop that an earlier case left behind counts there, not here.
    const own: typeof stops = stops = [];
    t.provider.answers = () => !stopping;
    t.provider.resume = () => void opened.push(Date.now()) as never;
    for (const box of t.boxes.values()) {
      const halt = box.halt;
      box.halt = (async () => {
        const from = Date.now(), before = orders.length;
        stopping = true;
        box.cut();
        begun();
        try {
          while (Date.now() - from < STOP_MS && orders.length === before) await new Promise(resolve => setTimeout(resolve, 20));
        } finally { stopping = false; }
        const undoneBy = orders.slice(before).map(order => order.what);
        own.push({ from, undoneBy });
        if (undoneBy.length) throw new Error("Boat stop failed: superseded by a start");
        halt();
      }) as never;
    }
  }

  const superseded = { errorCode: "github_review_superseded", expectedStatus: "running", suppressImmediateRecovery: true } as const;
  boxIt.each([
    ["a person's Stop, the Runner answers", {}], ["a person's Stop, the Runner is silent", { runner: "silent" }],
    ["a person's Stop, an order is under way", { runner: "asked" }], ["a person's Stop on the run's own server, the Runner is silent", { runner: "silent", own: true }],
    ["a newer review, the Runner answers", { review: true }], ["a newer review, the Runner is silent", { review: true, runner: "silent" }],
    ["a newer review, the run's server dies", { review: true, runner: "orphan" }], ["a newer review, the Runner is starting", { review: true, runner: "starting" }],
  ] as [string, { review?: boolean; runner?: "silent" | "asked" | "orphan" | "starting"; own?: boolean }][])("the stop is not undone, and the next run starts: %s", async (_case, { review, runner, own }) => {
    orders.length = opened.length = 0;
    subscribe("child_process", onCommand);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    t = await refusingSandboxTask(fixture);
    // As the provider does: a warm session keeps the target of its first run, and files that a stop left behind are saved from the folder
    // the box was opened with.
    t.provider.reopenRecordedFolder = true;
    // The task's own helper has made this process one of the servers already.
    const owner = own ? undefined : await t.otherServer();
    if (!review) {
      await t.say("Check February.", {}, owner?.wakeup);
      await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 60_000 }).toBe("succeeded");
      await t.writeMonthOnNextTurn();
    }
    const talks = (await t.turns()).length;
    if (runner !== "starting") await t.holdNextTurn();
    void t.say("Check March.", {}, owner?.wakeup).catch(() => undefined);
    if (runner === "starting") await expect.poll(() => [...t.boxes.values()].at(-1)?.runners() ?? 0, { timeout: 60_000, interval: 10 }).toBe(1);
    else await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(talks + 1);
    const { id } = (await t.runs()).at(-1)!, box = [...t.boxes.values()].at(-1)!;
    if (runner === "silent") freezeRunner();
    let arrive!: () => void, sent = false;
    const arrived = new Promise<void>(resolve => { arrive = resolve; });
    if (runner === "asked") {
      // The Runner loses its connection for a moment. The server asks after it, and that order reaches the box when the stop has begun.
      t.provider.beforeOrder = async ({ args }) => { if (!sent && args?.includes("paperclip-runner-monitor")) { sent = true; await arrived; } };
      box.cut();
      await expect.poll(() => sent, { timeout: 30_000 }).toBe(true);
    }
    providerStops(() => arrive());

    const from = Date.now();
    await t.heartbeat.cancelRun(id, "Stopped here", review ? superseded : {});
    if (runner === "orphan") owner!.child.kill("SIGKILL");
    // An ordinary message stands for the newer review's request too. One from before the replacement has a rule of its own.
    await t.say("Check April.");
    // What a server's own clock does, and nothing else.
    await expect.poll(async () => {
      await t.heartbeat.reapOrphanedRuns();
      await t.heartbeat.sweepPendingCleanupLeases();
      await t.heartbeat.resumeQueuedRuns();
      return (await t.turns()).filter(turn => turn.text!.includes("Check April.")).length;
      // Files that are to be saved wait for the proof of the stop. A look that comes too early is repeated after 30 seconds, then after 60 more.
    }, { timeout: 180_000, interval: 1_000 }).toBe(1).catch(async (error: unknown) => {
      process.stdout.write(`OBS-H turns ${JSON.stringify((await t.turns()).map(turn => ({ before: turn.before, text: turn.text!.slice(-160) })))}\n`);
      process.stdout.write(`OBS-H runs ${JSON.stringify((await t.runs()).map(run => ({ id: run.id.slice(0, 8), status: run.status, code: run.errorCode, started: run.startedAt, finished: run.finishedAt, reason: run.invocationSource, retryOf: run.retryOfRunId?.slice(0, 8), session: run.nativeSessionId?.slice(0, 8) })))}\n`);
      process.stdout.write(`OBS-H opens ${JSON.stringify(await t.opens())}\n`);
      throw error;
    });
    // An order that was under way undoes one stop; the next one is through.
    const through = stops.findIndex(({ undoneBy }) => !undoneBy.length);
    expect(stops.slice(0, through + 1).map(({ undoneBy }) => undoneBy.length)).toEqual(runner === "asked" ? [1, 0] : [0]);
    expect(orders.filter(({ at }) => at > stops[through]!.from && at < (opened[0] ?? 0)).map(order => order.what)).toEqual([]);
    const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, id));
    expect(lease).toMatchObject({ cleanupStatus: "success", metadata: { remoteExecutionTermination: { state: "stopped" } } });
    if (!review) {
      // Nothing is lost with the silence: the next run works in the same box, on the stopped turn's file.
      expect(t.boxes.size).toBe(1);
      expect(readdirSync(box.outside("/box"), { recursive: true }).filter(name => String(name).endsWith("/month.txt"))).toHaveLength(1);
    }
  }, 330_000);
});
