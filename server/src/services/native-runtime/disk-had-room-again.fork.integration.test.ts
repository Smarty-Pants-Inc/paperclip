// Fork: a Runner that dies on a full disk leaves "No space left on device" in the conversation's folder in the sandbox. Later the
// disk has room, a start falls for another reason, and the server took the old line for a new one: it named the fall a full disk,
// which it never repeats by itself, so the task waited for a person. Real queue, PostgreSQL, executor and Runner, in a sandbox with
// a disk of its own that is really full and then has room again. Only the sandbox provider and the model are stand-ins.
import { appendFileSync, existsSync, readdirSync, readFileSync, statfsSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import { afterEach, beforeEach, describe, expect, it, vi } from "vitest";
import { heartbeatRunEvents, issues, nativeRunFinalizations } from "@paperclipai/db";
import { nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createBoardQueuedCommentSteering } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { readBoardQueuedComments } from "../../modules/wake-queue/index.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const FULL = "sandbox_disk_full", LINE = "No space left on device";
/** The file that a Runner writes whole when it ends, and the one that every Runner's stderr is appended to. */
const LAST = "runnerd.stderr.log", STDERR = "runnerd.process-stderr.log";

describe("a fall after the disk was full", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  /** Acts before the server's next command of this name reaches the sandbox. */
  let acts: { command: string; act: () => Promise<void> }[], launches: number;
  beforeEach(async () => {
    expect(boxSupported, "requires Linux, bwrap and the Runner binaries").toBe(true);
    t = await refusingSandboxTask(fixture, { diskBytes: 4 * 1024 ** 3 });
    t.provider.reopenRecordedFolder = true;
    acts = [];
    launches = 0;
    t.provider.needs = async command => {
      if (command.includes(" paperclip-runner-launch ")) launches += 1;
      const at = acts.findIndex(entry => command.includes(` ${entry.command} `));
      if (at >= 0) await acts.splice(at, 1)[0]!.act();
      return 0;
    };
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
  });
  afterEach(async () => { await t?.close(); });

  const box = () => [...t.boxes.values()].at(-1)!;
  /** Where the Runners of this conversation leave their words. */
  const folder = () => {
    const workspaces = box().outside("/box/.paperclip-workspaces");
    const sessions = join(workspaces, readdirSync(workspaces).find(name => !name.startsWith("."))!, ".paperclip-runtime/paperclip-runner/sessions");
    return join(sessions, readdirSync(sessions)[0]!, "diagnostics");
  };
  const words = (name: string) => existsSync(join(folder(), name)) ? readFileSync(join(folder(), name), "utf8") : "";
  const events = async (n: number) => {
    const run = (await t.runs())[n];
    return run ? t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.runId, run.id))) : [];
  };
  const turnStarted = (n: number) => expect.poll(async () => (await events(n)).some(event => event.eventType === "turn.started"), { timeout: 60_000 }).toBe(true);

  const freeKiB = () => {
    const { bavail, bsize } = statfsSync(folder());
    return bavail * bsize / 1024;
  };
  const floor = 2 * 1024 ** 2;

  /** The Runner dies on a full disk. Keep it full through the first look, then make room before the replacement starts. */
  async function runsFull(file: typeof LAST | typeof STDERR, crash = false) {
    await t.hold("answer");
    await t.say("Check April.");
    const turn = t.drain();
    await turnStarted(1);
    let left = "", atExit = Infinity;
    acts.push({ command: "paperclip-runner-diagnostics", act: async () => { left = words(file); atExit = freeKiB(); } });
    acts.push({ command: "paperclip-runner-disk-reserve-release", act: async () => {
      await t.disk("room");
      if (crash) await t.crashNextResume();
    } });
    // While a command still fills the disk, a line fits into a file that has begun a block, and a new file does not.
    if (file === STDERR) appendFileSync(join(folder(), STDERR), "paperclip-runnerd: an earlier note\n");
    launches = 0;
    try { await t.disk(file === STDERR ? "still filling" : "full"); }
    finally { await t.release("answer"); }
    await expect.poll(() => left, { timeout: 60_000, message: "the server asks why the Runner is gone" }).toContain(LINE);
    await turn;
    expect(atExit).toBeLessThan(1024);
    expect(freeKiB()).toBeGreaterThan(floor);
    return left;
  }
  /** The open records of a failure that wait for a person. */
  const cards = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status) && hold.ownerType === "board").map(hold => hold.cause);
  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass(round = 0) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    const now = new Date(Date.now() + round * 60_000);
    await settleUnrecoverableExecutions(t.db, now);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(now);
    await t.drain();
  }
  async function goesOnByItself() {
    const status = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    for (let n = 0; n < 8 && await status() !== "done"; n += 1) await pass(n);
    expect(await status()).toBe("done");
    expect(await cards()).toEqual([]);
  }

  it.each([
    ["1: in the log of every Runner's stderr", STDERR, false],
    ["2: in the Runner's own file", LAST, false],
    ["3: in both files, as an earlier server left them", STDERR, true],
  ] as const)("a start's fall has its true name and the conversation goes on by itself, the old line %s", async (_where, file, earlierServer) => {
    const left = await runsFull(file);
    expect((await t.runs())[1]!.status).toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    if (earlierServer) {
      writeFileSync(join(folder(), STDERR), left);
      writeFileSync(join(folder(), LAST), `paperclip-runnerd: failed to commit durable state: ${LINE} (os error 28)`);
    }
    expect(words(file)).toContain(LINE);
    await t.crashNextResume();
    await t.say("Check May.");
    await t.drain();
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    expect(await cards()).toEqual([]);
    await goesOnByItself();
    expect(new Set((await t.opens()).map(open => open.thread)).size).toBe(1);
    expect(t.boxes.size).toBe(1);
  }, 280_000);

  it.each([
    ["4: a full disk without a line", "full", "", undefined, FULL],
    ["4: no inodes without a line", "room", "", "no inodes", FULL],
    ["11: an unreadable disk size with a line", "room", "EDQUOT", "unavailable", FULL],
    ["just below the limit with a line", floor - 4, "disk quota exceeded", undefined, FULL],
    ["exactly at the limit with a line", floor, "EDQUOT", undefined, "native_runner_process_exited"],
    ["little room but no line", 32768, "", undefined, "native_runner_process_exited"],
  ] as const)("%s", async (_name, space, line, df, expected) => {
    await t.holdNextTurn();
    await t.say("Check April.");
    const turn = t.drain();
    await expect.poll(() => t.heard("Check April."), { timeout: 60_000 }).toBe(1);
    if (line) appendFileSync(join(folder(), STDERR), line + "\n");
    t.provider.df = df;
    let seen: number | undefined;
    acts.push({ command: "paperclip-runner-diagnostics", act: async () => {
      await t.disk(space);
      seen = freeKiB();
    } });
    box().halt();
    await turn;
    if (space === "room") expect(seen).toBeGreaterThan(floor);
    else expect(seen).toBe(space === "full" ? 0 : space);
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: expected });
    if (expected === FULL) expect(await cards()).toEqual([FULL]);
  }, 280_000);

  it.each([["in the turn", false], ["at the new start", true]] as const)(
    "5: a run whose Runner died on the full disk and was started again names it when it fails %s", async (_when, atStart) => {
      await t.lostTurnUnnamed();
      await runsFull(LAST, atStart);
      const [, failed] = await t.runs();
      expect(launches).toBeGreaterThan(0);
      expect(failed!.status).toBe("failed");
      expect(failed!.error).toMatch(atStart ? /^The agent's computer ran out of disk space/ : /^The agent filled the disk of its computer/);
      if (atStart) expect(failed!.errorCode).toBe(FULL);
    }, 280_000);

  it("6: a server that starts after the Runner's end finds that Runner's own words", async () => {
    // A server that is gone is known to be gone after this time, instead of 90 seconds.
    vi.stubEnv("PAPERCLIP_CONTROLLER_LEASE_TTL_MS", "10000");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    appendFileSync(join(folder(), STDERR), "paperclip-runnerd: an earlier note\n");
    const other = await t.otherServer();
    await t.hold("answer");
    void t.say("Check April.", {}, other.wakeup).catch(() => undefined);
    await turnStarted(1);
    // It stands still while its Runner dies on the full disk, and then it is gone.
    other.child.kill("SIGSTOP");
    await t.disk("still filling");
    await t.release("answer");
    await expect.poll(() => words(STDERR), { timeout: 60_000 }).toContain(LINE);
    const own = words(STDERR).split("\n").at(-2)!, gone = new Promise(resolve => other.child.once("exit", resolve));
    other.child.kill("SIGKILL");
    await gone;
    await t.disk("room");
    await expect.poll(async () => {
      await pass();
      return (await events(1)).map(event => (event.payload?.remoteRunnerRecovery as { runnerExitEvidence?: string } | undefined)?.runnerExitEvidence ?? "").join("\n");
    }, { timeout: 120_000, interval: 500 }).toContain(own);
  }, 280_000);

  it("7: a new start leaves both earlier files intact", async () => {
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    for (const file of [LAST, STDERR]) appendFileSync(join(folder(), file), `earlier ${file}: ${LINE}\n`);
    launches = 0;
    await t.say("Check April.");
    await t.drain();
    expect(launches).toBeGreaterThan(0);
    for (const file of [LAST, STDERR]) expect(words(file)).toContain(`earlier ${file}: ${LINE}`);
  }, 280_000);

  it.each([["in its turn", false], ["when it does not answer the new run", true]] as const)(
    "8: a run that takes over the warm Runner started after the full disk has its true name when that one ends %s", async (_when, silent) => {
      await runsFull(LAST);
      expect((await t.runs())[1]!.status).toBe("succeeded");
      if (silent) box().signalRunners("SIGSTOP");
      else await t.holdNextTurn();
      await t.say("Check May.");
      const turn = t.drain();
      // The new run has reserved the Runner and asks it for its session.
      if (silent) await expect.poll(async () => (await events(2)).some(event => event.message?.includes("runner.attach.registration")), { timeout: 60_000 }).toBe(true);
      else await expect.poll(() => t.heard("Check May."), { timeout: 60_000 }).toBe(1);
      box().halt();
      await turn;
      expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "native_runner_process_exited" });
      expect(await cards()).not.toContain(FULL);
      if (!silent) await goesOnByItself();
    }, 280_000);

  /** A warm Runner has noted a disk error and lives on. It stands still before it notes that it takes the next run over, and then it ends. */
  async function endsBeforeTakeover(refusal: string, atTheEnd: () => Promise<void>) {
    await t.hold("answer");
    await t.say("Check April.");
    const turn = t.drain();
    await turnStarted(1);
    // Pi can't write down a message that a person sends into the turn. The Runner notes its answer, and the message waits for the next run.
    await t.refuseSteer(refusal);
    await t.say("Check May.");
    const [issue] = await t.db.select().from(issues).where(eq(issues.id, t.issueId)), run = (await t.runs())[1]!;
    const actor = { actorType: "user" as const, actorId: t.owner, agentId: null, runId: null, agentApiKeyId: null };
    const waiting = () => readBoardQueuedComments({ executor: t.db, issue: issue!, activeRun: run, actor });
    await expect.poll(async () => (await waiting()).queueId, { timeout: 20_000 }).toBeTruthy();
    const { queueId, revision, entries } = await waiting();
    await createBoardQueuedCommentSteering(t.db)({ issue: issue!, actor, queueId: queueId!, revision, targetRunId: run.id, commentId: entries[0]!.comment.id },
      { userId: t.owner, source: "session" } as never).catch(() => undefined);
    expect(await t.steers()).toHaveLength(1);
    await t.release("answer");
    await expect.poll(async () => (await t.runs()).length, { timeout: 60_000, interval: 10 }).toBe(3);
    expect(box().signalRunners("SIGSTOP")).toBeGreaterThan(0);
    const next = turn.then(() => t.drain());
    await expect.poll(async () => (await events(2)).some(event => event.message?.includes("runner.attach.registration")), { timeout: 60_000 }).toBe(true);
    const state = JSON.parse(readFileSync(join(folder(), "../runner/runner-state.json"), "utf8"));
    expect(state.diagnostics.slice(-4).join("\n")).toContain("ENOSPC");
    await atTheEnd();
    box().halt();
    await next;
  }

  it("9: a warm Runner dies before it notes the takeover, with a disk error in its saved list", async () => {
    await endsBeforeTakeover(`ENOSPC: ${LINE.toLowerCase()}, write`, async () => expect(freeKiB()).toBeGreaterThan(floor));
    expect((await t.runs()).map(row => [row.status, row.errorCode])).toEqual([["succeeded", null], ["succeeded", null], ["failed", "native_runner_process_exited"]]);
    expect(await cards()).not.toContain(FULL);
    await goesOnByItself();
  }, 280_000);

  // What the server classifies is the end of a longer text, so the saved note's own words can be cut off.
  it.each([
    ["behind long files, the disk size unreadable", "", "unavailable", "full"],
    ["behind long files, little room", "", undefined, 32768],
    ["at the start of a long note, little room", " at /box/workspace".repeat(80), undefined, 32768],
  ] as const)("9: on a disk without room the saved note still names it %s", async (_where, rest, df, space) => {
    await endsBeforeTakeover(`ENOSPC: ${LINE.toLowerCase()}, write${rest}`, async () => {
      if (!rest) for (const file of [LAST, STDERR]) writeFileSync(join(folder(), file), "an ordinary line of the Runner\n".repeat(100));
      t.provider.df = df;
      await t.disk(space);
    });
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: FULL });
    expect(await cards()).toEqual([FULL]);
  }, 280_000);

  it("10: a warm Runner wrote to stderr in the earlier run and dies in the next one", async () => {
    await t.hold("answer");
    await t.say("Check April.");
    const turn = t.drain();
    await turnStarted(1);
    appendFileSync(join(folder(), STDERR), `paperclip-runnerd: tool result body kept in memory, store write failed: ${LINE} (os error 28)\n`);
    await t.holdNextTurn();
    await t.release("answer");
    await turn;
    expect((await t.runs())[1]!.status).toBe("succeeded");
    await t.say("Check May.");
    const next = t.drain();
    await expect.poll(() => t.heard("Check May."), { timeout: 60_000 }).toBe(1);
    expect(freeKiB()).toBeGreaterThan(floor);
    box().halt();
    await next;
    expect((await t.runs())[2]).toMatchObject({ status: "failed", errorCode: "native_runner_process_exited" });
    expect(await cards()).not.toContain(FULL);
    expect(words(STDERR)).toContain(LINE);
  }, 280_000);
});
