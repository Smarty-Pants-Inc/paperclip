// Fork: a person writes to an agent. The server starts a Runner in the agent's computer, and it dies before it has taken its first
// order. The server puts the saved conversation aside and starts another Runner for a new one; that one dies too. The run's second
// try goes back to the saved conversation, in the same computer, which is kept from turn to turn. Real queue, worker, PostgreSQL,
// object store, executor and Runner; only the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";

describeEmbeddedPostgres("a Runner that dies before its first order", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { await t?.close(); });

  const onlyBox = () => {
    expect(t.boxes.size, "one computer").toBe(1);
    return t.boxes.values().next().value!;
  };
  /** The Runners at work in the computer, by their process ids out here. A call of the same program for its version is none. */
  function runners(): number[] {
    const network = (id: string | number) => { try { return readlinkSync(`/proc/${id}/ns/net`); } catch { return null; } };
    const own = network(onlyBox().pid);
    if (!own || own === network(process.pid)) throw new Error("The computer has no network of its own");
    return readdirSync("/proc").filter(id => /^\d+$/.test(id) && network(id) === own).filter(id => {
      try {
        const args = readFileSync(`/proc/${id}/cmdline`, "utf8").split("\0");
        return args[0]!.endsWith("paperclip-runnerd") && args[1] !== "reap-lineage" && args.includes("--state-dir");
      } catch { return false; }
    }).map(Number);
  }
  /** The run that the Runner in the conversation's folder last wrote down. Folders put aside have a longer name. */
  function runOnDisk(): unknown {
    const root = onlyBox().outside("/box");
    const name = (readdirSync(root, { recursive: true }) as string[]).find(path => /sessions\/[0-9a-f]{64}\/runner\/runner-state\.json$/.test(path));
    try { return name ? JSON.parse(readFileSync(join(root, name), "utf8")).runId : null; } catch { return null; }
  }
  const secondRun = async () => (await t.runs())[1]!;
  const coordinator = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, (await secondRun()).id)))[0]!;

  /** One finished turn, saved. Then her message, whose first try loses each Runner while the server waits for its first answer:
   * the one that was to go on in the conversation, and the one that was to begin a new one. */
  async function firstTryFalls() {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    // A small change of settings keeps the conversation. But then the server may begin a new one when the old one can't be opened.
    await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":500000}'::jsonb` }).where(eq(agents.id, t.agentId));
    // The Runner runs, and nothing that the server says reaches it: it has certainly taken no order when it dies.
    t.provider.answers = () => false;
    await t.say(WORDS);
    const ended = t.drain(), run = await secondRun();
    for (const order of ["run.attach", "run.prepare"]) {
      await expect.poll(async () => {
        const journal = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId: run.id });
        const orders = [...journal?.records ?? []].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value) as { type: string; status: string });
        return orders.some(({ type }) => type === order) && orders.every(({ status }) => status === "pending") && runOnDisk() === run.id && runners().length === 1;
      }, { timeout: 90_000, message: `the server waits for ${order}` }).toBe(true);
      for (const pid of runners()) process.kill(pid, "SIGKILL");
    }
    await ended;
    t.provider.answers = () => true;
    const fallen = await secondRun();
    expect(await coordinator(), fallen.error ?? "the first try").toMatchObject({ phase: "retryable_failure", attempt: 1 });
    expect(fallen.nativeSessionId).toBe(first!.nativeSessionId);
    const [aside] = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, fallen.id),
      sql`${heartbeatRunEvents.payload}->>'span' = 'provider.session.archive_before_replacement'`));
    expect(aside?.payload, "the first try had put the conversation aside").toMatchObject({ outcome: "ok" });
    const opens = await t.opens();
    expect(opens, "the model was asked for nothing yet").toEqual([{ event: "start", thread: opens[0]!.thread }]);
    expect(await t.heard(WORDS)).toBe(0);
    return { first: first!, thread: opens[0]!.thread };
  }

  /** The server's own second try of the run, without its half minute of waiting. */
  async function secondTry() {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, (await secondRun()).id));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    const runs = await t.drain();
    process.stdout.write(`OPENS ${JSON.stringify(await t.opens())}\n${runs.map(run => `${run.status} ${run.errorCode ?? "-"} ${run.error ?? ""}`).join("\n")}\n`);
    expect(runs, "the same run").toHaveLength(2);
    expect(runs[1], runs[1]!.error ?? "the second try").toMatchObject({ status: "succeeded" });
    expect(await coordinator()).toMatchObject({ phase: "committed", attempt: 2 });
    expect(await t.heard(WORDS), "her message reaches the model once").toBe(1);
    expect(runners(), "one Runner at work").toHaveLength(1);
    return runs[1]!;
  }

  boxIt("goes on in the saved conversation at the run's second try", async () => {
    const { first, thread } = await firstTryFalls();
    const run = await secondTry();
    expect.soft(await t.opens(), "the model's own conversation").toEqual([{ event: "start", thread }, { event: "resume", thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect.soft(run).toMatchObject({ nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    await t.say("Check June.");
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? "the turn after").toBe("succeeded");
    expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[thread, 0], [thread, 1], [thread, 2]]);
  }, 280_000);

  boxIt.each([
    ["the save is gone", async () => { await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)); }],
    ["the save is not of the run that last worked in it", async () => {
      await t.db.update(nativeHarnessBackups).set({ runId: (await secondRun()).id }).where(eq(nativeHarnessBackups.issueId, t.issueId)); }],
    ["nobody can say whether the Runner is dead", async () => {
      t.provider.needs = command => command.includes("paperclip-runner-recovery-check") ? Number.MAX_SAFE_INTEGER : 0; }],
    ["the model's program gives no answer to it", () => t.holdNextResume()],
  ] as const)("answers in a new conversation, in the same try, when %s", async (_why, change) => {
    const { thread } = await firstTryFalls();
    await change();
    await secondTry();
    const starts = (await t.opens()).filter(open => open.event === "start");
    expect(starts, "one new conversation").toHaveLength(2);
    expect(starts[1]!.thread).not.toBe(thread);
    expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[thread, 0], [starts[1]!.thread, 0]]);
  }, 280_000);
});
