// Fork: a person writes to an agent. The server starts a Runner in the agent's computer, and it dies before it has taken its first
// order. Another Runner dies too, either in that try or in the run's second try. The second try goes on in the saved
// conversation, in the same computer, which is kept from turn to turn. Real queue, worker, PostgreSQL,
// object store, executor and Runner; only the sandbox provider and the model are stand-ins.
import { readdirSync, readFileSync, readlinkSync } from "node:fs";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, heartbeatRunEvents, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider-hq.fork.js";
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

  async function killBeforeOrder(runId: string, attempt: number, order: "run.attach" | "run.prepare") {
    await expect.poll(async () => {
      const journal = await loadNativeRunnerCheckpoint(t.db, { companyId: t.companyId, issueId: t.issueId, runId });
      const orders = [...journal?.records ?? []].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value) as { type: string; status: string });
      return (order !== "run.attach" || orders.length === 1) && orders.some(({ type }) => type === order)
        && orders.every(({ status }) => status === "pending") && runOnDisk() === runId && runners().length === 1;
    }, { timeout: 90_000, message: `the server waits for ${order} in try ${attempt}` }).toBe(true);
    expect(await coordinator()).toMatchObject({ runId, phase: "observed", attempt });
    const live = runners();
    expect(live).toHaveLength(1);
    process.kill(live[0]!, "SIGKILL");
  }

  async function firstTryFalls(deaths: 1 | 2 = 2) {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id))).map(row => row.status),
      { timeout: 30_000 }).toContain("current");
    expect(await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" })).toMatchObject({ closed: 1, failed: 0 });
    // With the same settings the first try uses the warm checkpoint. Change them to let it replace the
    // conversation straight away and lose a second Runner before the run's second try.
    if (deaths === 2) await t.db.update(agents).set({ adapterConfig: sql`${agents.adapterConfig} || '{"idleTimeoutMs":500000}'::jsonb` }).where(eq(agents.id, t.agentId));
    // The Runner runs, and nothing that the server says reaches it: it has certainly taken no order when it dies.
    t.provider.answers = () => false;
    await t.say(WORDS);
    const ended = t.drain(), run = await secondRun();
    await killBeforeOrder(run.id, 1, "run.attach");
    if (deaths === 2) await killBeforeOrder(run.id, 1, "run.prepare");
    await ended;
    t.provider.answers = () => true;
    const fallen = await secondRun();
    expect(await coordinator(), fallen.error ?? "the first try").toMatchObject({ phase: "retryable_failure", attempt: 1 });
    expect(fallen.nativeSessionId).toBe(first!.nativeSessionId);
    const [aside] = await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, fallen.id),
      sql`${heartbeatRunEvents.payload}->>'span' = 'provider.session.archive_before_replacement'`));
    if (deaths === 1) expect(aside, "the first try did not replace the conversation").toBeUndefined();
    else expect(aside?.payload, "the first try had put the conversation aside").toMatchObject({ outcome: "ok" });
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
    // The provider can use the same account session for different threads.
    const admitted = (await secondRun()).runnerProfileJson?.sessionCheckpoint;
    expect(admitted).toMatchObject({ sessionId: thread, providerSessionId: expect.any(String) });
    expect(admitted).not.toMatchObject({ providerSessionId: thread });
    const run = await secondTry();
    expect.soft(run.runnerProfileJson?.sessionCheckpoint).toMatchObject({ sessionId: thread });
    expect.soft(await t.opens(), "the model's own conversation").toEqual([{ event: "start", thread }, { event: "resume", thread }]);
    expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect.soft(run).toMatchObject({ nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    await t.say("Check June.");
    const last = (await t.drain()).at(-1)!;
    expect(last.status, last.error ?? "the turn after").toBe("succeeded");
    expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[thread, 0], [thread, 1], [thread, 2]]);
  }, 280_000);

  boxIt("keeps the conversation when one Runner dies in each try of the same run", async () => {
    const { first, thread } = await firstTryFalls(1);
    const { id, runnerProfileJson } = await secondRun();
    expect((await coordinator()).failureDetail).toMatchObject({ recoveryMode: "exact_checkpoint_resume" });
    expect(runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerRecoveryPolicy: "allow_replacement_after_resume_failure" });
    t.provider.answers = () => false;
    const [run] = await Promise.all([
      secondTry(),
      killBeforeOrder(id, 2, "run.attach").finally(() => { t.provider.answers = () => true; }),
    ]);
    expect(run.id).toBe(id);
    expect(await t.opens(), "the model's own conversation").toEqual([{ event: "start", thread }, { event: "resume", thread }]);
    expect(run).toMatchObject({ nativeSessionId: first.nativeSessionId, sessionIdAfter: first.sessionIdAfter });
    expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[thread, 0], [thread, 1]]);
  }, 280_000);

  boxIt.each([
    ["the save is gone", false, async () => { await t.db.delete(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId)); }],
    ["the save is not of the run that last worked in it", false, async () => {
      await t.db.update(nativeHarnessBackups).set({ runId: (await secondRun()).id }).where(eq(nativeHarnessBackups.issueId, t.issueId)); }],
    ["nobody can say whether the Runner is dead", false, async () => {
      t.provider.needs = command => command.includes("paperclip-runner-recovery-check") ? Number.MAX_SAFE_INTEGER : 0; }],
    ["the model's program gives no answer to it", true, () => t.holdNextResume()],
  ] as const)("answers in a new conversation, in the same try, when %s", async (_why, expectsResume, change) => {
    const { thread } = await firstTryFalls();
    await change();
    await secondTry();
    const opens = await t.opens();
    expect(opens.filter(open => open.event === "resume"), "attempts to reopen the save").toEqual(
      expectsResume ? [{ event: "resume", thread }] : [],
    );
    const starts = opens.filter(open => open.event === "start");
    expect(starts, "one new conversation").toHaveLength(2);
    expect(starts[1]!.thread).not.toBe(thread);
    expect((await t.turns()).map(turn => [turn.thread, turn.before])).toEqual([[thread, 0], [starts[1]!.thread, 0]]);
  }, 280_000);
});
