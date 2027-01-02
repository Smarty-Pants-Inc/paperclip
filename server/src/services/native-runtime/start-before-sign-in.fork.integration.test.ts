// Fork: a person writes after somebody changed the agent's settings, and the first start fails before its Runner has
// signed in. That says nothing about the saved conversation: the run is tried again and goes on in the same one.
// Real queue, PostgreSQL, executor and Runner; the sandbox provider is a stand-in at its plug-in's RPC edge.
import { spawnSync } from "node:child_process";
import { chmod, mkdir, readdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { setTimeout as delay } from "node:timers/promises";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, issueRecoveryActions, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { inParts } from "../../__tests__/helpers/test-parts.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { RUNNER_STATE_LOOK } from "./runner-state-gone.fork.js";

const WORDS = "Check April too.";
describeEmbeddedPostgres("a start that fails before its Runner has signed in", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = inParts(boxSupported ? realProcessIt : realProcessIt.skip, 2);
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  let failing = 0, failed = 0, refuses = (_to: string) => false, watch: ReturnType<typeof setInterval> | undefined;
  afterEach(async () => { clearInterval(watch); await t?.close(); });

  /** One finished, saved turn; its Runner is gone; then somebody changes the agent. */
  async function finishedTurn(change: "nothing" | "instruction" | "model" | "idle time") {
    failing = failed = 0; watch = undefined; refuses = () => false;
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    t.provider.refuse = ({ providerLeaseId, direction, to }) => {
      // The real add-on clears a folder before it fills it, also a read-only one. This stand-in copies over what is there.
      if (direction === "in") spawnSync("chmod", ["-R", "u+rwX", "--", t.boxes.get(providerLeaseId)!.outside(to)]);
      return direction === "in" && refuses(to);
    };
    const [first] = await t.wake();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)))
      .some(b => b.status === "current"), { timeout: 30_000 }).toBe(true);
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    if (change === "instruction") await writeFile(join(t.agentFiles, "AGENTS.md"), "Check the ledger twice.\n");
    const [agent] = await t.db.select().from(agents).where(eq(agents.id, t.agentId));
    await t.db.update(agents).set({ adapterConfig: { ...agent!.adapterConfig, ...(change === "model" ? { model: "example/second" } : {}),
      ...(change === "idle time" ? { idleTimeoutMs: 300_000 } : {}) } }).where(eq(agents.id, t.agentId));
    // While a start is to fail nobody reaches its Runner, and the Runner ends as soon as it lives.
    t.provider.answers = id => {
      if (failed >= failing) return true;
      watch ??= setInterval(() => {
        if (!t.boxes.get(id)?.runners()) return;
        clearInterval(watch); watch = undefined; failed++;
        t.boxes.get(id)!.crashRunner();
      }, 20);
      return false;
    };
    return first!;
  }
  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass(n: number) {
    const later = new Date(Date.now() + n * 60 * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await t.heartbeat.drainActiveRunExecutions();
    // The server waits ten minutes for the stop of a failed start's sandbox. That stop takes its own time here, so it ends before the hours pass.
    const stopping = async () => (await t.db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, t.issueId)))
      .some(hold => ["scheduled", "running"].includes(String((hold.evidence.systemRecovery as { state?: string } | undefined)?.state)));
    for (const until = Date.now() + 20_000; await stopping() && Date.now() < until; await delay(200)) {
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await settleUnrecoverableExecutions(t.db, new Date());
    }
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
  }
  /** The same again and again. An hour passes with each start, for the server permits only so many in an hour. Not with each look: how often it looks
   * before a stop is over is its own matter, and after a day it leaves a task to a person. */
  async function passUntil(done: () => Promise<boolean>) {
    for (const until = Date.now() + 300_000; !await done() && Date.now() < until;) await pass((await t.runs()).length);
  }
  /** She writes, and the server does what it does until her words have reached the model. */
  async function untilHeard(words: string) {
    await t.say(words); await t.drain();
    for (let n = 1; n <= 4 && await t.heard(words) === 0; n++) await pass(n);
    const runs = await t.runs(), attempts = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.issueId, t.issueId));
    process.stdout.write(`SCENE ${JSON.stringify({ failed, opens: await t.opens(), known: (await t.turns()).map(turn => turn.before), runs: runs.map(r => {
      const f = attempts.find(a => a.runId === r.id);
      return [r.status, r.errorCode, r.error?.slice(0, 200), r.resultJson?.continuityBreak, f?.attempt, String(f?.failureDetail?.message).slice(0, 200)];
    }) })}\n`);
    return runs;
  }

  boxIt.each([["instruction", "Runner ends"], ["model", "upload refused"], ["idle time", "upload refused"],
    ["instruction", "own files refused"], ["instruction", "old state not moved aside"], ["nothing", "upload refused"], ["nothing", "Runner ends"]] as const)(
    "the conversation goes on: %s changed, %s", async (change, fault) => {
      const first = await finishedTurn(change);
      let refused = 0;
      if (fault === "Runner ends") failing = 1;
      else if (fault !== "old state not moved aside") refuses = to =>
        (fault === "upload refused" ? to.endsWith("runtime-context.json") : to.includes("/context/instructions")) && refused++ === 0;
      else t.provider.beforeArchive = async (_live, archived) => {
        // Something stands where the folder for the old Runner's state belongs, for one start.
        const folder = dirname(archived), n = refused++;
        if (n === 0) { await mkdir(dirname(folder), { recursive: true }); await writeFile(folder, ""); }
        if (n === 1) await rm(folder);
      };
      const last = (await untilHeard(WORDS)).at(-1)!, [opened] = await t.opens();
      expect(fault === "Runner ends" ? failed : Math.min(refused, 1), "the start did fail").toBe(1);
      expect.soft(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
      expect.soft(last.resultJson?.continuityBreak).toBeUndefined();
      expect.soft(await t.opens()).toEqual([opened, { event: "resume", thread: opened!.thread }]);
      expect.soft((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
      expect(await t.heard(WORDS)).toBe(1);
      // The change itself did take effect.
      if (change === "model") expect(last.runnerProfileJson?.nativeExecutionInput).toMatchObject({ provider: { model: "example/second" } });
    }, 300_000);

  // The conversation's sandbox is gone for the start, and another one takes its place. Its first start falls while the save is on its way there, and the
  // next one gets the same new sandbox. The old one waits to be cleared away meanwhile. None of its files can be in the new one.
  boxIt.each(["is still being stopped", "could not be stopped yet", "was stopped or removed"] as const)("the conversation goes on in another sandbox while the old one %s", async state => {
    const first = await finishedTurn("nothing"), [old] = t.boxes.keys();
    let asked = 0, refused = 0, letGo = () => {};
    const gate = new Promise<void>(resolve => { letGo = resolve; });
    t.provider.resume = () => asked++ === 0 ? "expired" : undefined as never;
    refuses = to => to.includes("/paperclip-runner/sessions/") && refused++ === 0;
    t.provider.before = async (method, box) => {
      if (box !== old || !["environmentStopLease", "environmentDestroyLease"].includes(method)) return;
      if (state === "is still being stopped") await gate;
      if (state === "could not be stopped yet") throw new Error("the provider can't stop it now");
    };
    const oldLease = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first.id)))[0]!;
    await t.say(WORDS); await t.drain();
    const cleaning = t.heartbeat.sweepPendingCleanupLeases({ backoffMs: 0 });
    if (state === "is still being stopped") await expect.poll(async () => (await oldLease()).metadata?.pendingCleanupInFlight, { timeout: 15_000 }).toBe(true);
    else await cleaning;
    expect(Boolean((await oldLease()).metadata?.remoteExecutionTermination), "the end of the old sandbox is on record").toBe(state === "was stopped or removed");
    try { for (let n = 1; n <= 4 && await t.heard(WORDS) === 0; n++) await pass(n); } finally { letGo(); await cleaning; }
    const runs = await t.runs();
    process.stdout.write(`ANOTHER SANDBOX, the old one ${state}: ${JSON.stringify({ boxes: t.boxes.size, runs: runs.map(r => [r.status, r.nativeSessionId, r.error?.slice(-90)]) })}\n`);
    expect(refused, "the first start did fail").toBeGreaterThan(0);
    expect(runs.map(r => [r.status, r.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["failed", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // The provider refuses to hand the conversation's state over once, and then it does.
  boxIt.each(["nothing", "model"] as const)("the conversation goes on when one read of its state is refused: %s changed", async change => {
    const first = await finishedTurn(change), refuse = t.provider.refuse;
    let refused = 0;
    t.provider.refuse = transfer => transfer.direction === "out" && transfer.from.endsWith("/codex-provider-state.json") ? refused++ === 0 : refuse(transfer);
    const last = (await untilHeard(WORDS)).at(-1)!;
    expect(refused, "one read was refused").toBeGreaterThan(0);
    expect(last).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect(last.resultJson?.continuityBreak).toBeUndefined();
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // What says nothing about the save costs nobody the conversation, however often something else has failed before.
  boxIt.each(["the server can't open its copy of the state once", "six uploads are refused, and then two reads", "the sandbox hides the files once"])("the conversation goes on when %s", async fault => {
    const first = await finishedTurn("model"), refuse = t.provider.refuse;
    let uploads = fault.startsWith("six") ? 6 : 0, reads = 2, once = true;
    t.provider.refuse = transfer => transfer.to.endsWith("runtime-context.json") && uploads > 0 ? uploads-- > 0
      : fault.startsWith("six") && uploads === 0 && reads > 0 && transfer.from.endsWith("/codex-provider-state.json") ? (once = --reads > 0, true) : refuse(transfer);
    // It has to outlast the server's next look at the failed start.
    if (fault.startsWith("six")) t.provider.stop = () => delay(1_500); // test-budget:allow-sleep: a stop that takes longer than one pass of the server
    if (fault.startsWith("the server")) t.provider.handedOut = async copy => { if (once && copy.endsWith("provider-state.json")) { once = false; await chmod(copy, 0); } };
    if (fault.startsWith("the sandbox")) t.provider.answersCommand = args => once && args[0] === "-c" && /^test -f .*codex-provider-state\.json/s.test(args[1] ?? "") ? (once = false, { exitCode: 1 }) : undefined;
    await t.say(WORDS); await t.drain();
    await passUntil(async () => await t.heard(WORDS) > 0);
    process.stdout.write(`GOES ON, ${fault}: ${JSON.stringify({ reads, known: (await t.turns()).map(turn => turn.before), runs: (await t.runs()).map(r => [r.status.slice(0, 4), r.contextSnapshot?.forceFreshSession ?? false, r.error?.slice(-22)]) })}\n`);
    expect(once, "it did happen").toBe(false);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 600_000);

  boxIt("the conversation goes on at the same start when a file comes back while the server looks for it", async () => {
    const first = await finishedTurn("model"), files = [...t.boxes.values()][0]!.outside("/box");
    const file = join(files, (await readdir(files, { recursive: true })).find(name => name.endsWith("/runner/codex-provider-state.json"))!);
    let looks = 0;
    await rename(file, `${file}.hidden`);
    t.provider.around = async (args, run) => {
      if (args[0] === "-e" && args[1]!.includes("near===runner") && args.at(-1)!.endsWith("/codex-provider-state.json") && ++looks === 2) await rename(`${file}.hidden`, file);
      return run();
    };
    const runs = await untilHeard(WORDS);
    expect(looks, "looks for the file").toBe(2);
    expect(runs.map(r => [r.status, r.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // The save has just been brought into another sandbox, and the provider refuses to hand its state out once.
  boxIt("the conversation goes on in another sandbox when the first read there is refused", async () => {
    const first = await finishedTurn("model"), [old] = t.boxes.keys(), refuse = t.provider.refuse;
    let asked = 0, refused = 0;
    t.provider.resume = () => asked++ === 0 ? "expired" : undefined as never;
    t.provider.refuse = transfer => transfer.direction === "out" && transfer.providerLeaseId !== old && transfer.from.endsWith("/codex-provider-state.json")
      ? refused++ === 0 : refuse(transfer);
    const runs = await untilHeard(WORDS);
    expect(refused, "one read was refused").toBeGreaterThan(0);
    expect(runs.map(r => [r.status, r.nativeSessionId])).toEqual([["succeeded", first.nativeSessionId], ["failed", first.nativeSessionId], ["succeeded", first.nativeSessionId]]);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  boxIt.each([[1, 2], [2, 3]] as const)("the conversation goes on in another sandbox when it shows no file after the save came in, %s times", async (times, runsInAll) => {
    const first = await finishedTurn("model"), refuse = t.provider.refuse;
    let asked = 0, broughtIn = false, hidden = 0;
    t.provider.resume = () => asked++ === 0 ? "expired" : undefined as never;
    t.provider.refuse = transfer => { broughtIn ||= transfer.direction === "in" && transfer.to.includes("/paperclip-runner/sessions/"); return refuse(transfer); };
    t.provider.answersCommand = args => broughtIn && hidden < times && args[0] === "-c" && /^test -f [^]*base64/.test(args[1] ?? "") ? (hidden++, { exitCode: 1 }) : undefined;
    const runs = await untilHeard(WORDS);
    expect(hidden, "looks that found nothing").toBe(times);
    expect(runs.map(r => r.nativeSessionId)).toEqual(Array.from({ length: runsInAll }, () => first.nativeSessionId));
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  // The hard limit counts every failed start. It ends the retries, not the conversation.
  boxIt("after eight retries with failures of both kinds the task waits, and the next message goes on in the conversation", async () => {
    const first = await finishedTurn("model"), refuse = t.provider.refuse, NEXT = "Check May as well.";
    let uploads = 7, reads = Infinity;
    t.provider.refuse = transfer => transfer.to.endsWith("runtime-context.json") && uploads > 0 ? uploads-- > 0
      : uploads === 0 && reads > 0 && transfer.direction === "out" && transfer.from.endsWith("/codex-provider-state.json") ? (reads--, true) : refuse(transfer);
    await t.say(WORDS); await t.drain();
    await passUntil(async () => (await t.runs()).length > 9);
    for (let n = 11; n <= 14; n++) await pass(n);
    const starts = (await t.runs()).slice(1);
    process.stdout.write(`THE LIMIT: ${JSON.stringify(starts.map(r => [r.status, r.error?.slice(-30)]))}\n`);
    expect(starts.map(r => [r.status, r.nativeSessionId])).toEqual(Array.from({ length: 9 }, () => ["failed", first.nativeSessionId]));
    expect(await t.heard(WORDS)).toBe(0);
    reads = 0;
    await t.say(NEXT); await t.drain();
    await passUntil(async () => await t.heard(NEXT) > 0);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: first.nativeSessionId });
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    expect([await t.heard(WORDS), await t.heard(NEXT)]).toEqual([1, 1]);
  }, 600_000);

  // Nobody may wait for ever: what can't be opened any more gives way to a new conversation.
  boxIt.each([["nothing", "the sandbox has lost its file"], ["model", "the sandbox has lost its file"], ["nothing", "every read is refused"], ["model", "every read is refused"]] as const)(
    "she is answered in a new conversation: %s changed, %s", async (change, fault) => {
    const look = RUNNER_STATE_LOOK.forMs, first = await finishedTurn(change), refuse = t.provider.refuse;
    RUNNER_STATE_LOOK.forMs = 4_000;
    try {
      if (fault.startsWith("every")) t.provider.refuse = transfer => transfer.direction === "out" && transfer.from.endsWith("/codex-provider-state.json") || refuse(transfer);
      else {
        const files = [...t.boxes.values()][0]!.outside("/box"), lost = (await readdir(files, { recursive: true })).filter(name => name.endsWith("/runner/codex-provider-state.json"));
        expect(lost).toHaveLength(1);
        await rm(join(files, lost[0]!));
      }
      await t.say(WORDS); await t.drain();
      await passUntil(async () => await t.heard(WORDS) > 0);
      const runs = await t.runs(), [issue] = await t.db.select({ status: issues.status }).from(issues).where(eq(issues.id, t.issueId));
      process.stdout.write(`NEW CONVERSATION, ${change}, ${fault}: ${JSON.stringify({ issue, heard: await t.heard(WORDS), known: (await t.turns()).map(turn => turn.before),
        runs: runs.map(r => [r.status, r.nativeSessionId?.slice(0, 6), r.contextSnapshot?.forceFreshSession ?? false, r.error?.slice(-110)]) })}\n`);
      expect(await t.heard(WORDS), "she was heard").toBe(1);
      expect(runs.at(-1)!.status).toBe("succeeded");
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 0]);
      expect(runs.filter(r => r.status === "failed").length).toBe(fault.startsWith("every") ? 8 : change === "nothing" ? 1 : 0);
      void first;
    } finally { RUNNER_STATE_LOOK.forMs = look; }
  }, 900_000);

  boxIt.each(["nothing", "instruction"] as const)("when every start fails, her run ends after three with the reason: %s changed", async change => {
    const first = await finishedTurn(change);
    failing = Infinity;
    await t.say(WORDS); await t.drain();
    for (let n = 1; n <= 8 && (await t.runs()).length < 3; n++) await pass(n);
    const [, hers, next] = await t.runs();
    const [tries] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, hers!.id));
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, hers!.id));
    // What follows her run is the same with and without a change, and older than this test: it begins a new conversation.
    process.stdout.write(`EVERY START FAILS, ${change} changed: ${JSON.stringify({ attempts: tries?.attempt, code: hers!.errorCode,
      error: hers!.error?.slice(0, 200), detail: tries?.failureDetail?.message, next: next?.contextSnapshot?.forceFreshSession })}\n`);
    expect(hers).toMatchObject({ status: "failed", nativeSessionId: first.nativeSessionId });
    // The second try can start the Runner twice, and is the last one then.
    expect([2, 3], "tries of her run").toContain(tries!.attempt);
    // The run's own line can also be the bare "native_session_retry_exhausted"; then the cause stands beside it.
    expect(`${hers!.error} ${JSON.stringify(tries!.failureDetail)}`).toMatch(/runnerd exited unexpectedly|Runner could not restart the saved Pi conversation/);
    expect(events.some(e => e.payload?.span === "provider.session.archive_before_replacement"), "her run replaced the conversation").toBe(false);
    expect(await t.heard(WORDS)).toBe(0);
  }, 300_000);

  boxIt("a save that the model's program refuses after the sign-in still gives way", async () => {
    await finishedTurn("instruction");
    const files = [...t.boxes.values()][0]!.outside("/box");
    const history = join(files, (await readdir(files, { recursive: true })).find(name => name.endsWith("pi-sessions/model/session.jsonl"))!);
    await writeFile(history, (await readFile(history, "utf8")).replace("talk-", "lost-"));
    const last = (await untilHeard(WORDS)).at(-1)!;
    expect(last.status).toBe("succeeded");
    expect(last.resultJson?.continuityBreak).toEqual({ reason: "provider_session_replaced_after_resume_failure" });
    expect((await t.opens()).map(o => o.event)).toEqual(["start", "resume", "start"]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);
});
