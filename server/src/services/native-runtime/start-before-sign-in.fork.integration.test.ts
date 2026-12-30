// Fork: a person writes after somebody changed the agent's settings, and the first start fails before its Runner has
// signed in. That says nothing about the saved conversation: the run is tried again and goes on in the same one.
// Real queue, PostgreSQL, executor and Runner; the sandbox provider is a stand-in at its plug-in's RPC edge.
import { spawnSync } from "node:child_process";
import { mkdir, readdir, readFile, rm, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agentWakeupRequests, agents, environmentLeases, heartbeatRunEvents, issueComments, issueThreadInteractions, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Check April too.";
describeEmbeddedPostgres("a start that fails before its Runner has signed in", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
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
        t.boxes.get(id)!.halt();
      }, 20);
      return false;
    };
    return first!;
  }
  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass(n: number, minutes = 60) {
    const later = new Date(Date.now() + n * minutes * 60_000);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) }).where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 }); await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup); await t.heartbeat.promoteDueScheduledRetries(later);
    return t.drain();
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

  // The first start on another sandbox fails before the save is there. The next one needs proof that the old sandbox stopped.
  boxIt.each([["comes later", "she waits"], ["never comes", "she waits"], ["never comes", "she waits, quick tries"], ["never comes", "she answered a card"],
    ["never comes", "nobody waits"]] as const)(
    "on a sandbox that never held the conversation: the proof that the old one stopped %s, %s", async (proof, who) => {
    const first = await finishedTurn("nothing"), [old] = t.boxes.keys();
    let asked = 0, refused = 0;
    t.provider.resume = () => asked++ === 0 ? "expired" : undefined as never;
    refuses = to => to.includes("/paperclip-runner/sessions/") && refused++ === 0;
    await t.say(WORDS); await t.drain();
    const lease = eq(environmentLeases.heartbeatRunId, first.id), [ended] = await t.db.select().from(environmentLeases).where(lease);
    const { remoteExecutionTermination, sandboxStopAndRetainReceipt, ...unproven } = ended!.metadata as Record<string, unknown>;
    expect(ended!.providerLeaseId).toBe(old);
    expect(remoteExecutionTermination, "the old sandbox was proven stopped").toBeDefined();
    await t.db.update(environmentLeases).set({ metadata: unproven }).where(lease);
    if (who === "nobody waits" || who === "she answered a card") await t.db.update(agentWakeupRequests).set({ requestedByActorType: "system" }).where(eq(agentWakeupRequests.requestedByActorType, "user"));
    if (who === "she answered a card") await t.db.insert(issueThreadInteractions).values({ companyId: t.companyId, issueId: t.issueId, kind: "request_confirmation",
      status: "accepted", createdByAgentId: t.agentId, resolvedByUserId: t.owner, resolvedAt: new Date(),
      payload: { version: 1, prompt: "Proceed?" }, result: { version: 1, outcome: "accepted" } });
    for (let n = 1; n <= 80 && await t.heard(WORDS) === 0; n++) {
      if (proof === "comes later" && (await t.runs())[2]?.status === "failed") await t.db.update(environmentLeases).set({ metadata: ended!.metadata }).where(lease);
      // Quick tries: all of them within the quarter of an hour in which a sandbox can still come back.
      await pass(n, who === "she waits, quick tries" && n <= 12 && (await t.runs()).length < 6 ? 1 : 60);
    }
    const runs = await t.runs(), last = runs.at(-1)!;
    const page = (await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId))).filter(c => c.authorType === "system").map(c => c.body);
    const log = ((await t.heartbeat.readLog(runs[2]!.id)) as { content?: string }).content;
    process.stdout.write(`ANOTHER SANDBOX, proof ${proof}, ${who}: ${JSON.stringify({ page, known: (await t.turns()).map(turn => turn.before),
      runs: runs.map(r => [r.status, r.contextSnapshot?.forceFreshSession ?? false, r.error?.slice(-90)]) })}\n`);
    // The next run sometimes gets one more new sandbox instead: that ends in a new conversation at once, and is older than this test.
    const another = runs[2]!.error!.includes("backup_without_reusable_lease");
    if (!another) expect(log).toContain("lacks=proof_that_the_old_sandbox_stopped");
    expect(last.status).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    if (proof === "comes later" && !another) {
      expect(last.nativeSessionId).toBe(first.nativeSessionId);
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
      expect(page).toEqual([]);
    } else {
      // Every try is for the same conversation; only then a new one, and she reads why. A person waits for three of them, and
      // for a quarter of an hour; without one there are as many as for any run without progress.
      expect(runs.slice(1, -1).every(r => r.nativeSessionId === first.nativeSessionId)).toBe(true);
      const tries = runs.length - 3;
      if (another) expect(tries).toBe(1);
      else if (who === "she waits, quick tries") expect([4, 5], "tries without the proof").toContain(tries);
      else expect(tries, "tries without the proof").toBe(who === "nobody waits" ? 8 : 3);
      // The new run knows which one failed, and through it the conversation that was left.
      expect(runs.find(r => r.id === last.contextSnapshot?.refusedBackupSourceRunId)?.nativeSessionId).toBe(first.nativeSessionId);
      expect((await t.turns()).at(-1)!.text).toContain("could not open the task's earlier conversation");
      expect(page).toEqual([expect.stringContaining("Your saved conversation couldn't be opened")]);
    }
  }, 600_000);

  // These two leave an unfinished task behind, which any later case would go on with: only cases that look at their own runs may follow.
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
    expect(tries!.attempt).toBe(3);
    // The run's own line can also be the bare "native_session_retry_exhausted"; then the cause stands beside it.
    expect(`${hers!.error} ${JSON.stringify(tries!.failureDetail)}`).toContain("runnerd exited unexpectedly");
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
