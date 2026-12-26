// Fork: an earlier Runner could end itself at the end of a turn and leave the turn open under a mark that doesn't say why. The
// Runner that comes after it tells the turn's end and never opens that conversation again. Nobody has to write or press anything:
// the task goes on once, in a new conversation, with its files. Real queue, PostgreSQL, executor, Runner and boxes; the provider is
// a stand-in, and the mark is written into the saved state by hand.
import { readdir, readFile, writeFile } from "node:fs/promises";
import { dirname, join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { heartbeatRunEvents, issues, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { FRESH_CONTINUATION_SAVED_WORK_BOUND_MS } from "../fresh-continuation-fallback.js";

// The server before this change took only the lifecycle of a stop.
const server = vi.hoisted(() => ({ old: false }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const now = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return { ...now, savedProviderIsStopped: (provider: Record<string, unknown>) => server.old ? provider.lifecycle === "prepared" : now.savedProviderIsStopped(provider) };
});

describeEmbeddedPostgres("a conversation an earlier Runner marked for a check", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => { if (boxSupported) t = await refusingSandboxTask(fixture); });
  afterEach(async () => { server.old = false; await t?.close(); });

  /** The server's own periodic work, with every wait it recorded already over. */
  async function pass() {
    const last = (await t.runs()).at(-1)!;
    const checks = (await t.holds()).map(hold => {
      const check = hold.evidence.freshContinuationCheck as { nextCheckAt?: number; firstPendingAt?: number } | undefined;
      return Math.max(check?.nextCheckAt ?? 0, (check?.firstPendingAt ?? 0) + FRESH_CONTINUATION_SAVED_WORK_BOUND_MS);
    });
    const later = new Date(Math.max(Date.now() + 60 * 60_000, ...checks) + 1);
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${last.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await settleUnrecoverableExecutions(t.db, later);
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.promoteDueScheduledRetries(later);
    await t.drain();
  }

  boxIt("goes on by itself, once, in a new conversation and with its files", async () => {
    await t.neverEnd(true);
    await t.writeMonthOnNextTurn();
    await t.say("Check March.");
    await t.heartbeat.resumeQueuedRuns();
    await expect.poll(t.turnIsAtWork, { timeout: 60_000 }).toBe(true);
    const [path] = await t.providerStates();
    const saved = async () => JSON.parse(await readFile(path!, "utf8"));
    await expect.poll(saved, { timeout: 30_000 }).toMatchObject({ lifecycle: "turn_active", activeProviderTurnId: "provider-turn-1" });
    // The server knows of the turn, or it would not start a Runner for this run again.
    await expect.poll(() => t.db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents)
      .where(and(eq(heartbeatRunEvents.companyId, t.companyId), eq(heartbeatRunEvents.eventType, "turn.accepted"))), { timeout: 30_000 }).toHaveLength(1);
    for (const box of t.boxes.values()) box.halt();
    await writeFile(path!, JSON.stringify({ ...await saved(), lifecycle: "reconciliation_required" }));
    await t.neverEnd(false);
    const done = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    // The server starts a new Runner for the same run, and that one tells the end. The lifecycle stays: the earlier program goes by it.
    const from = Date.now(), at = () => `${((Date.now() - from) / 1000).toFixed(0)} s`;
    await expect.poll(async () => (await saved()).freshSessionRequired === true, { timeout: 40_000, interval: 250 }).toBe(true).catch(() => undefined);
    process.stdout.write(`MARK after ${at()}: ${await saved().then(state => JSON.stringify({ lifecycle: state.lifecycle, freshSessionRequired: state.freshSessionRequired, activeProviderTurnId: state.activeProviderTurnId }), error => String(error).slice(0, 80))}\n`);
    const state = async () => `task ${await done()}, runs ${JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode]))}, holds ${JSON.stringify((await t.holds()).map(hold => [hold.cause, hold.status]))}, heard ${await t.heard("Check March.")}`;
    let before = "", busy = false;
    const work = () => { if (busy) return; busy = true; void pass().catch(error => process.stdout.write(`MARK pass: ${String(error).slice(0, 160)}\n`)).finally(() => { busy = false; }); };
    while (Date.now() - from < 14 * 60_000 && await done() !== "done") { const now = await state(); if (now !== before) { before = now; process.stdout.write(`MARK +${at()}: ${now}\n`); }
      if (!(await t.runs()).some(run => ["queued", "running", "scheduled_retry"].includes(run.status)) && Date.now() - from > 8 * 60_000) break; work(); await new Promise(resolve => setTimeout(resolve, 2_000)); }
    const runs = (await t.runs()).map(run => [run.status, run.errorCode]);
    process.stdout.write(`MARK end after ${at()}: task ${await done()}, runs ${JSON.stringify(runs)}, holds ${JSON.stringify((await t.holds()).map(hold => [hold.cause, hold.status]))}, opens ${JSON.stringify((await t.opens()).map(open => open.event))}, heard ${await t.heard("Check March.")}\n`);
    if (await done() !== "done") { await t.say("Please go on."); for (const end = Date.now() + 6 * 60_000; Date.now() < end && !await t.heard("Please go on.");) { work(); await new Promise(resolve => setTimeout(resolve, 2_000)); }
      process.stdout.write(`MARK she writes once more, after ${at()}: heard ${await t.heard("Please go on.")}, task ${await done()}, opens ${JSON.stringify((await t.opens()).map(open => open.event))}, runs ${JSON.stringify((await t.runs()).map(run => [run.status, run.errorCode]))}\n`); }
    expect(await done(), JSON.stringify(runs)).toBe("done");
    expect(runs.filter(([status]) => status === "succeeded")).toHaveLength(1);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard("Check March.")).toBe(2);
    const root = dirname(t.controller), kept = (await readdir(root, { recursive: true })).filter(name => name.endsWith("month.txt"));
    expect(kept.length).toBeGreaterThan(1);
    for (const name of kept) expect(await readFile(join(root, name), "utf8")).toBe("March");
  }, 1_500_000);

  boxIt("is refused and left alone by an earlier server, and a message gets a new one from the next", async () => {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" } as never);
    // As the new Runner leaves it once it has told the turn's end.
    const [path] = await t.providerStates();
    const closed = JSON.stringify({ ...JSON.parse(await readFile(path!, "utf8")), lifecycle: "reconciliation_required", freshSessionRequired: true,
      activeProviderTurnId: null, completedProviderTurnId: null, completedTurnAuthoritative: false, completedTurnProcessGeneration: null });
    await writeFile(path!, closed);
    const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status;
    server.old = true;
    await t.say("And April.");
    expect((await t.drain()).at(-1)).toMatchObject({ status: "failed", errorCode: "runner_harness_state_mismatch" });
    for (let n = 0; n < 2; n += 1) await pass();
    // It waits for a person: nothing was opened, sent or changed.
    expect(await task()).toBe("blocked");
    expect((await t.opens()).map(open => open.event)).toEqual(["start"]);
    expect(await readFile(path!, "utf8")).toBe(closed);
    server.old = false;
    for (let n = 0; n < 2; n += 1) await pass();
    expect(await task()).toBe("blocked");
    await t.say("And May.");
    await t.drain();
    for (let n = 0; n < 4 && await task() !== "done"; n += 1) await pass();
    expect(await task()).toBe("done");
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect([await t.heard("And April."), await t.heard("And May.")]).toEqual([1, 1]);
    expect(await readFile(path!, "utf8")).toBe(closed);
  }, 280_000);
});
