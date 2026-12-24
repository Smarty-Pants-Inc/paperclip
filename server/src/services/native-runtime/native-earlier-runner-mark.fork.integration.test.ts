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
    await expect.poll(saved, { timeout: 60_000, interval: 250 })
      .toMatchObject({ lifecycle: "reconciliation_required", freshSessionRequired: true, activeProviderTurnId: null });
    await t.heartbeat.drainActiveRunExecutions();
    for (let n = 0; n < 10 && await done() !== "done"; n += 1) await pass();
    await pass();
    const runs = (await t.runs()).map(run => [run.status, run.errorCode]);
    expect(await done(), JSON.stringify(runs)).toBe("done");
    expect(runs.filter(([status]) => status === "succeeded")).toHaveLength(1);
    expect((await t.holds()).filter(hold => hold.status === "active")).toEqual([]);
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "start"]);
    expect(await t.heard("Check March.")).toBe(2);
    const root = dirname(t.controller), kept = (await readdir(root, { recursive: true })).filter(name => name.endsWith("month.txt"));
    expect(kept.length).toBeGreaterThan(1);
    for (const name of kept) expect(await readFile(join(root, name), "utf8")).toBe("March");
  }, 280_000);

  boxIt("is refused by an earlier server, which goes on from the save made before the mark", async () => {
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
    // Nobody has to write: the task goes on in its conversation, from the save made before the mark, in a folder of the same
    // name. The marked files stay as they are.
    expect(await task()).toBe("done");
    expect((await t.opens()).map(open => open.event)).toEqual(["start", "resume"]);
    expect(await t.heard("And April.")).toBe(1);
    expect(await readFile(path!, "utf8")).toBe(closed);
    server.old = false;
    await t.say("And May.");
    await t.drain();
    expect(await task()).toBe("done");
    expect((await t.runs()).map(run => run.nativeSessionId)).toEqual(Array(4).fill(first!.nativeSessionId));
    expect([await t.heard("And April."), await t.heard("And May.")]).toEqual([1, 1]);
    expect(await readFile(path!, "utf8")).toBe(closed);
  }, 280_000);
});
