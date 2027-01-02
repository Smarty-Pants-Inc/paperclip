// Fork: a run on a task that waits for other tasks fails in a way that counts as a person's matter: Pi crashed while it opened
// the conversation, or in the turn. The wake that the end of the last awaited task sends was thrown away, while the server still
// saved the files and after it had closed the failure's records as "blocked", so the task stood still for good. That end is new
// work: it starts one run. Now the server keeps such a record open while the task waits; those that it closed before are still
// there. Pi's crash in the opening of a start that only answers a comment is marked as such, and that answer doesn't wait for the
// other tasks: it goes on by itself, once. A record without the mark, from a server before this one, waits. Real queue, worker, PostgreSQL, executor and Runner; the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { executionWorkspaces, heartbeatRuns, issueComments, issueRecoveryActions, issueRelations, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { INTERACTION_DELIVERY_DENIED } from "../agent-interaction-delivery.js";
import { deliverReconciledExecutions, handOffAgedNativeTerminalHolds, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { issueService } from "../issues.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";
import { NATIVE_PROVIDER_CRASH_HOLD_CAUSE as CRASHED } from "./native-terminal-hold.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a crash on a task that waits for other tasks", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
  });
  afterEach(async () => { await t?.close(); });

  async function pass(minutes = 0) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(eq(nativeRunFinalizations.phase, "retryable_failure"));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    return t.drain();
  }
  const task = async () => (await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!;
  const open = async () => (await t.holds()).filter(hold => ["active", "escalated"].includes(hold.status));
  const say = (change: Record<string, unknown>) => issueService(t.db).update(t.issueId, { ...change, actorUserId: t.owner } as never);

  /** The task waits for these tasks, and a person's message starts a run. Pi crashes once while it opens the conversation, or in
   * the turn after it changed a file. The record is the one that a server before this one kept, unless it's asked for with its mark. */
  async function crash(where: "opening" | "turn", awaited = 1, marked = false) {
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 60_000 }).toContain("current");
    const others = Array.from({ length: awaited }, () => randomUUID());
    for (const id of others) {
      await t.db.insert(issues).values({ id, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: id, relatedIssueId: t.issueId, type: "blocks" });
    }
    await issueService(t.db).update(t.issueId, { status: "blocked" });
    if (where === "opening") {
      await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
      await t.crashNextResume();
    } else {
      await t.writeMonthOnNextTurn();
      await t.holdNextTurn();
    }
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented", requestedByActorType: "user", requestedByActorId: t.owner,
      payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    if (where === "turn") {
      await expect.poll(() => t.heard(WORDS), { timeout: 60_000 }).toBe(1);
      t.crashPi();
    }
    await t.drain();
    if (where === "opening") {
      expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: CRASHED });
      expect(await t.heard(WORDS), "no turn began").toBe(0);
      expect((await open()).map(hold => hold.evidence.crashTaskStatus)).toEqual(["blocked"]);
      if (!marked) {
        const runId = (await t.runs())[1]!.id;
        await t.db.update(issueRecoveryActions).set({ cause: "native_continuation_requires_reconciliation", nextAction: "The run stopped before it finished.",
          evidence: { runId, originalFailureCode: CRASHED } }).where(and(eq(issueRecoveryActions.sourceIssueId, t.issueId), eq(issueRecoveryActions.cause, CRASHED)));
      }
    } else await pass();
    return { first: first!, failed: (await t.runs())[1]!, others };
  }
  /** What a failure of this kind records. The stand-ins can't bring about each of them. */
  const recordAs = (runId: string, errorCode: string) => t.db.update(heartbeatRuns).set({ errorCode }).where(eq(heartbeatRuns.id, runId));
  /** The server has done what it does by itself while an awaited task is open: the failure's record is its own, and it waits. */
  async function kept() {
    const waits = (holds: Awaited<ReturnType<typeof open>>) => holds.length > 0
      && holds.every(hold => (hold.evidence.freshContinuationCheck as { kind?: string } | undefined)?.kind === "dependency_wait");
    for (let minutes = 0; minutes < 35 || !waits(await open()); minutes += 5) await pass(minutes);
    expect((await open()).map(hold => hold.ownerType)).toEqual(["system"]);
    expect(await task()).toMatchObject({ status: "blocked" });
    expect(await t.runs(), "nothing starts while an awaited task is open").toHaveLength(2);
  }
  /** A server before this one has closed the record, as it did after its first look. */
  async function closed() {
    await kept();
    await t.db.update(issueRecoveryActions).set({ status: "resolved", outcome: "blocked", ownerType: "board", resolvedAt: new Date(),
      resolutionNote: "Workspace repair required. Verify safe staging or repair before continuing." }).where(eq(issueRecoveryActions.sourceIssueId, t.issueId));
  }
  /** The server tries to save the files for half an hour. That time is over here. */
  async function savingEnds() {
    const saving = async () => (await t.holds()).filter(hold => !["complete", "exhausted"].includes((hold.evidence.systemRecovery as { state?: string } | undefined)?.state ?? "exhausted"));
    for (await pass(); (await saving()).length; await pass()) for (const hold of await saving()) {
      const recovery = hold.evidence.systemRecovery as { attempts: number };
      if (recovery.attempts) await t.db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence,
        systemRecovery: { ...recovery, nextAttemptAt: Date.now() - 1_000, deadlineAt: Date.now() - 1_000 } } }).where(eq(issueRecoveryActions.id, hold.id));
    }
    for (const minutes of [31, 65]) await pass(minutes);
    for (const hold of await t.holds()) {
      const check = hold.evidence.freshContinuationCheck as { firstPendingAt?: number } | undefined;
      if (check?.firstPendingAt) await t.db.update(issueRecoveryActions).set({ evidence: { ...hold.evidence,
        freshContinuationCheck: { ...check, firstPendingAt: check.firstPendingAt - 31 * 60_000 } } }).where(eq(issueRecoveryActions.id, hold.id));
    }
  }
  const done = (id: string) => issueService(t.db).update(id, { status: "done" });
  /** Another person closes the awaited task: the wake that the server's route sends then, and the server's own look beside it. */
  async function wake(others: string[]) {
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_blockers_resolved",
      requestedByActorType: "user", requestedByActorId: randomUUID(), idempotencyKey: `issue_blockers_resolved:${randomUUID()}`,
      payload: { issueId: t.issueId, resolvedBlockerIssueId: others.at(-1), blockerIssueIds: others },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_blockers_resolved", source: "issue.blockers_resolved" } });
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
  }
  /** The run after the failed one has come to its end, and it stays the only one. */
  async function oneRun() {
    let run;
    for (let minutes = 0; !(run = (await pass(minutes))[2])?.finishedAt; await new Promise(resolve => setTimeout(resolve, 100))) {
      // While a record is open the server's half hour must not end: the saving can take the machine longer than its clock is moved on.
      if ((await open()).length) minutes = Math.min(minutes + 1, 25);
      else expect(run || (minutes += 5) <= 95, "a run starts").toBeTruthy();
    }
    expect(run.status, run.error ?? "next turn").toBe("succeeded");
    expect((await task()).status).not.toBe("blocked");
    await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
    await pass(65);
    expect(await t.runs(), "one run").toHaveLength(3);
    return run;
  }
  async function changedFileIsThere() {
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.sourceIssueId, t.issueId));
    const { location } = (workspace!.metadata as { remoteWorkspace: { location: { providerLeaseId: string; remoteCwd: string } } }).remoteWorkspace;
    expect(existsSync(join(t.boxes.get(location.providerLeaseId)!.outside(location.remoteCwd), "month.txt"))).toBe(true);
  }
  async function noRun() {
    for (const minutes of [0, 1, 65]) {
      await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
      await pass(minutes);
    }
    expect(await t.runs()).toHaveLength(2);
    expect(await task()).toMatchObject({ status: "blocked" });
  }

  boxIt.each([
    [CRASHED, "kept", kept], [CRASHED, "closed by an older server", closed],
    [INTERACTION_DELIVERY_DENIED, "kept", kept], [INTERACTION_DELIVERY_DENIED, "closed by an older server", closed],
  ] as const)("one run starts when the last of two awaited tasks is done: %s, its record %s", async (code, _, look) => {
    const { failed, others } = await crash("opening", 2);
    await recordAs(failed.id, code);
    await look();
    await done(others[0]!);
    await noRun();
    await done(others[1]!);
    await wake(others);
    await oneRun();
    expect(await t.heard(WORDS)).toBe(1);
  }, 300_000);

  boxIt("the message is answered at once after a crash in the opening, and one more run starts when the awaited tasks are done", async () => {
    const { others } = await crash("opening", 2, true);
    await expect.poll(async () => (await pass(1))[2]?.status, { timeout: 60_000 }).toBe("succeeded");
    expect(await t.heard(WORDS), "answered while the awaited tasks are open").toBe(1);
    expect(await task(), "and the task still waits").toMatchObject({ status: "blocked", checkoutRunId: null });
    await done(others[0]!);
    for (const minutes of [0, 1, 65]) {
      await t.heartbeat.reconcileResolvedDependencyWakes({ companyId: t.companyId });
      await pass(minutes);
    }
    expect(await t.runs(), "the answer comes once").toHaveLength(3);
    await done(others[1]!);
    await wake(others);
    await expect.poll(async () => (await pass(1))[3]?.status, { timeout: 60_000 }).toBe("succeeded");
    expect((await task()).status).not.toBe("blocked");
    await pass(65);
    expect(await t.runs(), "one run for the awaited tasks").toHaveLength(4);
  }, 300_000);

  boxIt("a person is asked when one of the awaited tasks is cancelled", async () => {
    const { failed, others } = await crash("opening", 2);
    await recordAs(failed.id, CRASHED);
    await kept();
    await issueService(t.db).update(others[0]!, { status: "cancelled" });
    await pass(31);
    expect((await open()).map(hold => hold.ownerType)).toEqual(["board"]);
    await noRun();
  }, 300_000);

  boxIt.each([
    ["Pi crashed in the opening", "opening", false], ["Pi crashed in the turn", "turn", false],
    ["Pi crashed in the turn, and after half an hour the server left it to a person", "turn", true],
  ] as const)("one run starts when the awaited task is done while the server still saves the files: %s", async (_, where, late) => {
    const { failed, others } = await crash(where);
    await recordAs(failed.id, CRASHED);
    expect(await open(), "the server isn't done with the failed run").not.toEqual([]);
    await done(others[0]!);
    await wake(others);
    if (late) {
      await handOffAgedNativeTerminalHolds(t.db, new Date(Date.now() + 31 * 60_000));
      expect((await open()).map(hold => hold.ownerType)).toContain("board");
    }
    await oneRun();
    if (where === "opening") expect(await t.heard(WORDS)).toBe(1);
    else await changedFileIsThere();
  }, 300_000);

  boxIt("the run finds the file that the crashed turn had changed", async () => {
    const { failed, others } = await crash("turn");
    await recordAs(failed.id, CRASHED);
    await kept();
    await done(others[0]!);
    await wake(others);
    await oneRun();
    await changedFileIsThere();
  }, 300_000);

  boxIt("the agent is told when the sandbox with the crashed turn's files is gone", async () => {
    const { failed, others } = await crash("turn");
    await recordAs(failed.id, CRASHED);
    // The provider says that this sandbox no longer exists.
    t.provider.resume = () => "expired";
    await savingEnds();
    await done(others[0]!);
    await wake(others);
    await oneRun();
    expect((await t.turns()).at(-1)!.text).toContain("unsaved file changes could not be verified");
  }, 300_000);

  boxIt("an open record of the failure that waits for a person keeps the task", async () => {
    const { failed, others } = await crash("opening");
    await closed();
    await t.db.insert(issueRecoveryActions).values({ companyId: t.companyId, sourceIssueId: t.issueId, kind: "active_run_watchdog", ownerType: "user", ownerUserId: t.owner,
      cause: "native_continuation_requires_reconciliation", fingerprint: `open:${failed.id}`, status: "active", returnOwnerAgentId: t.agentId,
      nextAction: "Look at it.", evidence: { runId: failed.id } });
    await done(others[0]!);
    await wake(others);
    await noRun();
  }, 300_000);

  boxIt.each(["before", "after"])("a person's Blocked keeps the task, said %s the awaited task is done", async when => {
    const { others } = await crash("opening");
    await kept();
    if (when === "before") await say({ status: "blocked" });
    await done(others[0]!);
    if (when === "after") await say({ status: "blocked" });
    await wake(others);
    await noRun();
  }, 300_000);
});
