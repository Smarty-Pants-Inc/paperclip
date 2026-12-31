// Fork: a person's or an agent's comment starts a run on a blocked task too. When another server holds the conversation warm,
// that run waits for it, and it has to stay let in while it waits: it was refused at every re-check because the task is
// blocked, although the other server had handed the conversation over, and ended after ten minutes without a turn. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
import { randomUUID } from "node:crypto";
import { appendFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect } from "vitest";
import { agents, environmentLeases, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds,
  nativeHarnessBackups, nativeRunFinalizations, nativeRunResults, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Can you look at April as well?";

describeEmbeddedPostgres("a comment on a blocked task whose conversation another server holds", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  beforeEach(async () => {
    if (!boxSupported) return;
    t = await refusingSandboxTask(fixture);
    // Servers that overlap hear each other as in a deployment.
    const coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  });
  afterEach(async () => { await stopSignals?.(); await t?.close(); });

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits(status: "in_progress" | "blocked", dependency: boolean, refused?: "saved" | "missing" | "stale") {
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    let savedId: string | undefined;
    if (refused) {
      const stamp = async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first!.id)))
        .find(lease => lease.metadata?.nativeHarnessBackup)?.metadata?.nativeHarnessBackup as { completedAt: string } | undefined;
      await expect.poll(stamp, { timeout: 15_000 }).toBeDefined();
      const finishedAt = new Date();
      expect(Date.parse((await stamp())!.completedAt)).toBeLessThan(finishedAt.getTime());
      await t.db.update(heartbeatRuns).set({ finishedAt }).where(eq(heartbeatRuns.id, first!.id));
      // A stale expiry without a holder: the exception for a released turn still refuses this save once the task moves.
      const [owner] = await t.db.update(nativeRunFinalizations).set({ phase: "retryable_failure", failureCode: "completion_evidence_incomplete",
        leaseExpiresAt: new Date(0), nextAttemptAt: new Date(Date.now() + 600_000), failureDetail: { outstanding: "evidence" } })
        .where(eq(nativeRunFinalizations.runId, first!.id)).returning();
      expect(owner).toMatchObject({ controllerPid: other.child.pid, leaseOwner: null, recoveryState: null,
        resultId: expect.any(String), controllerBootId: expect.any(String) });
      expect(await t.db.select().from(nativeRunResults).where(eq(nativeRunResults.id, owner!.resultId!))).toMatchObject([{ schemaStatus: "accepted" }]);
      const backups = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id));
      expect(backups).toMatchObject([{ status: "current" }]);
      expect([...t.boxes.values()].map(box => box.runners()), "the save was made while warm").toEqual([1]);
      savedId = backups[0]!.id;
      if (refused === "missing") await t.db.update(nativeHarnessBackups).set({ status: "superseded" }).where(eq(nativeHarnessBackups.runId, first!.id));
      if (refused === "stale") {
        // A last write to the transcript need not send another event to the server.
        const root = [...t.boxes.values()][0]!.outside("/box");
        const history = (await readdir(root, { recursive: true })).filter(name => name.endsWith("pi-sessions/model/session.jsonl"));
        expect(history).toHaveLength(1);
        await appendFile(join(root, history[0]!), '{"type":"message","message":{"role":"assistant","content":"Late reply"}}\n');
      }
    }
    if (dependency) {
      const blocker = randomUUID();
      await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
      await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    }
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: WORDS }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
    await t.drain();
    const second = (await t.runs())[1]!;
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    const owner = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!;
    expect(second, second.error ?? "the comment was admitted").toMatchObject({ status: "running", nativeSessionId: first!.nativeSessionId });
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({
      waitingForOwner: { runId: first!.id, controllerBootId: (await owner()).controllerBootId } });
    expect(await t.heard(WORDS)).toBe(0);
    if (refused === "missing" || refused === "stale") {
      await expect.poll(async () => (await t.db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents)
        .where(sql`${heartbeatRunEvents.runId} = ${first!.id} and ${heartbeatRunEvents.eventType} = 'native.warm_session_close_failed'`))[0]?.payload,
        { timeout: 15_000 })
        .toMatchObject({ failureCode: "native_harness_storage_owner_superseded" });
      expect((await owner()).failureDetail).not.toHaveProperty("warmSessionClosed");
    } else {
      await expect.poll(async () => (await owner()).failureDetail, { timeout: refused ? 15_000 : 30_000, interval: 250 })
        .toMatchObject({ warmSessionClosed: { controllerBootId: (await owner()).controllerBootId } });
    }
    if (refused) {
      expect(await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id)),
        "the close did not make another save").toMatchObject([{ id: savedId, status: refused === "missing" ? "superseded" : "current" }]);
      expect([...t.boxes.values()].map(box => box.runners()), "the old Runner has exited").toEqual([0]);
    }
    return { comment: comment!, first: first!, second, claim, owner };
  }

  async function recheck(second: typeof heartbeatRuns.$inferSelect, answers = false) {
    const due = new Date(Date.now() - 1_000);
    const [waiting] = await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: due })
      .where(sql`${nativeRunFinalizations.runId} = ${second.id} and ${nativeRunFinalizations.phase} = 'retryable_failure'`)
      .returning({ runId: nativeRunFinalizations.runId });
    if (waiting) {
      // Reap only this wait, not earlier cases whose boxes have been removed. Drain cancels unfired timers.
      t.heartbeat.scheduleNativeSessionResumeDispatch(second.id, due);
      await expect.poll(async () => (await t.db.select({ next: nativeRunFinalizations.nextAttemptAt }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, second.id)))[0]!.next, { timeout: 15_000 }).not.toEqual(due);
    }
    // The other server's news may have started it already; the claim that lost is tried again after five seconds. Draining would cancel that timer.
    if (answers) await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 60_000, interval: 250 }).not.toBe("running");
    await t.heartbeat.drainActiveRunExecutions();
  }

  boxIt.each(["saved", "missing", "stale"] as const)("the other server loses storage ownership at close; the turn's current save is %s", async saved => {
    const { first, second, owner, claim } = await commentWaits("in_progress", false, saved);
    expect(await owner()).toMatchObject({ phase: "retryable_failure", failureCode: "completion_evidence_incomplete",
      leaseOwner: null, leaseExpiresAt: new Date(0), failureDetail: { outstanding: "evidence" } });
    await recheck(second, saved === "saved");
    if (saved !== "saved") {
      expect((await t.runs())[1]).toMatchObject({ id: second.id, status: "running" });
      expect((await owner()).failureDetail).not.toHaveProperty("warmSessionClosed");
      expect((await claim()).failureDetail).toMatchObject({ waitingForOwner: { runId: first.id } });
      expect(await t.heard(WORDS)).toBe(0);
      return;
    }
    expect((await t.runs())[1]).toMatchObject({ id: second.id, status: "succeeded", nativeSessionId: first.nativeSessionId });
    const [opened, resumed] = await t.opens();
    expect(resumed).toEqual({ event: "resume", thread: opened!.thread });
    expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
    expect(await t.heard(WORDS)).toBe(1);
  }, 200_000);

  boxIt.each(["nothing", "item.completed", "tool.execution.completed", "turn.submitted", "pending upload"] as const)(
    "between the saved turn and the end of its run: %s", async eventType => {
      const other = await t.otherServer();
      const [first] = await t.wake();
      expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
      // A sweep leaves no mark. The other server has the saved session and the journal of the suspension.
      expect(await closeWarmNativeSessionsForEnvironment({ environmentId: t.environmentId, reason: "idle expiry" }))
        .toMatchObject({ closed: 1, failed: 0 });
      const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id));
      expect(owner!.failureDetail?.warmSessionClosed).toBeUndefined();
      const [lease] = await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, first!.id));
      const stamp = lease!.metadata!.nativeHarnessBackup as { completedAt: string; manifestSha256: string };
      const savedAt = new Date(stamp.completedAt);
      const copies = await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.runId, first!.id));
      expect(copies.filter(row => row.status === "current")).toMatchObject([{ manifestSha256: stamp.manifestSha256 }]);
      expect([...t.boxes.values()].map(box => box.runners())).toEqual([0]);
      const finishedAt = new Date();
      expect(savedAt.getTime()).toBeLessThan(finishedAt.getTime());
      await t.db.update(heartbeatRuns).set({ finishedAt }).where(eq(heartbeatRuns.id, first!.id));
      if (eventType === "pending upload" || eventType === "nothing") {
        const current = copies.find(row => row.status === "current")!;
        await t.db.insert(nativeHarnessBackups).values({ companyId: t.companyId, issueId: t.issueId, runId: first!.id,
          scopeDigest: current.scopeDigest, manifestSha256: current.manifestSha256, status: "pending", reference: {},
          // An upload that failed before the good copy was made stays pending for good. It holds nobody up.
          ...(eventType === "nothing" ? { createdAt: new Date(current.createdAt.getTime() - 60_000) } : {}) });
      } else await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, runId: first!.id, agentId: t.agentId,
        seq: 1_000_000, eventType, createdAt: eventType === "turn.submitted" ? savedAt : finishedAt,
        sourceInstanceId: first!.runnerInstanceId, sourceEventId: randomUUID(), sourceSeq: 1_000_000,
        payload: eventType === "item.completed" ? { prpEvent: { payload: { kind: "steering_acknowledgement" } } } : {} });
      await t.say(WORDS, {}, other.wakeup);
      const [, second] = await t.runs();
      const [claim] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second!.id));
      if (eventType !== "nothing") {
        expect(second).toMatchObject({ status: "running", nativeSessionId: first!.nativeSessionId });
        expect(claim!.failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
        expect(await t.heard(WORDS)).toBe(0);
        return;
      }
      expect(claim!.failureDetail?.waitingForOwner, "no hand-over needed after the sweep").toBeUndefined();
      expect(second, second!.error ?? "the first start after the sweep").toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
      const [opened, resumed] = await t.opens();
      expect(resumed).toEqual({ event: "resume", thread: opened!.thread });
      expect((await t.turns()).map(turn => turn.before)).toEqual([0, 1]);
      expect(await t.heard(WORDS)).toBe(1);
    }, 200_000);

  boxIt.each([["in progress", "in_progress", false], ["blocked by another task", "blocked", true]] as const)(
    "is answered in the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency) => {
    const { second } = await commentWaits(status, dependency);
    // The server's own re-check, as often as the wait is due. The bound of the wait is ten minutes away.
    for (const end = Date.now() + 45_000; Date.now() < end && (await t.runs())[1]!.status === "running";) {
      await recheck(second);
      await new Promise(resolve => setTimeout(resolve, 250));
    }
    const opens = await t.opens();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    // An answer on a blocked task checks nothing out: the task still waits for the other one.
    if (dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  boxIt("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused", async () => {
    const { comment, second, claim } = await commentWaits("blocked", true);
    const due = (db: Db) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    await branch(async db => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task is done").toEqual([]);
    });
    await branch(async db => {
      await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task has another assignee").toEqual([]);
    });
    await branch(async db => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "issue_assigned" } }).where(eq(heartbeatRuns.id, second.id));
      expect(await due(db), "no comment started it").toEqual([]);
    });
    // Let in and yet refused, because the agent or the task is paused: it waits, and it ends at the bound of its wait, with
    // the task's lock given back and the comment handed back to the task.
    const paused: Record<string, (db: Db) => Promise<unknown>> = {
      agent: db => db.update(agents).set({ status: "paused" }).where(eq(agents.id, t.agentId)),
      task: db => db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" }),
    };
    for (const [what, pause] of Object.entries(paused)) await branch(async db => {
      await pause(db);
      const look = async (minutes: number) => {
        expect(await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + minutes * 60_000),
          deferIneligible: false, onError: error => { throw error; } })).toEqual([]);
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
        return { status: run!.status, errorCode: run!.errorCode, heldByRun: issue!.executionRunId, task: issue!.status };
      };
      expect(await look(5), what).toEqual({ status: "running", errorCode: null, heldByRun: second.id, task: "blocked" });
      expect(await look(11), what).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null, task: "blocked" });
    });
    const [taken] = await due(t.db);
    expect(taken).toMatchObject({ runId: second.id });
    const held = await claim();
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner!, attempt: held.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe("resume_preparation_failed");
    expect(await due(t.db), "the same run is taken once more").toMatchObject([{ runId: second.id }]);
  }, 200_000);
});
