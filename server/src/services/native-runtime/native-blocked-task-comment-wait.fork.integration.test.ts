// Fork: a person's or an agent's comment starts a run on a blocked task too. When another server holds the conversation warm,
// that run waits for it, and it has to stay let in while it waits: it was refused at every re-check because the task is
// blocked, although the other server had handed the conversation over, and ended after ten minutes without a turn. Real queue,
// worker, PostgreSQL, executor and Runner; the other server is a process of its own. Only the provider is a stand-in.
// The same holds for a task that waits for another one and still says "in progress", "todo" or "in review".
import { randomUUID } from "node:crypto";
import { appendFile, readdir } from "node:fs/promises";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterEach, beforeEach, expect, vi } from "vitest";
import { agents, heartbeatRuns, issueComments, issueRelations, issues, issueTreeHolds, nativeRunFinalizations, type Db, agentWakeupRequests, environmentLeases, heartbeatRunEvents, nativeHarnessBackups, nativeRunResults } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { issueService } from "../issues.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { requestedRunCancellation } from "../run-cancellation.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

const WORDS = "Can you look at April as well?";
type Status = "todo" | "in_progress" | "in_review" | "blocked";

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
  const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  afterEach(async () => { vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcessWork); await stopSignals?.(); await t?.close(); });

  /** Another task that isn't finished, and that this one waits for. */
  async function openBlocker() {
    const blocker = randomUUID();
    await t.db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    return blocker;
  }

  /** One turn on the other server, which keeps the session warm. Then a comment starts a run here, and it waits. */
  async function commentWaits(status: Status, dependency: boolean, refused?: "saved" | "missing" | "stale", colleague = false) {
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
    const blocker = dependency ? await openBlocker() : randomUUID();
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const writer = colleague ? randomUUID() : t.owner;
    if (colleague) await t.db.insert(agents).values({ id: writer, companyId: t.companyId, name: "Colleague", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: WORDS,
      ...(colleague ? { authorType: "agent" as const, authorAgentId: writer } : { authorType: "user" as const, authorUserId: writer }) }).returning();
    await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: colleague ? "agent" : "user", requestedByActorId: writer, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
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
    return { comment: comment!, first: first!, second, claim, owner, blocker };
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

  boxIt.each([["in progress", "in_progress", false, false], ["blocked by another task", "blocked", true, false],
    ["in progress and waits for another task", "in_progress", true, false], ["in progress and waits, an agent wrote", "in_progress", true, true],
    ["todo and waits for another task", "todo", true, false], ["in review and waits for another task", "in_review", true, false]] as const)(
    "is answered in the same conversation once the other server has closed it: the task is %s", async (_how, status, dependency, colleague) => {
    const { second } = await commentWaits(status, dependency, undefined, colleague);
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
    const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
    if (dependency) expect(task).toMatchObject({ status: status === "blocked" ? "blocked" : expect.not.stringMatching("done"), checkoutRunId: null });
  }, 200_000);

  boxIt("starts a run for an answer, too, when it was saved while the turn before still worked and the blocker came meanwhile", async () => {
    // The turn at work takes no message in: the comment is saved, and the end of the turn starts its run.
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    await t.say("Check March.");
    await expect.poll(() => t.heard("Check March."), { timeout: 60_000, interval: 50 }).toBe(1);
    await t.say(WORDS);
    expect(await t.runs(), "the comment is saved behind the turn").toHaveLength(1);
    const blocker = await openBlocker();
    await expect.poll(async () => (await t.drain()).map(run => run.status), { timeout: 60_000, interval: 250 }).toEqual(["succeeded", "succeeded"]);
    expect((await t.runs())[1]!.contextSnapshot).toMatchObject({ dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: [blocker], unresolvedBlockerCount: 1 });
    expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.checkoutRunId).toBeNull();
  }, 200_000);

  boxIt.each([["blocked", ""], ["blocked", "true"], ["in_progress", ""]] as const)("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused: %s, cross-process work: '%s'", async (status, crossProcess) => {
    const { comment, second, claim, blocker } = await commentWaits(status, true);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess); // Every look from here on.
    const due = (db: Db) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(Date.now() + 60_000), deferIneligible: false, onError: error => { throw error; } });
    const rollback = new Error("end of a branch");
    const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
      .catch(error => { if (error !== rollback) throw error; });
    await branch(async db => {
      await db.delete(issueComments).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment is gone").toEqual([]);
    });
    // A deleted comment keeps its row, without its words. The run is refused from then on, and ends at the bound of its wait.
    const deleteComment = (db: Db) => issueService(db).tombstoneComment(comment.id, { actorType: "user", userId: t.owner });
    await branch(async db => {
      await deleteComment(db);
      expect(await due(db), "its author deleted the comment").toEqual([]);
      expect(await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + 11 * 60_000),
        deferIneligible: false, onError: error => { throw error; } })).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status, executionRunId: null });
    });
    await branch(async db => {
      const [later] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: t.owner, body: "And May." }).returning();
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeCommentIds: [later!.id, comment.id] } }).where(eq(heartbeatRuns.id, second.id));
      await deleteComment(db);
      expect(await due(db), "another comment of the same run still stands").toMatchObject([{ runId: second.id }]);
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
    // Two wrote while a turn was at work: one request, asked by the first, with the second one's comment as its latest.
    const join = async (db: Db) => {
      const colleague = randomUUID();
      await db.insert(agents).values({ id: colleague, companyId: t.companyId, name: "Colleague", role: "engineer", status: "active",
        adapterType: "paperclip_runner", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
      const [latest] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "agent", authorAgentId: colleague, body: "And May?" }).returning();
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeCommentIds: [comment.id, latest!.id], wakeCommentId: latest!.id, commentId: latest!.id } })
        .where(eq(heartbeatRuns.id, second.id));
      await db.update(agentWakeupRequests).set({ payload: { issueId: t.issueId, commentId: latest!.id, mutation: "comment" } }).where(eq(agentWakeupRequests.id, second.wakeupRequestId!));
      return latest!.id;
    };
    await branch(async db => {
      await join(db);
      expect(await due(db), "two wrote").toMatchObject([{ runId: second.id }]);
    });
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, await join(db)));
      expect(await due(db), "two wrote, the second took it back").toMatchObject([{ runId: second.id }]);
    });
    await branch(async db => {
      await join(db);
      await db.update(agentWakeupRequests).set({ requestedByActorId: randomUUID() }).where(eq(agentWakeupRequests.id, second.wakeupRequestId!));
      expect(await due(db), "two wrote, and somebody else asked").toEqual([]);
    });
    if (status !== "blocked") {
      const context = (change: Record<string, unknown>) => (db: Db) => db.update(heartbeatRuns)
        .set({ contextSnapshot: { ...second.contextSnapshot, ...change } }).where(eq(heartbeatRuns.id, second.id));
      const refused: Record<string, (db: Db) => Promise<unknown>> = {
        "the comment was taken back": db => db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id)),
        "the blocker came after the comment": context({ dependencyBlockedInteraction: undefined }),
        "the agent's own booked check": context({ wakeReason: "issue_monitor_due", source: "issue.monitor" }),
        "the server's own next start": context({ wakeReason: "issue_continuation_needed", source: "issue.continuation_recovery" }),
        "a stalled blocker": context({ wakeReason: "issue_blocker_stalled" }),
        "a retry, whose wake names no comment": db => db.update(agentWakeupRequests).set({ payload: { issueId: t.issueId } })
          .where(eq(agentWakeupRequests.id, second.wakeupRequestId!)),
        "a person stopped it": db => db.update(heartbeatRuns).set({ resultJson: { ...second.resultJson,
          cancellation: requestedRunCancellation({ cancelledByUserId: t.owner }, "Stop") } }).where(eq(heartbeatRuns.id, second.id)),
        "another run works on the task": async db => {
          const [first] = await t.runs();
          await db.update(issues).set({ checkoutRunId: first!.id }).where(eq(issues.id, t.issueId));
        },
      };
      for (const [what, change] of Object.entries(refused)) await branch(async db => {
        await change(db);
        expect(await due(db), what).toEqual([]);
      });
      await branch(async db => {
        await context({ dependencyBlockedInteraction: undefined })(db);
        await db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
        expect(await due(db), "the blocker is done").toMatchObject([{ runId: second.id }]);
      });
    }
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
      expect(await look(5), what).toEqual({ status: "running", errorCode: null, heldByRun: second.id, task: status });
      expect(await look(11), what).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null, task: status });
    });
    const [taken] = await due(t.db);
    expect(taken).toMatchObject({ runId: second.id });
    const held = await claim();
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner!, attempt: held.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe("resume_preparation_failed");
    // She takes her comment back after the preparation failed. The run holds the words as they were, so it must not go on. It ends at the bound of its
    // wait and gives the task back: what she writes after that isn't held up for longer.
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date(), body: "" }).where(eq(issueComments.id, comment.id));
      const look = async (minutes: number) => {
        expect(await claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here", now: new Date(Date.now() + minutes * 60_000),
          deferIneligible: false, onError: error => { throw error; } }), "taken back after a failed preparation").toEqual([]);
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
        return { status: run!.status, errorCode: run!.errorCode, heldByRun: issue!.executionRunId };
      };
      expect(await look(5)).toEqual({ status: "running", errorCode: null, heldByRun: second.id });
      expect(await look(11)).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null });
    });
    expect(await due(t.db), "the same run is taken once more").toMatchObject([{ runId: second.id }]);
  }, 200_000);
});
