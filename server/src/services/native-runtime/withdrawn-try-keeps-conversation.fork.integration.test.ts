// Fork: starts fall while the sandbox provider is away, and the server plans the next try. Before that begins a new comment withdraws it.
// Or a start is turned away because another task has to be done first. Neither ever began, so the saved conversation goes on. The cases
// where the records don't allow that keep the path they had before. Real queue, worker, routes, PostgreSQL, executor and Runner; only the
// provider (at its plug-in's RPC edge) and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { readdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterEach, expect } from "vitest";
import { environmentAcquireErrorData, JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { agents, agentTaskSessions, authUsers, companyMemberships, heartbeatRuns, issueRecoveryActions, issueRelations, issues, nativeHarnessBackups } from "@paperclipai/db";
import { advanceStoredTimeBesideWork } from "../../__tests__/helpers/advance-stored-time-beside-work.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { errorHandler } from "../../middleware/index.js";
import { issueRoutes } from "../../routes/issues.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createScheduledRetryCancellationRecovery } from "../heartbeat/scheduled-retry-cancellation.js";
import { assignedWorkSweep } from "../recovery/assigned-work-sweep.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";

const MAY = "And May?", JUNE = "And June?", JULY = "And July?";

describeEmbeddedPostgres("a start that never began", () => {
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => {
    if (!t) return;
    // The next case moves the clock of the whole database. This one's task is over by then.
    await t.db.delete(issueRecoveryActions).where(and(eq(issueRecoveryActions.companyId, t.companyId), eq(issueRecoveryActions.sourceIssueId, t.issueId)));
    await t.db.update(issues).set({ status: "cancelled" }).where(eq(issues.companyId, t.companyId));
    await t.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;

  const seen = async () => `${(await t.runs()).map(run => `${run.id.slice(0, 6)} ${run.status} ${run.errorCode ?? "-"} ${run.scheduledRetryReason ?? "-"} of=${run.retryOfRunId?.slice(0, 6)} session=${run.nativeSessionId?.slice(0, 6)} ${run.contextSnapshot?.wakeReason} fresh=${run.contextSnapshot?.forceFreshSession} pin=${!!run.contextSnapshot?.preTurnRetrySession}`).join("\n")}\n${
    (await t.holds()).map(hold => `${hold.cause} ${hold.status} ${hold.outcome} ${hold.resolutionNote}`).join("\n")}\n${JSON.stringify((await t.model()).map(e => [e.event, e.thread.slice(0, 11)]))}`;
  /** The provider's whole service is away, and answers as its edge does. `met`: a start has met it. */
  let met = false;
  function outage(on: boolean) {
    met = false;
    t.provider.before = async () => {
      if (!on) return;
      met = true;
      throw new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR, message: "Boat could not be reached",
        data: environmentAcquireErrorData(Object.assign(new Error("Bad gateway"), { status: 502 })) });
    };
  }
  /** What a person does on the task's page. */
  async function page(person: string, method: "post" | "patch", path: string, body: Record<string, unknown>) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => { req.actor = { type: "board", source: "session", userId: person, companyIds: [t.companyId] } as never; next(); });
    app.use("/api", issueRoutes(t.db, createStorageService(createLocalDiskStorageProvider(join(fixture.current.runtimeRoot, "page"))), { pluginWorkerManager: t.pluginWorkerManager }));
    app.use(errorHandler);
    const answer = await request(app)[method](`/api/issues/${path}`).send(body);
    expect(answer.status, JSON.stringify(answer.body)).toBeLessThan(300);
    return answer.body;
  }
  /** The server also finishes a withdrawal from its record, often before the page that asked for it does. */
  async function write(person: string, body: string) {
    let done = false;
    const worker = createScheduledRetryCancellationRecovery(t.db, t.heartbeat.cancelRun);
    const written = page(person, "post", `${t.issueId}/comments`, { body }).finally(() => { done = true; });
    while (!done) await worker.sweep();
    return written;
  }
  async function colleague() {
    const id = randomUUID();
    await t.db.insert(authUsers).values({ id, name: "Ben", email: `${id}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: id, principalType: "user", status: "active", membershipRole: "admin" });
    return id;
  }
  async function twoTurns() {
    t = await refusingSandboxTask(fixture, { agentFiles: true });
    t.provider.reopenRecordedFolder = true;
    for (const words of ["Check March.", "Check April."]) { await t.say(words); await t.drain(); }
    expect((await t.runs()).map(run => run.status), await seen()).toEqual(["succeeded", "succeeded"]);
    return (await t.runs())[1]!;
  }
  const planned = () => expect.poll(async () => (await t.drain()).at(-1)?.status, { timeout: 60_000 }).toBe("scheduled_retry");
  /** Starts fall one after the other until the server plans the third. */
  async function twoStartsFall(words: string, person = t.owner) {
    outage(true);
    await write(person, words);
    await planned();
    await nextTry();
    await planned();
  }
  async function nextTry() {
    const due = new Date();
    await t.db.update(heartbeatRuns).set({ scheduledRetryAt: due }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, (await t.runs()).at(-1)!.id)));
    await t.heartbeat.promoteDueScheduledRetries(due);
  }
  /** The server's own passes, 30 seconds apart, until the model has heard these words. */
  async function answered(words: string) {
    for (let round = 0; round < 80; round++) {
      await t.drain();
      if (await t.heard(words) && !(await t.runs()).some(run => ["queued", "running"].includes(run.status))) break;
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    const last = (await t.runs()).at(-1)!;
    expect(last.status, await seen()).toBe("succeeded");
    return last;
  }
  const conversations = async () => (await t.model()).filter(e => e.event === "start").length;
  /** How often these words have reached the first conversation. */
  async function reached(words: string) {
    const model = await t.model(), first = model.find(e => e.event === "start")!.thread;
    return model.filter(e => e.event === "turn" && e.thread === first && e.text?.includes(words)).length;
  }
  /** Another task has the agent's only place and waits there for an answer, so a start of this one waits in the queue until this returns. */
  async function whileBusy(work: () => Promise<unknown>) {
    const other = randomUUID(), before = (await t.turns()).length;
    await t.db.insert(issues).values({ id: other, companyId: t.companyId, title: "Check the archive", status: "in_progress", priority: "medium", assigneeAgentId: t.agentId, responsibleUserId: t.owner, createdByUserId: t.owner });
    await t.db.update(agents).set({ runtimeConfig: { heartbeat: { maxConcurrentRuns: 1 } } }).where(and(eq(agents.companyId, t.companyId), eq(agents.id, t.agentId)));
    await t.waitForInput();
    await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId: other }, contextSnapshot: { issueId: other, taskId: other } });
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(before + 1);
    try { await work(); } finally {
      await t.releaseAnswer();
      await t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, t.companyId), eq(issues.id, other)));
    }
  }

  boxIt("goes on in the same conversation after a new comment withdrew the try", async () => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    outage(false);
    await write(t.owner, JUNE);
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect(last.contextSnapshot?.forceFreshSession, "the stored reset survives selection").toBe(true);
    expect(await conversations(), await seen()).toBe(1);
    expect([await t.heard(MAY), await t.heard(JUNE)], "each message once").toEqual([1, 1]);
  }, 300_000);

  boxIt("does not infer who withdrew a try recorded before attribution was saved", async () => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    const retry = (await t.runs()).at(-1)!;
    outage(false);
    await whileBusy(async () => {
      await write(t.owner, JUNE);
      const cancelled = (await t.runs()).find(run => run.id === retry.id)!;
      expect(cancelled.resultJson?.supersededByUserId).toBe(t.owner);
      const { supersededByUserId: _missing, ...legacy } = cancelled.resultJson!;
      await t.db.update(heartbeatRuns).set({ resultJson: legacy })
        .where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, retry.id)));
    });
    expect((await answered(JUNE)).nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect(await reached(JUNE)).toBe(0);
  }, 300_000);

  boxIt("goes on in the same conversation when two outages in a row ended that way", async () => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    // It comes back and goes again before the message has its turn.
    outage(true);
    await write(t.owner, JUNE);
    for (let round = 0; round < 8 && !met; round++) {
      await t.drain();
      await settleUnrecoverableExecutions(t.db, new Date());
      await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    }
    await planned();
    await nextTry();
    await planned();
    outage(false);
    await write(t.owner, JULY);
    const last = await answered(JULY);
    expect(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect(await conversations(), await seen()).toBe(1);
    expect([await t.heard(MAY), await t.heard(JUNE), await t.heard(JULY)], "each message once").toEqual([1, 1, 1]);
  }, 300_000);

  boxIt.each([["the try and its withdrawal", false], ["the try and the saved conversation", true]])("keeps the path it had before when the records differ between %s", async (_where, own) => {
    const good = await twoTurns(), ben = await colleague();
    await twoStartsFall(MAY, own ? ben : t.owner);
    outage(false);
    await write(ben, JUNE);
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect([await t.heard(MAY), await t.heard(JUNE), await reached(JUNE)], await seen()).toEqual([1, 1, 0]);
  }, 300_000);

  boxIt("keeps the path it had before when the records differ within the saved conversation", async () => {
    const good = await twoTurns(), ben = await colleague();
    await write(ben, MAY);
    expect((await answered(MAY)).nativeSessionId, await seen()).toBe(good.nativeSessionId);
    await twoStartsFall(JUNE, ben);
    outage(false);
    await write(ben, JULY);
    const last = await answered(JULY);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect([await t.heard(JUNE), await t.heard(JULY)], "each message once").toEqual([1, 1]);
  }, 300_000);

  boxIt.each([["goes on in the same conversation", "the same record"], ["keeps the path it had before", "a different record"]])("%s when a comment with %s joins the next start", async (_what, which) => {
    const good = await twoTurns(), same = which === "the same record", person = same ? t.owner : await colleague();
    await twoStartsFall(MAY);
    outage(false);
    await whileBusy(async () => { await write(t.owner, JUNE); await write(person, JULY); });
    const last = await answered(JULY);
    expect(last.nativeSessionId === good.nativeSessionId, await seen()).toBe(same);
    expect(await reached(JULY), await seen()).toBe(same ? 1 : 0);
  }, 300_000);

  /** Holds the next start where it asks the provider for its sandbox. `go` lets it on. */
  function heldStart() {
    let go = () => {}, atWork = false;
    const wait = new Promise<void>(resolve => { go = resolve; }), before = t.provider.before!;
    t.provider.before = async (method, lease) => { atWork = true; await wait; return before(method, lease); };
    return { go: () => go(), begun: () => expect.poll(async () => { await t.heartbeat.resumeQueuedRuns(); return atWork; }, { timeout: 60_000 }).toBe(true) };
  }

  boxIt("keeps the path it had before when a comment with a different record came while a start fell", async () => {
    const good = await twoTurns(), ben = await colleague();
    outage(true);
    await write(t.owner, MAY);
    await planned();
    const second = heldStart();
    await nextTry();
    await second.begun();
    await write(ben, JUNE);
    second.go();
    await planned();
    outage(false);
    await write(t.owner, JULY);
    const last = await answered(JULY);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect(await reached(JUNE), await seen()).toBe(0);
  }, 300_000);

  boxIt("leaves a comment that comes after the next start was claimed to a start of its own", async () => {
    const good = await twoTurns(), ben = await colleague();
    await twoStartsFall(MAY);
    outage(false);
    const next = heldStart();
    await write(t.owner, JUNE);
    // The withdrawal still leaves a hold. Let the normal recovery workers
    // settle and deliver it before waiting for the provider call.
    await settleUnrecoverableExecutions(t.db, new Date());
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
    await next.begun();
    const { id } = (await t.runs()).at(-1)!;
    await write(ben, JULY);
    next.go();
    const last = await answered(JULY);
    expect((await t.runs()).find(run => run.id === id), await seen()).toMatchObject({ status: "succeeded", responsibleUserId: t.owner, nativeSessionId: good.nativeSessionId });
    // The third turn is that start's own.
    expect((await t.turns())[2]!.text, await seen()).not.toContain(JULY);
    expect([last.id === id, last.responsibleUserId, await t.heard(JULY)], await seen()).toEqual([false, ben, 1]);
  }, 300_000);

  boxIt.each(["before", "after"])("begins a new conversation when one was asked for %s the outage", async when => {
    const good = await twoTurns();
    const anew = () => t.heartbeat.resetRuntimeSession(t.agentId, { taskKey: t.issueId });
    if (when === "before") await anew();
    await twoStartsFall(MAY);
    outage(false);
    if (when === "after") await anew();
    await write(t.owner, JUNE);
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect(await conversations(), await seen()).toBe(2);
  }, 300_000);

  boxIt("begins a new conversation when one of the starts may have reached the model", async () => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    // The first of them has a sign of a turn.
    const [first] = (await t.runs()).filter(run => run.status === "failed");
    await t.db.update(heartbeatRuns).set({ resultJson: { ...first!.resultJson, firstTurnDispatchCommitted: true,
      executionRecovery: { kind: "bootstrap", providerWorkStarted: true } } }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, first!.id)));
    outage(false);
    await write(t.owner, JUNE);
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
  }, 300_000);

  boxIt.each(["is forgotten", "can't be opened any more"])("answers in a new conversation when the saved one %s", async how => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    if (how === "is forgotten") {
      await t.db.delete(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, t.companyId), eq(agentTaskSessions.taskKey, t.issueId)));
    } else {
      // Its sandbox is destroyed, and every copy is damaged: the store's and this server's own.
      for (const [id, box] of [...t.boxes]) { t.boxes.delete(id); await box.stop(); }
      const names = (await readdir(t.controller, { recursive: true })).filter(name => name.includes("failover-backups") && name.endsWith("runner-state.json"));
      expect(names.length).toBeGreaterThan(0);
      for (const name of names) await writeFile(join(t.controller, name), "{}");
      for (const { reference } of await t.db.select().from(nativeHarnessBackups).where(and(eq(nativeHarnessBackups.companyId, t.companyId), eq(nativeHarnessBackups.issueId, t.issueId)))) {
        const object = `${process.env.PAPERCLIP_STORAGE_S3_ENDPOINT}/${process.env.PAPERCLIP_STORAGE_S3_BUCKET}/${(reference as { objectKey: string }).objectKey}`;
        expect((await fetch(object, { method: "PUT", body: "damaged" })).ok).toBe(true);
      }
    }
    outage(false);
    await write(t.owner, JUNE);
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect(await conversations(), await seen()).toBe(2);
  }, 300_000);

  /** Another task that has to be done first. */
  async function blocked() {
    const id = randomUUID();
    await t.db.insert(issues).values({ id, companyId: t.companyId, title: "Close February", status: "todo", priority: "medium", createdByUserId: t.owner });
    await t.db.insert(issueRelations).values({ companyId: t.companyId, issueId: id, relatedIssueId: t.issueId, type: "blocks" });
    return () => t.db.update(issues).set({ status: "done", completedAt: new Date() }).where(and(eq(issues.companyId, t.companyId), eq(issues.id, id)));
  }
  /** The server's own looks at the task, 30 seconds apart, until its last run has ended well. */
  async function takenUpAgain() {
    for (let round = 0; round < 80 && (await t.runs()).at(-1)!.status !== "succeeded"; round++) {
      await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
      await advanceStoredTimeBesideWork(t.db, 30_000);
    }
    const last = (await t.runs()).at(-1)!;
    expect(last.status, await seen()).toBe("succeeded");
    return last;
  }

  async function turnThreeAway(good: Awaited<ReturnType<typeof twoTurns>>, owner: string) {
    await t.db.update(issues).set({ status: "todo", completedAt: null }).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    await t.db.update(issues).set({ responsibleUserId: owner }).where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    let done = async (): Promise<unknown> => undefined;
    await whileBusy(async () => {
      await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_continuation_needed",
        payload: { issueId: t.issueId, mutation: "assigned_work_invariant" }, requestedByActorType: "system", requestedByActorId: null,
        contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeReason: "issue_continuation_needed", source: "issue.assigned_work_invariant", previousRunId: good.id } });
      done = await blocked();
    });
    await t.drain();
    expect((await t.runs()).at(-1)).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked", startedAt: null });
    // The server's own next tries are turned away as well.
    const turnedAway = async () => (await t.runs()).filter(run => run.errorCode === "issue_dependencies_blocked").length;
    for (let round = 0; round < 10 && await turnedAway() < 3; round++) {
      await t.heartbeat.reconcileStrandedAssignedIssues();
      await advanceStoredTimeBesideWork(t.db, 60_000);
      await t.heartbeat.promoteDueScheduledRetries(new Date());
      await t.drain();
    }
    expect(await turnedAway(), await seen()).toBe(3);
    expect((await t.runs()).at(-1)!.responsibleUserId, await seen()).toBe(owner);
    await done();
  }

  boxIt.each([
    ["goes on in the same conversation", "ended well"],
    ["begins a new conversation", "was cut off"],
    ["begins a new conversation", "was created first but cut off last"],
    ["keeps the path it had before", "has a different record"],
  ])("%s after starts that a blocker turned away, when the turn before them %s", async (_what, before) => {
    const good = await twoTurns();
    if (before?.includes("cut off")) {
      // A turn can start last even though it entered the queue first.
      const first = (await t.runs())[0]!;
      await t.db.update(heartbeatRuns).set({ status: "failed", errorCode: "process_lost", error: "The server lost the run",
        ...(before.includes("created first") ? { createdAt: new Date(first.createdAt.getTime() - 1_000) } : {}),
      }).where(and(eq(heartbeatRuns.companyId, t.companyId), eq(heartbeatRuns.id, good.id)));
    }
    await turnThreeAway(good, before === "has a different record" ? await colleague() : t.owner);
    const last = await takenUpAgain();
    if (before === "ended well") expect(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    else expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
  }, 300_000);

  const plain = (person: string, body: string) =>
    page(person, "post", `${t.issueId}/comments`, { body, clientRequestId: randomUUID() });

  // The replacement need not carry a retry link. Observe the actual threads,
  // not just which person the server recorded on the eventual run.
  boxIt.each([
    ["a message waiting during the failure", true],
    ["a message waiting during the failure", false],
    ["a scheduled check", true],
    ["a scheduled check", false],
    ["an open blocker", false],
  ] as const)("after a withdrawal with %s, the next message joins before claim (same person: %s)", async (path, same) => {
    const good = await twoTurns(), person = same ? t.owner : await colleague();
    const waiting = path === "a message waiting during the failure";
    if (waiting) {
      outage(true);
      await plain(t.owner, MAY);
      await planned();
      const second = heldStart();
      await nextTry();
      await second.begun();
      try { await plain(t.owner, JUNE); } finally { second.go(); }
      await planned();
    } else await twoStartsFall(MAY);
    if (path === "a scheduled check") await t.db.update(issues).set({ monitorNextCheckAt: new Date(Date.now() + 3 * 86_400_000) })
      .where(and(eq(issues.companyId, t.companyId), eq(issues.id, t.issueId)));
    const unblock = path === "an open blocker" ? await blocked() : undefined;
    const retry = (await t.runs()).at(-1)!;
    outage(false);
    const message = waiting ? "And August?" : JULY;
    await whileBusy(async () => {
      await plain(t.owner, waiting ? JULY : JUNE);
      await plain(person, message);
      expect((await t.runs()).find(run => run.id === retry.id)).toMatchObject({
        status: "cancelled", errorCode: "scheduled_retry_superseded", startedAt: null,
      });
    });
    const last = await answered(message);
    expect(last.nativeSessionId === good.nativeSessionId, await seen()).toBe(same);
    expect(await t.heard(message), await seen()).toBeGreaterThan(0);
    expect((await reached(message)) > 0, await seen()).toBe(same);
    await unblock?.();
  }, 300_000);

  boxIt.each(["a withdrawal", "three blocked starts", "no withdrawal"])(
    "checks a message that joins a later queued retry after %s", async path => {
      const good = await twoTurns(), ben = await colleague();
      if (path === "three blocked starts") await turnThreeAway(good, t.owner);
      else await twoStartsFall(MAY);
      if (path !== "no withdrawal") {
        outage(true);
        if (path === "a withdrawal") await plain(t.owner, JUNE);
        for (let round = 0; round < 80 && (await t.runs()).at(-1)!.status !== "scheduled_retry"; round++) {
          await t.heartbeat.checkAssignedWorkInvariant({ companyId: t.companyId, issueId: t.issueId });
          await settleUnrecoverableExecutions(t.db, new Date());
          await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
          await t.heartbeat.reconcileStrandedAssignedIssues();
          await t.heartbeat.resumeDeferredExecutionReceipts({ companyId: t.companyId });
          await t.heartbeat.promoteDueScheduledRetries(new Date());
          await t.drain();
          await advanceStoredTimeBesideWork(t.db, 30_000);
        }
        expect((await t.runs()).at(-1)?.status, await seen()).toBe("scheduled_retry");
      }
      outage(false);
      await nextTry();
      expect((await t.runs()).at(-1)?.status, await seen()).toBe("queued");
      await plain(ben, JULY);
      await answered(JULY);
      expect(await t.heard(JULY), await seen()).toBeGreaterThan(0);
      expect((await reached(JULY)) > 0, await seen()).toBe(path === "no withdrawal");
    }, 300_000);

  boxIt("goes on in the same conversation when a blocker turned the try away after two starts fell", async () => {
    const good = await twoTurns();
    await twoStartsFall(MAY);
    const done = await blocked();
    outage(false);
    await nextTry();
    await t.drain();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked", startedAt: null });
    await done();
    const last = await takenUpAgain();
    expect(last.nativeSessionId, await seen()).toBe(good.nativeSessionId);
    expect(await conversations(), await seen()).toBe(1);
    expect(await t.heard(MAY), "the message once").toBe(1);
  }, 300_000);

  boxIt("keeps the path it had before when a comment with a different record joins the start after a blocker", async () => {
    const good = await twoTurns(), ben = await colleague();
    await twoStartsFall(MAY);
    const done = await blocked();
    outage(false);
    await nextTry();
    await t.drain();
    expect((await t.runs()).at(-1), await seen()).toMatchObject({ status: "cancelled", errorCode: "issue_dependencies_blocked", startedAt: null });
    await whileBusy(async () => {
      await done();
      // Follow the sweep's settling and automatic-retry deadlines only.
      // Moving all stored dates would expire the worker and competing lease.
      let at = new Date();
      const sweep = assignedWorkSweep(t.db, { enqueueWakeup: t.heartbeat.wakeup, now: () => at });
      const scope = { companyId: t.companyId, issueId: t.issueId };
      let check = await sweep.checkIssue(scope);
      while (check?.retryAt && (check.outcome === "settling" || check.outcome === "deferred_rate_limit")) {
        expect(check.retryAt.getTime()).toBeGreaterThan(at.getTime());
        at = check.retryAt;
        check = await sweep.checkIssue(scope);
      }
      expect(check?.outcome, await seen()).toBe("repaired");
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      const replacement = (await t.runs()).find(run => run.contextSnapshot?.issueId === t.issueId && run.status === "queued");
      expect(replacement, await seen()).toMatchObject({ startedAt: null, contextSnapshot: { forceFreshSession: true } });
      await plain(ben, JUNE);
    });
    const last = await answered(JUNE);
    expect(last.nativeSessionId, await seen()).not.toBe(good.nativeSessionId);
    expect(await reached(JUNE), await seen()).toBe(0);
  }, 300_000);
});
