// Fork: Pi crashed while it opened a task's saved conversation. The server's one further start, in the same conversation, is cancelled
// while it still waits in the queue: it opened nothing. Whatever goes on with the task afterwards goes on in that conversation, and
// after a person's Stop nothing goes on by itself. Real queue, PostgreSQL, executor and Runner; the last cases with a sandbox, object
// store and saves as well. Only the sandbox provider and the model are stand-ins.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterEach, expect } from "vitest";
import { agents, issueComments, issues, nativeHarnessBackups, type Db } from "@paperclipai/db";
import { capWakeRoutes } from "../../__tests__/helpers/cap-wake-routes.fork.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { piCrashFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { deliverReconciledExecutions, settleUnrecoverableExecutions } from "../execution-recovery-resolution.js";
import { heartbeatService } from "../heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../heartbeat/run-admission.js";
import { returnStoppedWaitingTaskToTodo } from "../heartbeat/stopped-waiting-task.js";
import { stopQueuedRun } from "../person-stop-before-turn.js";
import { requestTaskRetry } from "../task-retry.js";
import { deliverConversationComments } from "../agent-conversations.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { reconcileRetainedWorkspaces } from "../workspace-recovery.js";
import { closeWarmNativeSessionsForEnvironment } from "./native-session-executor.js";

type Heartbeat = ReturnType<typeof heartbeatService>;
type Task = { db: Db; heartbeat: Heartbeat; companyId: string; agentId: string; issueId: string; owner: string; runs: () => Promise<Run[]> };
type Run = NonNullable<Awaited<ReturnType<Heartbeat["getRun"]>>>;
type By = "a person" | "the server";
const WORDS = "Check April too.";
const live = (run: Run) => ["queued", "running", "scheduled_retry"].includes(run.status);

/** The waiting run ends. A person's Stop takes the steps of the board's own route (routes/agents.ts). */
async function cancel(t: Task, run: Run, by: By) {
  if (by === "the server") return void await t.heartbeat.cancelRun(run.id);
  await stopQueuedRun(t.db, run, { pressedAt: new Date().toISOString(), userId: t.owner });
  const stopped = await t.heartbeat.cancelRun(run.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
  await returnStoppedWaitingTaskToTodo(t.db, stopped!, { userId: t.owner });
}
async function say(t: Task, body: string, from: { agentId: string } | { userId: string } = { userId: t.owner }) {
  const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body,
    ...("agentId" in from ? { authorType: "agent" as const, authorAgentId: from.agentId } : { authorType: "user" as const, authorUserId: from.userId }) }).returning();
  await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
    requestedByActorType: "agentId" in from ? "agent" : "user", requestedByActorId: "agentId" in from ? from.agentId : from.userId,
    payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId,
      wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented", ...(body === "/new" ? { forceFreshSession: true } : {}) } });
}
const retryRun = (t: Task, failedRunId: string) => t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "retry_failed_run",
  failedRunId, requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId: t.issueId, taskId: t.issueId },
  contextSnapshot: { triggeredBy: "board", actorId: t.owner, responsibleUserId: t.owner, forceFreshSession: false } });

describeEmbeddedPostgres("a crash's further start that was cancelled while it waited", () => {
  const task = piCrashFixture();
  const then = {
    "a Retry of the crashed run": (t: Task, crashed: Run) => retryRun(t, crashed.id),
    "a person's message": (t: Task) => say(t, WORDS),
    "another agent's message": async (t: Task) => {
      const [other] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Reviewer", role: "engineer", status: "active",
        adapterType: "process", adapterConfig: {}, runtimeConfig: {}, permissions: {} }).returning();
      await say(t, WORDS, { agentId: other!.id });
    },
    "a person's /new": (t: Task) => say(t, "/new"),
    "nobody does anything": async () => undefined,
  };
  /** The further start waits in the queue. */
  async function waiting() {
    const t = await task();
    await t.settle();
    t.edits.holdClaim = true;
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    const run = (await t.runs())[2]!;
    expect(run).toMatchObject({ status: "queued", retryOfRunId: t.crashed.id, contextSnapshot: { requireSameSession: true } });
    return { t, run };
  }
  async function goesOn(t: Awaited<ReturnType<typeof waiting>>["t"]) {
    t.edits.holdClaim = false;
    for (const minutes of [0, 1, 65]) {
      await settleUnrecoverableExecutions(t.db, new Date(Date.now() + minutes * 60_000));
      await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
      await t.drain();
    }
  }

  realProcessIt.each((["a person", "the server"] as const).flatMap(by => (Object.keys(then) as (keyof typeof then)[]).map(what => [by, what] as const)))(
    "%s cancelled it, then %s", async (by, what) => {
    const { t, run } = await waiting();
    await cancel(t, run, by);
    await then[what](t, t.crashed);
    await goesOn(t);
    const runs = await t.runs(), seen = JSON.stringify(runs.map(r => [r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.nativeSessionId]));
    const quiet = by === "a person" && what === "nobody does anything", anew = what === "a person's /new";
    expect(await t.opens(), seen).toEqual(["thread/start:-", t.resume, ...(quiet ? [] : [anew ? "thread/start:-" : t.resume])]);
    expect(runs, seen).toHaveLength(quiet ? 3 : 4);
    if (quiet) return;
    expect(runs[3], seen).toMatchObject({ status: "succeeded" });
    expect(runs[3]!.nativeSessionId === t.first.nativeSessionId, "the same conversation").toBe(!anew);
  }, 180_000);

  /** Every start that waits is cancelled. */
  async function cancelAll(t: Awaited<ReturnType<typeof waiting>>["t"]) {
    const waits = (await t.runs()).filter(run => run.status === "queued");
    expect(waits.length, "one waits").toBeGreaterThan(0);
    for (const run of waits) await cancel(t, run, "a person");
  }
  async function pauseAndResume(t: Awaited<ReturnType<typeof waiting>>["t"]) {
    await t.db.update(agents).set({ status: "paused", pauseReason: "manual", pausedAt: new Date() }).where(eq(agents.id, t.agentId));
    await t.heartbeat.cancelActiveForAgent(t.agentId);
    await t.db.update(agents).set({ status: "idle", pauseReason: null, pausedAt: null }).where(eq(agents.id, t.agentId));
  }
  // The person's /new is cancelled before any start has carried it out. It stays their word, whichever way it came in.
  const asked = {
    "after the Stop": async () => { const { t, run } = await waiting(); await cancel(t, run, "a person"); await say(t, "/new"); return t; },
    "while the start waits": async () => { const { t } = await waiting(); await say(t, "/new"); return t; },
    "after a Pause": async () => {
      const { t } = await waiting();
      await pauseAndResume(t);
      await say(t, "/new");
      return t;
    },
    "before any further start": async () => { const t = await task(); await t.settle(); t.edits.holdClaim = true; await say(t, "/new"); return t; },
  };
  const goOn = {
    "a message": (t: Awaited<ReturnType<typeof waiting>>["t"]) => say(t, WORDS),
    "a Retry of the crashed run": (t: Awaited<ReturnType<typeof waiting>>["t"]) => retryRun(t, t.crashed.id),
    "the task's Retry": async (t: Awaited<ReturnType<typeof waiting>>["t"]) => {
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(retry.accepted, JSON.stringify(retry)).toBe(true);
      await t.heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    },
  };
  realProcessIt.each([...(Object.keys(asked) as (keyof typeof asked)[]).map(when => [when, "a message"] as const),
    ["after the Stop", "a Retry of the crashed run"], ["after the Stop", "the task's Retry"], ["while the start waits", "the task's Retry"]] as const)(
    "a /new %s is cancelled before it starts, and then %s begins the new conversation", async (when, what) => {
    const t = await asked[when]();
    await cancelAll(t);
    await goOn[what](t);
    await goesOn(t);
    const runs = await t.runs(), seen = JSON.stringify(runs.map(r => [r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.contextSnapshot?.forceFreshSession, r.nativeSessionId]));
    expect(await t.opens(), seen).toEqual(["thread/start:-", t.resume, "thread/start:-"]);
    expect(runs.at(-1), seen).toMatchObject({ status: "succeeded" });
    expect(runs.at(-1)!.nativeSessionId, "a new conversation").not.toBe(t.first.nativeSessionId);
  }, 180_000);

  // The same in a chat, by the step that its page route takes once the message is saved.
  realProcessIt.each(["after the Stop", "while the start waits", "before any further start"] as const)(
    "in a chat, a /new %s is cancelled before it starts, and then a message begins the new conversation", async when => {
    const t = await task("exit", "chat");
    await t.settle();
    t.edits.holdClaim = true;
    const send = async (body: string) => {
      await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: "user", authorUserId: t.owner, clientRequestId: randomUUID() });
      const [chat] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      await deliverConversationComments(t.db, chat!, t.heartbeat.wakeup);
    };
    if (when !== "before any further start") await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    if (when === "after the Stop") await cancelAll(t);
    // As a program can send it: with a line break.
    await send(when === "after the Stop" ? "/new\n" : "/new");
    await cancelAll(t);
    await send(WORDS);
    await goesOn(t);
    const runs = await t.runs(), seen = JSON.stringify(runs.map(r => [r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.contextSnapshot?.forceFreshSession, r.nativeSessionId]));
    const later = (await t.opens()).slice(2);
    expect(later.length, seen).toBeGreaterThan(0);
    expect(new Set(later), seen).toEqual(new Set(["thread/start:-"]));
    expect(runs.at(-1), seen).toMatchObject({ status: "succeeded" });
    expect(runs.at(-1)!.nativeSessionId, "a new conversation").not.toBe(t.first.nativeSessionId);
    expect((await t.inputs()).filter(input => input.includes(WORDS)).length, "the message is heard").toBeGreaterThan(0);
  }, 180_000);

  // The chat's first message waits behind that start and becomes it once the start was cancelled. The second one waits behind the first.
  realProcessIt.each(["the person stops", "a Pause ends"] as const)("in a chat, %s the waiting start between two messages, and both are heard in the same conversation", async how => {
    const t = await task("exit", "chat"), LATER = "And May, please.";
    await t.settle();
    t.edits.holdClaim = true;
    const send = async (body: string) => {
      await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body, authorType: "user", authorUserId: t.owner, clientRequestId: randomUUID() });
      const [chat] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      await deliverConversationComments(t.db, chat!, t.heartbeat.wakeup);
    };
    await deliverReconciledExecutions(t.db, t.heartbeat.wakeup);
    await send(WORDS);
    if (how === "the person stops") await cancelAll(t);
    else await pauseAndResume(t);
    await send(LATER);
    await goesOn(t);
    const runs = await t.runs(), seen = JSON.stringify(runs.map(r => [r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.contextSnapshot?.requireSameSession, r.nativeSessionId]));
    const heard = (await t.inputs()).slice(1).map(input => [WORDS, LATER].filter(words => input.includes(words)));
    expect(heard.flat().sort(), seen).toEqual([LATER, WORDS].sort());
    expect(runs.slice(2).filter(run => run.status === "failed"), seen).toEqual([]);
    expect(new Set((await t.opens()).slice(1)), seen).toEqual(new Set([t.resume]));
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status, seen).not.toBe("blocked");
  }, 180_000);

  realProcessIt("a person stops the next start too, and their message goes on in the same conversation", async () => {
    const { t, run } = await waiting();
    await cancel(t, run, "a person");
    await retryRun(t, t.crashed.id);
    await cancel(t, (await t.runs())[3]!, "a person");
    await say(t, WORDS);
    await goesOn(t);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, t.resume]);
    expect((await t.runs()).at(-1)).toMatchObject({ status: "succeeded", nativeSessionId: t.first.nativeSessionId });
  }, 180_000);

  realProcessIt.each([false, true])("a Pause cancels the waiting Retry after Stop, then a message arrives (task changed: %s)", async changed => {
    const { t, run } = await waiting();
    await cancel(t, run, "a person");
    closeProcessRunAdmission();
    try {
      const requestId = await capWakeRoutes(t.db, t.companyId, t.agentId, t.owner).boardRetry(t.issueId, run.id, randomUUID());
      const retry = (await t.runs())[3]!;
      expect(retry).toMatchObject({ status: "queued", startedAt: null, contextSnapshot: { requireSameSession: true, taskRetryRequestId: requestId } });
    } finally { resetProcessRunAdmissionForTests(); }
    await pauseAndResume(t);
    expect((await t.runs()).slice(2).map(run => [run.status, run.startedAt])).toEqual([["cancelled", null], ["cancelled", null]]);
    if (changed) {
      for (const status of ["backlog", "todo"]) await t.db.update(issues).set({ status }).where(eq(issues.id, t.issueId));
    }
    await say(t, WORDS);
    await goesOn(t);
    expect(await t.opens()).toEqual(["thread/start:-", t.resume, changed ? "thread/start:-" : t.resume]);
    expect((await t.runs()).at(-1)!.status).toBe("succeeded");
    expect((await t.inputs()).filter(input => input.includes(WORDS))).toHaveLength(1);
  }, 180_000);

  realProcessIt("a start that began is not given a second time", async () => {
    const { t } = await waiting();
    t.edits.beforeCheckout = async () => {
      delete t.edits.beforeCheckout;
      await t.heartbeat.cancelRun((await t.runs())[2]!.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } });
    };
    await goesOn(t);
    expect((await t.runs())[2]!.startedAt).not.toBeNull();
    await say(t, WORDS);
    await goesOn(t);
    expect((await t.runs()).at(-1)!.contextSnapshot?.requireSameSession).toBeUndefined();
  }, 180_000);
});

describeEmbeddedPostgres("a crash's further start that was cancelled while it waited, in a sandbox", () => {
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>;
  afterEach(async () => { await t?.close(); });

  boxIt.each((["a person", "the server"] as const).flatMap(by => (["the task's Retry", "a person's message"] as const).map(what => [by, what] as const)))(
    "%s cancelled it, then %s", async (by, what) => {
    t = await refusingSandboxTask(fixture);
    t.provider.reopenRecordedFolder = true;
    let holdClaim = false;
    const heartbeat = heartbeatService(t.db, { pluginWorkerManager: t.pluginWorkerManager,
      runStartHandover: { isYielding: () => holdClaim, refreshIfStale: () => null } as never });
    const own: Task = { ...t, heartbeat };
    const drain = async () => { await heartbeat.resumeQueuedRuns(); await heartbeat.drainActiveRunExecutions(); };
    await t.say("Check March.", {}, heartbeat.wakeup);
    await drain();
    const [first] = await t.runs();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    await expect.poll(async () => (await t.db.select().from(nativeHarnessBackups).where(eq(nativeHarnessBackups.issueId, t.issueId))).map(row => row.status),
      { timeout: 120_000 }).toContain("current");
    await closeWarmNativeSessionsForEnvironment({ db: t.db, environmentId: t.environmentId, reason: "idle expiry" });
    await t.crashNextResume();
    await t.say("Check February.", {}, heartbeat.wakeup);
    await drain();
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: "native_provider_process_crashed" });
    holdClaim = true;
    const pass = async () => {
      await Promise.all(await reconcileRetainedWorkspaces(t.db, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }), heartbeat.resumeRemoteStopComments, true) ?? []);
      await settleUnrecoverableExecutions(t.db, new Date());
      await deliverReconciledExecutions(t.db, heartbeat.wakeup);
    };
    await expect.poll(async () => { await pass(); return (await t.runs()).length; }, { timeout: 120_000, interval: 500 }).toBe(3);
    const waits = (await t.runs())[2]!;
    expect(waits).toMatchObject({ status: "queued", contextSnapshot: { requireSameSession: true } });
    await cancel(own, waits, by);
    if (what === "a person's message") await say(own, WORDS);
    else {
      // The button names the newest run that it shows.
      const retry = await requestTaskRetry({ db: t.db, companyId: t.companyId, issueId: t.issueId, actorId: t.owner, actorSource: "local_implicit",
        observedRunId: (await t.runs()).at(-1)!.id, idempotencyKey: randomUUID() });
      expect(retry.accepted, JSON.stringify(retry)).toBe(true);
      await heartbeat.resumeTaskRetry(t.companyId, retry.requestId!);
    }
    holdClaim = false;
    await expect.poll(async () => { await drain(); await pass(); return (await t.runs()).some(live); }, { timeout: 180_000, interval: 500 }).toBe(false);
    const runs = await t.runs(), seen = JSON.stringify(runs.map(r => [r.status, r.errorCode, r.error, r.contextSnapshot?.wakeReason]));
    expect(runs.at(-1), seen).toMatchObject({ status: "succeeded", nativeSessionId: first!.nativeSessionId });
    expect((await t.opens()).filter(open => open.event === "start"), "one conversation").toHaveLength(1);
    expect((await t.turns()).map(turn => turn.before), "the turns the model already knew").toEqual([0, 1]);
    if (what === "a person's message") expect(await t.heard(WORDS)).toBe(1);
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.status).not.toBe("blocked");
  }, 600_000);
});
