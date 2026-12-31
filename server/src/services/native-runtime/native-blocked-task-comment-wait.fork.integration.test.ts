// Fork: a person's or an agent's comment starts a run on a blocked task too, and past an open dependency. When another server
// holds the conversation warm, that run waits for it, and it has to stay let in while it waits: it was refused at every
// re-check, although the other server had handed the conversation over. If the wait ends before a turn, the next run must
// get the message once, in the same conversation. Real queue, workers, PostgreSQL, executor and Runner; the other server
// is a process of its own. The provider and sandbox service are stand-ins.
import { createHash, randomUUID } from "node:crypto";
import { createServer, request } from "node:http";
import express from "express";
import { companySkillService } from "../company-skills.js";
import { buildSkillMentionHref } from "@paperclipai/shared";
import { getStorageService } from "../../storage/index.js";
import { chmod, cp, stat, writeFile } from "node:fs/promises";
import { dirname, join, relative } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, expect, vi } from "vitest";
import { agents, agentWakeupRequests, assets, authUsers, chatCompletionDeliveries, chatTaskHandoffs, companyMemberships, issueAttachments, environmentLeases, executionWorkspaces, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issues, issueThreadInteractions, issueTreeHolds, nativeRunFinalizations, providerTraceRecords, toolApplications, toolConnections, toolInvocations, workspaceOperations, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { boxSupported, objectStorage, refusingSandboxTask } from "../../__tests__/helpers/refusing-sandbox-provider.fork.js";
import { currentProcessStartedAtMs } from "../controller-process-identity.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { deploymentNotifications } from "../deployment-notifications.js";
import { registerEnvironmentCleanupWork } from "../environment-cleanup-work.js";
import { environmentRuntimeService } from "../environment-runtime.js";
import { registerProviderTraceRetentionWork } from "../provider-trace-retention-work.js";
import { getRunLogStore } from "../run-log-store.js";
import { createConnectionContentDeletion } from "../tool-access/connections/content-deletion.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { registerWorkspaceRecoveryWork } from "../workspace-recovery-work.js";
import { issueTreeControlService } from "../issue-tree-control.js";
import { describeReattachPreparationFailure } from "../heartbeat/reattach-preparation-failure.js";
import { issueService } from "../issues.js";
import { issueRoutes } from "../../routes/issues.js";
import { logActivity } from "../activity-log.js";
import { deferNativeControllerRecovery, deferNativeRunForBusyAgentDirectory, waiterEnd } from "./native-controller-recovery.js";
import { handBackFailedResumePreparation } from "./native-execution-lease.js";
import { claimNativeSessionResumptions } from "./native-finalization-reconciler.js";

const WORDS = "Can you look at April as well?", WITHDRAWN = "Never mind this one.";

describeEmbeddedPostgres("a comment on a blocked task whose conversation another server holds", () => {
  // Hooks run in list order: close the warm sessions before nativeRestartFixture closes the database.
  const crossProcessWork = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  afterEach(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcessWork);
    for (const worker of workers.splice(0)) await worker.stop();
    await stopSignals?.();
    await t?.close();
  });
  const fixture = nativeRestartFixture();
  objectStorage(fixture);
  // Delay or refuse real journal PUTs at the HTTP boundary, not the log or the executor.
  let beforePut: ((path: string, bytes: Buffer) => Promise<void | "refuse">) | undefined;
  /** Every request to the store, as it arrives. */
  let onRequest: ((method: string, path: string) => void) | undefined;
  const proxy = createServer();
  beforeAll(async () => {
    await currentProcessStartedAtMs(); // A server knows its own start time before its first claim.
    const target = process.env.PAPERCLIP_STORAGE_S3_ENDPOINT!;
    proxy.on("request", async (req, res) => {
      const url = new URL(req.url!, target);
      onRequest?.(req.method!, url.pathname);
      const forward = () => request(url, { method: req.method, headers: req.headers }, reply => {
        res.writeHead(reply.statusCode!, reply.headers);
        reply.pipe(res);
      }).on("error", error => res.destroy(error));
      if (req.method !== "PUT" || !beforePut || !url.pathname.includes("/segments-v1/")) {
        req.pipe(forward());
        return;
      }
      const chunks: Buffer[] = [];
      for await (const chunk of req) chunks.push(chunk);
      const bytes = Buffer.concat(chunks);
      if (await beforePut(url.pathname, bytes) === "refuse") res.writeHead(400).end();
      else forward().end(bytes);
    });
    await new Promise<void>(resolve => proxy.listen(0, "127.0.0.1", resolve));
    const address = proxy.address();
    if (!address || typeof address === "string") throw new Error("Missing HTTP proxy");
    process.env.PAPERCLIP_STORAGE_S3_ENDPOINT = `http://127.0.0.1:${address.port}`;
  });
  afterAll(() => { proxy.close(); proxy.closeAllConnections(); });
  afterEach(() => { beforePut = onRequest = undefined; });
  const boxIt = boxSupported ? realProcessIt : realProcessIt.skip;
  let t: Awaited<ReturnType<typeof refusingSandboxTask>>, stopSignals: undefined | (() => Promise<void>);
  let coordinator: ReturnType<typeof createDeliveryWorkCoordinator>;
  const workers: { stop(): unknown }[] = [];
  async function setup(agentFiles: boolean) {
    t = await refusingSandboxTask(fixture, { agentFiles });
    // Servers that overlap hear each other as in a deployment.
    coordinator = createDeliveryWorkCoordinator({ owner: t.db, canRun: () => true, onError: error => { throw error; } });
    const signals = deploymentNotifications(t.db, coordinator, { directDatabaseUrl: fixture.current.temporary.connectionString });
    stopSignals = async () => { await signals.stop(); await coordinator.stop(); };
    await signals.ready();
  }
  async function startWorkers() {
    const canRun = () => true, { heartbeat } = t;
    const cleanup = registerEnvironmentCleanupWork(t.db, coordinator, { canRun, minimumSpacingMs: 500,
      sweepPending: backoffMs => heartbeat.sweepPendingCleanupLeases({ backoffMs }) });
    const recovery = registerWorkspaceRecoveryWork(t.db, coordinator, environmentRuntimeService(t.db, { pluginWorkerManager: t.pluginWorkerManager }),
      heartbeat.resumeRemoteStopComments, canRun);
    const started = [recovery, heartbeat.registerNativeEnvironmentSettlementWork(coordinator, canRun),
      heartbeat.registerResidualRecoveryWork(coordinator, canRun), heartbeat.registerDeferredReceiptWork(coordinator, canRun),
      heartbeat.registerRunDispatchWork(coordinator, canRun), heartbeat.registerCancelledWorkspacePreservationWork(coordinator, canRun), cleanup,
      registerProviderTraceRetentionWork(t.db, coordinator, canRun)];
    workers.push(...started);
    for (const worker of started) await worker.ready;
  }
  const rollback = new Error("end of a branch");
  const branch = (check: (db: Db) => Promise<void>) => t.db.transaction(async tx => { await check(tx as unknown as Db); throw rollback; })
    .catch(error => { if (error !== rollback) throw error; });

  /** An assignment never waits here: it starts a conversation of its own. A start by hand carries the old one on. */
  type Wake = "comment" | "plugin" | "by hand" | "agent comment";
  /** One turn on the other server, which keeps the session warm. Then a wake starts a run here, and it waits. */
  async function runWaits(status: "in_progress" | "blocked" | "todo" | "in_review", dependency: boolean, wake: Wake = "comment", agentFiles = false, scenario?: "diagnostic") {
    await setup(agentFiles);
    if (agentFiles) {
      // Each server has a separate home. Give both the test agent's managed instructions.
      const files = relative(fixture.current.paperclipHome, t.agentFiles);
      expect(files.startsWith("instances/")).toBe(true);
      await cp(t.agentFiles, join(dirname(t.controller), "server0/home", files), { recursive: true });
    }
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "first turn").toBe("succeeded");
    if (scenario === "diagnostic") {
      const skill = await companySkillService(t.db).createLocalSkill(t.companyId, { name: `Ledger ${randomUUID().slice(0, 8)}`, markdown: "# Ledger" });
      await t.db.update(issues).set({ description: `Use [/skill](${buildSkillMentionHref(skill.id, skill.slug)}).` }).where(eq(issues.id, t.issueId));
    }
    if (dependency) await openDependency();
    await t.db.update(issues).set({ status, completedAt: null }).where(eq(issues.id, t.issueId));
    const [comment] = await t.db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, body: WORDS,
      ...(wake === "agent comment" ? { authorType: "agent", authorAgentId: await colleague() } : { authorType: "user", authorUserId: t.owner }) }).returning();
    await t.heartbeat.wakeup(t.agentId, wake !== "by hand" ? { source: "automation", triggerDetail: "system", reason: "issue_commented",
      requestedByActorType: wake === "agent comment" ? "agent" : "user", requestedByActorId: comment!.authorAgentId ?? t.owner, payload: { issueId: t.issueId, commentId: comment!.id, mutation: "comment" },
      contextSnapshot: { issueId: t.issueId, taskId: t.issueId, wakeCommentId: comment!.id, wakeReason: "issue_commented",
        ...(wake === "plugin" ? { source: "plugin:example", sourceCommentId: comment!.id } : { source: "issue.comment" }) } }
      : { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner,
        payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId } });
    await t.drain();
    const second = (await t.runs())[1]!;
    const firstRead = scenario === "diagnostic" ? await t.heartbeat.readLog(second.id, { offset: 0 }) : null;
    // The queue itself marks a comment's run that it lets past an open dependency.
    expect(second.contextSnapshot?.dependencyBlockedInteraction).toBe(dependency ? true : undefined);
    const claim = async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!;
    expect((await claim()).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: first!.id } });
    // The other server hears the request, closes its session and says so on its run.
    await expect.poll(async () => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, first!.id)))[0]!.failureDetail,
      { timeout: 30_000, interval: 250 }).toMatchObject({ warmSessionClosed: {} });
    return { comment: comment!, second, claim, firstRead };
  }
  async function colleague() {
    const [agent] = await t.db.insert(agents).values({ companyId: t.companyId, name: "Colleague", role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" }, runtimeConfig: {}, permissions: {} }).returning();
    return agent!.id;
  }
  async function openDependency(db: Db = t.db) {
    const blocker = randomUUID();
    await db.insert(issues).values({ id: blocker, companyId: t.companyId, title: "Close March", status: "in_progress", responsibleUserId: t.owner });
    await db.insert(issueRelations).values({ companyId: t.companyId, issueId: blocker, relatedIssueId: t.issueId, type: "blocks" });
    return blocker;
  }
  /** Someone sets the task to blocked while the run waits, as the board and the agent's tool do. */
  const block = (who: "person" | "agent") => issueService(t.db).update(t.issueId, { status: "blocked",
    ...(who === "person" ? { actorUserId: t.owner } : { actorAgentId: t.agentId }) });
  const take = (db: Db, runId: string, seconds = 60) => claimNativeSessionResumptions({ db, runIds: [runId], runnerInstanceId: "here",
    now: new Date(Date.now() + seconds * 1_000), deferIneligible: false, onError: error => { throw error; } });
  /** Keeps the server's own timer off this run while the test looks at its claim by itself. Its looks are 60 seconds ahead. */
  const holdTimer = (runId: string) => t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() + 50_000) })
    .where(and(eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.phase, "retryable_failure")));
  /** The run is taken after its wait, and that claim comes back before any turn. */
  async function comesBack({ second, claim }: Awaited<ReturnType<typeof runWaits>>, how: "failed preparation" | "busy files") {
    expect(await take(t.db, second.id)).toMatchObject([{ runId: second.id }]);
    const held = await claim(), owned = { companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner! };
    if (how === "busy files") expect(await deferNativeRunForBusyAgentDirectory(t.db, { ...owned, retryAt: new Date(), maxDeferrals: 3 })).toBe("deferred");
    else expect(await handBackFailedResumePreparation({ db: t.db, ...owned, attempt: held.attempt, nextAttemptAt: new Date(),
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe(how === "busy files" ? "agent_directory_operation_busy" : "resume_preparation_failed");
  }

  /** Re-check the waiting run now. */
  async function look(runId: string) {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(Date.now() - 1_000) })
      .where(sql`${nativeRunFinalizations.runId} = ${runId} and ${nativeRunFinalizations.phase} = 'retryable_failure'`);
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
    await t.heartbeat.drainActiveRunExecutions();
    return (await row(runId)).status;
  }
  /** Re-check the waiting run as it comes due, until the turn ends. */
  const turnEnds = (runId: string) => expect.poll(async () => {
    const { status } = await row(runId);
    return status === "running" ? look(runId) : status;
  }, { timeout: 45_000, interval: 250 }).not.toBe("running");
  /** How often the run prepared its opening again. */
  const preparedAgain = async (runId: string) => (await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId)))
    .filter(event => event.payload?.reason === "waited_opening_outdated").length;

  type Case = [string, { status?: "blocked" | "todo"; dependency?: true; wake?: Wake; back?: Parameters<typeof comesBack>[1]; then?: () => Promise<unknown> }];
  boxIt.each<Case>([
    ["the task is in progress", {}],
    ["the task is blocked by another task", { status: "blocked", dependency: true }],
    ["a plugin relays the comment on a blocked task", { status: "blocked", dependency: true, wake: "plugin" }],
    ["the task is in progress and waits for another one", { dependency: true }],
    ["a todo task gains a dependency while waiting", { status: "todo", then: openDependency }],
    ["a todo task already waits on a dependency", { status: "todo", dependency: true }],
    ["a person blocks the task meanwhile", { then: () => block("person") }],
    ["the task's own agent blocks it meanwhile", { then: () => block("agent") }],
    ["the task's own agent blocks it meanwhile, and it waits for another one", { then: async () => { await openDependency(); await block("agent"); } }],
    ["a start by hand, and the task is blocked meanwhile", { wake: "by hand", then: () => block("agent") }],
    ["its preparation fails, then a person blocks the task", { back: "failed preparation", then: () => block("person") }],
    ["the agent's files are busy, then a person blocks the task", { back: "busy files", then: () => block("person") }],
  ])("is answered in the same conversation once the other server has closed it: %s", async (_how, { status = "in_progress" as const, dependency = false, wake = "comment", back, then }) => {
    const waiting = await runWaits(status, dependency, wake), { second } = waiting;
    if (back) await comesBack(waiting, back);
    await then?.();
    await turnEnds(second.id);
    const opens = await t.opens();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    if (wake !== "by hand") expect(await t.heard(WORDS), "the comment reaches the model once").toBe(1);
    // As the queue tells a comment's run on such a task, also when the other task came up during the wait.
    const { unresolvedBlockerIssueIds: open } = await issueService(t.db).getDependencyReadiness(t.issueId), told = (await t.turns())[1]!.text!;
    expect(told.includes("dependency-blocked interaction"), "it is told to answer only").toBe(open.length > 0);
    for (const id of open) expect(told, "and which task it waits for").toContain(id);
    expect(await preparedAgain(second.id), "an opening that still fits stays as it was").toBe(open.length > 0 && !dependency ? 1 : 0);
    expect((await t.turns()).map(turn => turn.before), "turns the model already knew").toEqual([0, 1]);
    // An answer on a blocked task checks nothing out: the task still waits for the other one.
    if (status === "todo" || dependency) expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!).toMatchObject({ status: "blocked", checkoutRunId: null });
  }, 200_000);

  // In these cases the queue writes every request itself. No test gives a request its run.
  const finalization = async (runId: string) => (await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId)))[0]!;
  const wakeFor = (reason: string, source: string, actor: "user" | "agent" | "system", id: string, payload: Record<string, unknown>) =>
    t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason, requestedByActorType: actor, requestedByActorId: id,
      payload: { issueId: t.issueId, ...payload }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, source, wakeReason: reason, ...payload,
        ...(payload.commentId ? { wakeCommentId: payload.commentId } : {}) } });
  /** A colleague's run takes a place of the servers, until it is told to leave. */
  const takePlace = async () => {
    const [run] = await t.db.insert(heartbeatRuns).values({ companyId: t.companyId, agentId: await colleague(), status: "running",
      invocationSource: "automation", startedAt: new Date(), processStartedAt: new Date(), contextSnapshot: {} }).returning();
    return () => t.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run!.id));
  };
  /** So many more runs may start on this server, or on one that starts now. Every run of the database counts. */
  const withFreePlaces = async <T>(free: number, go: () => Promise<T>) => {
    const taken = await t.db.$count(heartbeatRuns, eq(heartbeatRuns.status, "running"));
    process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS = String(taken + free);
    try { return await go(); } finally { delete process.env.PAPERCLIP_SERVER_MAX_RUNNING_RUNS; }
  };

  boxIt.each([
    ["nothing else", true], ["a finished task that an agent reported", true], ["a finished task that the server reported", true],
    ["another person's message, deleted in the wait", true], ["a finished task, while somebody else asked with her message", false],
  ])("starts a person's message that was saved with %s only if she asked for it: %s", async (first, asked) => {
    await setup(false);
    const { db, companyId, issueId, owner } = t, anna = randomUUID();
    await db.insert(authUsers).values({ id: anna, name: "Anna", email: `${anna}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: anna, principalType: "user", status: "active", membershipRole: "owner" });
    // The other server is full once its turn ends, so this one starts what was saved behind that turn.
    const other = await withFreePlaces(1, () => t.otherServer());
    await t.hold("answer");
    await t.refuseSteer();
    const turn = t.say("Check March.", {}, other.wakeup);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const leave = await takePlace();
    const says = async (body: string, author: string, requester = author) => {
      const comment = await issueService(db).addComment(issueId, body, { userId: author });
      await wakeFor("issue_commented", "issue.comment", "user", requester, { commentId: comment.id, mutation: "comment" });
      return comment;
    };
    if (first.startsWith("a finished task")) {
      const done = await openDependency();
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, done));
      const agent = first.endsWith("an agent reported");
      await wakeFor("issue_blockers_resolved", "issue.blockers_resolved", agent ? "agent" : "system", agent ? await colleague() : "dependency-backstop",
        { resolvedBlockerIssueId: done, blockerIssueIds: [done], mutation: "blocker_done" });
    }
    const early = first.startsWith("another person") ? await says(WITHDRAWN, anna) : undefined;
    const words = `${WORDS} Use invoice ${randomUUID()}.`;
    await says(words, owner, asked ? owner : anna);
    await openDependency();
    await t.release("answer");
    await turn;
    await db.update(issues).set({ status: "blocked", completedAt: null }).where(eq(issues.id, issueId));
    await t.drain();
    await leave();
    const [before, waiting] = await t.runs();
    expect(before!.status, before!.error ?? "").toBe("succeeded");
    expect((await finalization(waiting!.id)).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: before!.id } });
    if (early) await issueService(db).tombstoneComment(early.id, { actorType: "user", userId: anna });
    await expect.poll(async () => (await finalization(before!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    if (asked) await turnEnds(waiting!.id);
    else for (const seconds of [60, 660]) expect(await take(db, waiting!.id, seconds), `nobody asked for her message, ${seconds}`).toEqual([]);
    expect((await row(waiting!.id)).status, waiting!.id).toBe(asked ? "succeeded" : "failed");
    expect(await t.heard(words)).toBe(asked ? 1 : 0);
    expect(await t.heard(WITHDRAWN), "Anna took hers back").toBe(0);
  }, 200_000);

  boxIt.each(["a finished tool job", "a refresh of its connected tools"])("answers a person's queued message that %s has joined", async what => {
    await setup(false);
    const { db, agentId, issueId, owner } = t, job = what === "a finished tool job";
    const other = await t.otherServer();
    await t.say("Check March.", {}, other.wakeup);
    const [before] = await t.drain();
    expect(before!.status, before!.error ?? "").toBe("succeeded");
    await openDependency();
    await db.update(issues).set({ status: job ? "blocked" : "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    const leave = await takePlace();
    await withFreePlaces(0, async () => {
      const comment = await issueService(db).addComment(issueId, WORDS, { userId: owner });
      await wakeFor("issue_commented", "issue.comment", "user", owner, { commentId: comment.id, mutation: "comment" });
      if (job) await wakeFor("issue_commented", "mcp_task.settled", "system", "tool_gateway", { mutation: "tool_task" });
      else await wakeFor("issue_commented", "connection_tools.refreshed", "agent", agentId, { mutation: "connection_tools_refreshed" });
    });
    await leave();
    await t.drain();
    const [, waiting] = await t.runs();
    expect(waiting!.contextSnapshot).toMatchObject({ source: job ? "mcp_task.settled" : "connection_tools.refreshed" });
    expect((await finalization(waiting!.id)).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: before!.id } });
    await expect.poll(async () => (await finalization(before!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    await turnEnds(waiting!.id);
    expect((await row(waiting!.id)).status, waiting!.id).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
  }, 200_000);

  /** How often each turn that holds these words says them. */
  const tellings = async (words: string) => (await t.turns()).map(turn => turn.text!.split(words).length - 1).filter(times => times > 0);
  /** Somebody writes on the task, and the queue saves the message behind the run that waits. */
  const writes = async (body: string, author: { userId: string } | { agentId: string } = { userId: t.owner }, before?: (commentId: string) => Promise<unknown>) => {
    const comment = await issueService(t.db).addComment(t.issueId, body, author);
    await before?.(comment.id);
    await wakeFor("issue_commented", "issue.comment", "userId" in author ? "user" : "agent", "userId" in author ? author.userId : author.agentId,
      { commentId: comment.id, mutation: "comment" });
    return comment;
  };
  const attach = async (commentId: string) => {
    const stored = await getStorageService().putFile({ companyId: t.companyId, namespace: "attachments", originalFilename: "june.csv",
      contentType: "text/csv", body: Buffer.from("amount\n14\n") });
    const [asset] = await t.db.insert(assets).values({ companyId: t.companyId, ...stored }).returning();
    await t.db.insert(issueAttachments).values({ companyId: t.companyId, issueId: t.issueId, assetId: asset!.id, issueCommentId: commentId });
  };

  // Her own message joins the turn right before it is sent. The others start a run of their own. The opening holds none of them.
  boxIt.each<[string, "this run" | "a later run", (waiting: Awaited<ReturnType<typeof runWaits>>, words: string) => Promise<unknown>]>([
    ["her message, and another task to wait for", "this run", async (_waiting, words) => { await openDependency(); await writes(words); }],
    ["her message in new words, while the first one is deleted", "this run", async ({ comment }, words) => {
      const { id } = await writes(WITHDRAWN);
      await t.db.update(issueComments).set({ body: words, updatedAt: new Date() }).where(eq(issueComments.id, id));
      await issueService(t.db).tombstoneComment(comment.id, { actorType: "user", userId: t.owner });
    }],
    ["her message, and a preparation that fails", "this run", async (waiting, words) => { await openDependency(); await writes(words); await comesBack(waiting, "failed preparation"); }],
    ["her message with a file", "a later run", async (_waiting, words) => { await openDependency(); await writes(words, undefined, attach); }],
    ["another person's message", "a later run", async (_waiting, words) => {
      const anna = randomUUID();
      await t.db.insert(authUsers).values({ id: anna, name: "Anna", email: `${anna}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
      await t.db.insert(companyMemberships).values({ companyId: t.companyId, principalId: anna, principalType: "user", status: "active", membershipRole: "owner" });
      await openDependency();
      await writes(words, { userId: anna });
    }],
    ["a colleague's comment", "a later run", async (_waiting, words) => { await openDependency(); await writes(words, { agentId: await colleague() }); }],
  ])("gives a message of the wait once although the opening is prepared again: %s, told by %s", async (_what, teller, arrives) => {
    const waiting = await runWaits("in_progress", false), { second } = waiting, words = `Use invoice ${randomUUID()}.`;
    await t.refuseSteer();
    await arrives(waiting, words);
    await turnEnds(second.id);
    expect(await preparedAgain(second.id)).toBe(1);
    expect((await row(second.id)).contextSnapshot?.firstTurnQueuedInput, "its receipt names what joined the turn").toMatchObject({ commentIds: teller === "this run" ? [expect.any(String)] : [] });
    expect((await t.turns())[1]!.text!.split(words).length - 1, "how often the turn says it").toBe(teller === "this run" ? 1 : 0);
    await t.drain();
    await expect.poll(async () => (await t.runs()).filter(run => !run.finishedAt).length, { timeout: 60_000 }).toBe(0);
    expect((await t.runs()).map(run => run.status)).toEqual(Array(teller === "this run" ? 2 : 3).fill("succeeded"));
    expect(await tellings(words), "no turn tells it again").toHaveLength(1);
    expect(await tellings(WITHDRAWN)).toEqual([]);
  }, 260_000);

  boxIt("gives a message of the wait once, in its last words, when it is edited after the opening was prepared again", async () => {
    await setup(false);
    const { db, issueId } = t, peer = await t.otherServer(), words = `Use invoice ${randomUUID()}.`;
    await t.say("Check March.", {}, peer.wakeup);
    const [first] = await t.drain();
    expect(peer.child.kill("SIGSTOP")).toBe(true); // Its conversation stays warm, so the run goes on waiting.
    try {
      await t.say(WORDS);
      const [, second] = await t.drain();
      expect((await finalization(second!.id)).failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
      await holdTimer(second!.id);
      await openDependency();
      const { id } = await writes(WITHDRAWN);
      for (let i = 0; i < 2; i++) expect(await look(second!.id)).toBe("running");
      expect(await preparedAgain(second!.id)).toBe(1);
      await db.update(issueComments).set({ body: words, updatedAt: new Date() }).where(eq(issueComments.id, id));
      expect(await look(second!.id)).toBe("running");
      await holdTimer(second!.id);
    } finally { peer.child.kill("SIGCONT"); }
    await expect.poll(async () => (await finalization(first!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    await turnEnds((await t.runs())[1]!.id);
    await t.drain();
    expect((await t.runs()).map(run => run.status), issueId).toEqual(["succeeded", "succeeded"]);
    expect(await tellings(words)).toEqual([1]);
    expect(await tellings(WORDS)).toHaveLength(1);
    expect(await tellings(WITHDRAWN), "her first words").toEqual([]);
  }, 260_000);

  boxIt("keeps a message of the wait for the next run when the start fails after the opening was prepared again", async () => {
    const { second } = await runWaits("in_progress", false), words = `Use invoice ${randomUUID()}.`;
    await openDependency();
    const { id } = await writes(words);
    await t.crashNextResume();
    await turnEnds(second.id);
    expect(await preparedAgain(second.id)).toBe(1);
    expect(await row(second.id)).toMatchObject({ status: "failed" });
    expect(await tellings(words)).toEqual([]);
    const saved = await t.db.select().from(agentWakeupRequests).where(sql`${agentWakeupRequests.payload}->>'commentId' = ${id}`);
    expect(saved.map(wake => wake.status)).toEqual(["deferred_issue_execution"]);
  }, 260_000);

  /** What her page asks of this server. */
  async function page(method: "GET" | "DELETE", path: string, body?: Record<string, unknown>) {
    const app = express();
    app.use(express.json(), (req, _res, next) => {
      Object.assign(req, { actor: { type: "board", userId: t.owner, source: "local_implicit", isInstanceAdmin: true } });
      next();
    });
    app.use("/api", issueRoutes(t.db, getStorageService()));
    const server = app.listen(0, "127.0.0.1");
    await new Promise(resolve => server.once("listening", resolve));
    try {
      const reply = await fetch(`http://127.0.0.1:${(server.address() as { port: number }).port}/api/issues/${t.issueId}/${path}`, { method,
        headers: { "content-type": "application/json" }, ...(body ? { body: JSON.stringify(body) } : {}) });
      expect(reply.status, path).toBe(200);
      return await reply.json() as Record<string, unknown>;
    } finally { server.close(); }
  }

  boxIt.each(["she cancels the message", "she takes the message out of the queue", "another task comes up"])("tells an answer whose run waits with a queued message in its opening: %s", async what => {
    await setup(false);
    const { db, owner, issueId, companyId, agentId } = t, words = `Use invoice ${randomUUID()}.`, choice = `April ${randomUUID()}`;
    // The other server is full once its turn ends, so this one starts what was saved behind that turn.
    const other = await withFreePlaces(1, () => t.otherServer());
    await t.hold("answer");
    await t.refuseSteer();
    const turn = t.say("Check March.", {}, other.wakeup);
    await expect.poll(async () => (await t.turns()).length, { timeout: 60_000 }).toBe(1);
    const leave = await takePlace(), [running] = await t.runs();
    const [card] = await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions",
      status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: agentId, sourceRunId: running!.id,
      payload: { version: 1, questions: [{ id: "months", prompt: "Which month next?", selectionMode: "single", options: [{ id: "april", label: choice }] }] },
      result: { version: 1, answers: [{ questionId: "months", optionIds: ["april"] }] }, resolvedByUserId: owner, resolvedAt: new Date() }).returning();
    await wakeFor("issue_commented", "issue.interaction.respond", "user", owner, { interactionId: card!.id, interactionKind: card!.kind,
      interactionStatus: card!.status, sourceCommentId: null, sourceRunId: running!.id, mutation: "interaction" });
    const comment = await writes(words);
    await t.release("answer");
    await turn;
    await t.drain();
    await leave();
    const waiting = (await t.runs())[1]!;
    expect((await finalization(waiting.id)).failureDetail, "it waits for the other server").toMatchObject({ waitingForOwner: { runId: running!.id } });
    expect(JSON.stringify(waiting.runnerProfileJson!.nativeExecutionInput), "its opening holds the message").toContain(words);
    await expect.poll(async () => (await finalization(running!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    if (what === "she cancels the message") await page("DELETE", `comments/${comment.id}`);
    else if (what === "another task comes up") await openDependency();
    else {
      const { queueId, revision, entries } = await page("GET", "queued-comments");
      expect(entries).toMatchObject([{ comment: { id: comment.id } }]);
      await page("DELETE", `queued-comments/${comment.id}`, { queueId, revision });
    }
    const kept = what === "another task comes up";
    expect(await db.$count(issueComments, eq(issueComments.id, comment.id))).toBe(kept ? 1 : 0);
    await turnEnds(waiting.id);
    await t.drain();
    expect((await t.runs()).map(run => run.status)).toEqual(["succeeded", "succeeded"]);
    expect(await preparedAgain(waiting.id)).toBe(1);
    expect(await tellings(choice), "her answer").toEqual([1]);
    expect(await tellings(words)).toEqual(kept ? [1] : []);
  }, 260_000);

  boxIt("does not prepare a later run's opening again because an earlier run was marked for it", async () => {
    await setup(false);
    const { db, companyId, issueId, owner } = t, peer = await t.otherServer();
    await t.say("Check March.", {}, peer.wakeup);
    const [first] = await t.drain();
    const waits = async (runId: string) => expect((await finalization(runId)).failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
    expect(peer.child.kill("SIGSTOP")).toBe(true); // Its conversation stays warm across both waits.
    let retry!: string;
    try {
      const other = await issueService(db).addComment(issueId, WITHDRAWN, { userId: owner });
      await t.say(WORDS);
      const second = (await t.drain())[1]!;
      await waits(second.id);
      await holdTimer(second.id);
      await issueService(db).tombstoneComment(other.id, { actorType: "user", userId: owner });
      // The run is let in and marked. Its attempt fails before it prepares anything, and the product tries again with a run of its own.
      expect(await take(db, second.id)).toMatchObject([{ runId: second.id }]);
      expect((await row(second.id)).contextSnapshot?.prepareOpeningAgain).toBeTruthy();
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, second.id));
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "adapter_failed", error: "fixture", finishedAt: new Date() }).where(eq(heartbeatRuns.id, second.id));
      await startWorkers(); // They settle the ended run's folder.
      expect(await t.heartbeat.scheduleBoundedRetry(second.id, { now: new Date(), delayMs: 0 })).toMatchObject({ outcome: "scheduled" });
      await expect.poll(async () => { await t.heartbeat.promoteDueScheduledRetries(); await t.drain(); return (await t.runs())[2]?.status; }, { timeout: 60_000 }).toBe("running");
      retry = (await t.runs())[2]!.id;
      await waits(retry);
      await holdTimer(retry);
    } finally { peer.child.kill("SIGCONT"); }
    await expect.poll(async () => (await finalization(first!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    await turnEnds(retry);
    expect(await row(retry), companyId).toMatchObject({ status: "succeeded", retryOfRunId: (await t.runs())[1]!.id });
    expect(await preparedAgain(retry), "its opening was new").toBe(0);
    expect(await tellings(WORDS)).toHaveLength(1);
    expect(await tellings(WITHDRAWN)).toEqual([]);
  }, 260_000);

  // Setup reached the configuration comparison (heartbeat/workspaces.ts), not a project command.
  const compared = (runId: string) => t.db.insert(workspaceOperations).values({ companyId: t.companyId, heartbeatRunId: runId,
    phase: "workspace_config_freshness", status: "succeeded", finishedAt: new Date() });
  const pause = (mode: "pause" | "resume") => issueTreeControlService(t.db).createHold(t.companyId, t.issueId,
    { mode, actor: { actorType: "user", actorId: t.owner } });

  boxIt.each([
    ["owner", "bound"], ["busy files", "bound"], ["failed preparation", "bound"],
    ["busy files", "exhausted"], ["failed preparation", "exhausted"],
  ] as const)("gives up a claim inside the attempt: %s (%s), then answers once without Retry", async (how, end) => {
    const waiting = await runWaits("in_progress", false), { second, claim } = waiting;
    // Make the existing wait overdue, then let the product take it. The attempt reads the database clock.
    if (end === "bound") await t.db.update(nativeRunFinalizations).set({
      failureDetail: sql`jsonb_set(${nativeRunFinalizations.failureDetail}, '{waitingForOwner,since}', to_jsonb(clock_timestamp() - interval '601 seconds'))`,
    }).where(eq(nativeRunFinalizations.runId, second.id));
    const owner = (await claim()).failureDetail!.waitingForOwner as { runId: string; controllerBootId: string };
    const [taken] = await take(t.db, second.id);
    expect(taken).toMatchObject({ runId: second.id });
    await pause("pause");
    await startWorkers();
    await compared(second.id);
    const input = { companyId: t.companyId, ...taken!, retryAt: new Date() };
    if (how === "failed preparation") {
      expect(await handBackFailedResumePreparation({ db: t.db, ...input, nextAttemptAt: input.retryAt, maxHandBacks: end === "bound" ? 3 : 0,
        failure: describeReattachPreparationFailure(new Error("instructions"), "instructions") })).toEqual({ outcome: "ends" });
    } else if (end === "exhausted") {
      await deferNativeRunForBusyAgentDirectory(t.db, { ...input, maxDeferrals: 0 });
    } else {
      const result = how === "owner"
        ? deferNativeControllerRecovery(t.db, { ...input, agentId: t.agentId, issueId: t.issueId, waitingForOwner: owner })
        : deferNativeRunForBusyAgentDirectory(t.db, { ...input, maxDeferrals: 3 });
      await expect(result).rejects.toMatchObject({ code: "native_warm_owner_handover_timeout" });
    }
    await attemptEnds(second.id, taken!.leaseOwner, how !== "owner", end === "bound" ? "native_warm_owner_handover_timeout" : "adapter_failed",
      end === "bound" && how !== "failed preparation");
    await expectAnswer(waiting, end === "bound" ? "native_warm_owner_handover_timeout" : "adapter_failed");
  }, 260_000);

  /** The attempt's own failure path writes the end (failRun). Here only its one write, for the cases above. */
  const attemptEnds = async (runId: string, leaseOwner: string, preparationFailed: boolean, errorCode: string, timedOut = false) => {
    const end = waiterEnd({ companyId: t.companyId, runId, leaseOwner, preparationFailed, timedOut });
    await t.db.transaction(async tx => {
      const db = tx as unknown as Db;
      const decision = await end.before(db, true);
      if (decision === "not_owned" || decision === "ordinary") throw new Error(decision);
      const [ended] = await db.update(heartbeatRuns).set({ status: "failed", error: "fixture", errorCode, finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId)).returning();
      await end.after(db, ended!, decision);
    });
    expect(end.handedBack).toBe(true);
  };

  boxIt.each([
    ["failed preparation", "open"], ["busy files", "open"],
    ["failed preparation", "open dependency"], ["busy files", "open dependency"],
    ["failed preparation", "person blocked"], ["busy files", "person blocked"],
  ] as const)("ends at the original deadline under a pause after %s (%s), then answers once without Retry", async (how, why) => {
    const waiting = await runWaits("in_progress", why === "open dependency"), { second, claim } = waiting;
    const original = (await claim()).failureDetail!.waitingForOwner as { since: string };
    const bound = Date.parse(original.since) + 600_000;
    if (why === "person blocked") await block("person");
    await compared(second.id);
    await comesBack(waiting, how);
    await pause("pause");
    const look = (db: Db, at: number) => claimNativeSessionResumptions({ db, runIds: [second.id], runnerInstanceId: "here",
      now: new Date(at), deferIneligible: false, onError: error => { throw error; } });
    await branch(async db => {
      await db.update(heartbeatRuns).set({ resultJson: { executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } })
        .where(eq(heartbeatRuns.id, second.id));
      expect(await look(db, bound)).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]!.status, "Stop owns this end").toBe("running");
    });
    await branch(async db => {
      expect(await look(db, bound + 60_000)).toEqual([]);
      expect.soft((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id)))[0]!.status, "late re-check").toBe("failed");
    });
    expect(await look(t.db, bound - 1)).toEqual([]);
    expect((await t.runs())[1]!.status).toBe("running");
    expect.soft((await claim()).nextAttemptAt?.getTime(), "never past the first wait's bound").toBe(bound);
    await startWorkers();
    expect(await look(t.db, bound)).toEqual([]);
    expect(await look(t.db, bound + 60_000)).toEqual([]);
    await expectAnswer(waiting, "native_warm_owner_handover_timeout");
  }, 260_000);

  boxIt.each(["before the comment", "during the second wait"])("honours the block in force for a returned message: blocked %s", async when => {
    await setup(false);
    const { companyId, issueId, db } = t;
    const peer = await t.otherServer();
    await t.say("Check March.", {}, peer.wakeup);
    const [first] = await t.drain();
    expect(first!.status).toBe("succeeded");
    const words = `Check invoice ${randomUUID()} in April.`;
    const earlier = when === "before the comment";
    const state = async (id: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0];
    const saved = async (id: string) => (await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
      eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${id}`))))[0];
    const blockTask = async () => {
      await block("person");
      await logActivity(db, { companyId, actorType: "user", actorId: t.owner, action: "issue.updated",
        entityType: "issue", entityId: issueId, details: { status: "blocked" } });
    };
    // Keep the first server's conversation warm across both waits. Only stop this fixture's own child.
    expect(peer.child.kill("SIGSTOP")).toBe(true);
    try {
      if (earlier) {
        await blockTask();
        const comment = await issueService(db).addComment(issueId, words, { userId: t.owner });
        await t.heartbeat.wakeup(t.agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
          requestedByActorType: "user", requestedByActorId: t.owner, payload: { issueId, commentId: comment.id, mutation: "comment" },
          contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment.id, source: "issue.comment", debug: { providerTrace: "raw" } } });
      } else await t.say(words, { debug: { providerTrace: "raw" } });
      const [, original] = await t.drain();
      expect((await state(original!.id))?.failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
      await pause("pause");
      await take(db, original!.id, 660);
      expect((await row(original!.id)).status).toBe("failed");
      const receipt = await saved(original!.id);
      expect(receipt).toMatchObject({ status: "deferred_issue_execution", payload: { handedBackInput: { sourceRunId: original!.id } } });
      await startWorkers();
      await pause("resume");
      await t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => {
        const next = (await t.runs())[2];
        return next && (await state(next.id))?.failureDetail;
      }, { timeout: 150_000 }).toMatchObject({ waitingForOwner: { runId: first!.id } });
      const replacement = (await t.runs())[2]!;
      expect(replacement.wakeupRequestId).toBe(receipt!.id);
      await holdTimer(replacement.id);
      if (!earlier) await blockTask();
      expect(await t.heard(words)).toBe(0);
    } finally { peer.child.kill("SIGCONT"); }
    await expect.poll(async () => (await state(first!.id))?.failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    const [, original, replacement] = await t.runs();
    await startsAgain(replacement!.id);
    await t.heartbeat.drainActiveRunExecutions();
    if (earlier) {
      await expect.poll(async () => (await row(replacement!.id)).status, { timeout: 60_000 }).toBe("succeeded");
      expect(await t.heard(words)).toBe(1);
    } else {
      expect(await t.heard(words), replacement!.id).toBe(0);
      expect((await state(replacement!.id))?.phase).toBe("retryable_failure");
      expect(await take(db, replacement!.id, 660)).toEqual([]);
      expect((await row(replacement!.id)).status).toBe("failed");
      expect(await saved(replacement!.id)).toMatchObject({ status: "deferred_issue_execution", runId: null,
        payload: { preDispatchInputOnly: true, commentId: original!.contextSnapshot!.wakeCommentId } });
      expect(await t.heard(words)).toBe(0);
    }
  }, 240_000);

  boxIt("answers a returned message when another person deletes the one returned with it during the second wait", async () => {
    await setup(false);
    const { companyId, issueId, db, owner } = t, anna = randomUUID();
    await db.insert(authUsers).values({ id: anna, name: "Anna", email: `${anna}@example.test`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: anna, principalType: "user", status: "active", membershipRole: "owner" });
    const peer = await t.otherServer(), words = `Check invoice ${randomUUID()} in April.`;
    await t.say("Check March.", {}, peer.wakeup);
    const [first] = await t.drain();
    await db.update(issues).set({ status: "in_progress", completedAt: null }).where(eq(issues.id, issueId));
    let annas!: { id: string }, second!: string;
    expect(peer.child.kill("SIGSTOP")).toBe(true); // Its conversation stays warm across both waits.
    try {
      const leave = await takePlace();
      await withFreePlaces(0, async () => {
        for (const [author, body] of [[owner, words], [anna, WITHDRAWN]] as const) {
          annas = await issueService(db).addComment(issueId, body, { userId: author });
          await wakeFor("issue_commented", "issue.comment", "user", author, { commentId: annas.id, mutation: "comment" });
        }
      });
      await leave();
      const [, original] = await t.drain();
      await pause("pause");
      await take(db, original!.id, 660);
      expect((await row(original!.id)).status).toBe("failed");
      await startWorkers();
      await pause("resume");
      await t.heartbeat.resumeQueuedRuns();
      await expect.poll(async () => {
        second = (await t.runs())[2]?.id ?? "";
        return second && (await finalization(second))?.failureDetail;
      }, { timeout: 150_000 }).toMatchObject({ waitingForOwner: { runId: first!.id } });
      await holdTimer(second);
      await openDependency();
      await issueService(db).tombstoneComment(annas.id, { actorType: "user", userId: anna });
      for (let i = 0; i < 3; i++) expect(await look(second)).toBe("running");
      expect(await preparedAgain(second), "once for one change").toBe(1);
    } finally { peer.child.kill("SIGCONT"); }
    await expect.poll(async () => (await finalization(first!.id)).failureDetail, { timeout: 45_000 }).toMatchObject({ warmSessionClosed: {} });
    await turnEnds(second);
    expect((await row(second)).status, second).toBe("succeeded");
    expect(await t.heard(words)).toBe(1);
    expect(await t.heard(WITHDRAWN), "Anna took hers back").toBe(0);
  }, 300_000);

  boxIt("parks the message instead of offering it again if the replacement also waits and fails", async () => {
    const { second, comment } = await runWaits("in_progress", true);
    // The claim has the receipt that got a replacement through the queue.
    await t.db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || ${JSON.stringify({
      handedBackInput: { sourceRunId: (await t.runs())[0]!.id, status: "in_progress", statusVersion: 0, lastStatusDecisionId: null },
    })}::jsonb` }).where(eq(agentWakeupRequests.id, second.wakeupRequestId!));
    await pause("pause");
    await take(t.db, second.id, 660);
    await expectParked(second.id, comment.id);
  }, 200_000);

  async function expectParked(runId: string, commentId: string) {
    const [saved] = await t.db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${runId}`));
    expect(saved).toMatchObject({ status: "deferred_issue_execution", runId: null, payload: {
      preDispatchInputOnly: true, _paperclipWakeContext: { wakeCommentIds: [commentId] },
    } });
    expect(await t.heard(WORDS)).toBe(0);
    const comments = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    expect(comments.filter(c => c.body.includes("Send a new message to try again"))).toHaveLength(1);
  }

  boxIt.each(["opens again", "stays shut"])("uses all attempts with an open dependency; the test agent's directory %s", async how => {
    const waiting = await runWaits("in_progress", true, "comment", true), { second } = waiting;
    const directory = dirname(t.agentFiles);
    const mode = (await stat(directory)).mode & 0o777;
    await chmod(directory, 0);
    try {
      await startWorkers();
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, second.id));
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      await expect.poll(async () => (await t.runs())[1]!.status, { timeout: 150_000, interval: 100 }).not.toBe("running");
      const run = (await t.runs())[1]!;
      expect([run.status, run.errorCode, run.contextSnapshot?.resumePreparationHandBacks]).toEqual(["failed", "adapter_failed", 3]);
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      expect(task!.status).toBe("in_progress");
      expect(task!.executionRunId).not.toBe(second.id);
      if (how === "stays shut") {
        const recovery = t.heartbeat.registerIssueStateRecoveryWork(coordinator, () => true);
        workers.push(recovery);
        await recovery.ready;
        await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 110_000, interval: 250 }).toBe("failed");
        await t.heartbeat.drainActiveRunExecutions();
        const runs = await t.runs();
        expect(runs).toHaveLength(3);
        await expectParked(runs[2]!.id, waiting.comment.id);
        return;
      }
    } finally {
      await chmod(directory, mode);
    }
    await answered(waiting);
  }, 300_000);

  /** A finished task's report to this conversation, held while the conversation's turn has not reached the provider. */
  async function heldReport() {
    const taskId = randomUUID(), { companyId } = t;
    await t.db.insert(issues).values({ id: taskId, companyId, title: "Close April", status: "done", responsibleUserId: t.owner });
    await t.db.insert(chatTaskHandoffs).values({ taskId, companyId, conversationId: t.issueId, agentId: t.agentId, sessionGeneration: 0 });
    const [report] = await t.db.insert(chatCompletionDeliveries).values({ companyId, taskId, statusVersion: 1, error: "chat_completion_held",
      nextAttemptAt: new Date(Date.now() + 3_600_000) }).returning();
    return async () => {
      const [now] = await t.db.select().from(chatCompletionDeliveries).where(eq(chatCompletionDeliveries.id, report!.id));
      return { held: now!.error !== null, due: now!.nextAttemptAt.getTime() <= Date.now() };
    };
  }
  const row = async (runId: string) => (await t.runs()).find(r => r.id === runId)!;
  /** What a run leaves behind: a whole log from the moment it is seen as failed, its real failure, and a closed trace. */
  async function expectRecord(runId: string, failure: RegExp, inAttempt: boolean, ended: () => Promise<void>) {
    let first = await row(runId);
    await expect.poll(async () => {
      if (first.status === "running") first = await row(runId);
      return first.status;
    }, { timeout: 100_000, interval: 10 }).not.toBe("running");
    await ended();
    const read = async () => { let text = "", offset: number | undefined = 0;
      while (offset !== undefined) { const page = await t.heartbeat.readLog(runId, { offset }); text += page.content; offset = page.nextOffset; }
      return text; };
    const text = await read();
    expect.soft(first.status).toBe("failed");
    expect.soft(text.length, "the run wrote a log").toBeGreaterThan(0);
    if (inAttempt) expect.soft({ bytes: first.logBytes, sha256: first.logSha256 }).toEqual({ bytes: Buffer.byteLength(text), sha256: createHash("sha256").update(text).digest("hex") });
    // A re-check can run on another server than the one that wrote the log. It leaves the log open, and every line can be read.
    else expect.soft(first.logBytes).toBeNull();
    expect.soft(first.error).toMatch(failure);
    expect.soft(first.contextSnapshot?.resumePreparationExhausted).toBe(true);
    const events = async (type: string) => (await t.db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, runId), eq(heartbeatRunEvents.eventType, type)))).map(e => e.message);
    if (inAttempt) await expect.poll(() => events("error"), { timeout: 20_000 }).toEqual([expect.stringMatching(failure)]);
    expect.soft(first.executionStatusDeliveryId, "open pages are told").not.toBeNull();
    await expect.poll(async () => (await t.db.select({ status: providerTraceRecords.status }).from(providerTraceRecords).where(eq(providerTraceRecords.runId, runId)))
      .map(r => r.status), { timeout: 40_000, interval: 250 }).toEqual([expect.not.stringMatching("capturing")]);
    await t.heartbeat.drainActiveRunExecutions();
    expect.soft(await read(), "nothing comes after the end").toBe(text);
  }
  boxIt.each([
    ["failed preparation", "exhausted"], ["failed preparation", "bound"], ["failed preparation", "bound, in the re-check"],
    ["busy files", "exhausted"], ["busy files", "bound"],
  ] as const)("leaves a whole record, and hands the trace setting on, when it ends by itself after %s (%s)", async (how, end) => {
    const waiting = await runWaits("in_progress", false, "comment", true), { second } = waiting;
    const debug = { providerTrace: "raw" };
    await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, debug,
      ...(end === "exhausted" ? { resumePreparationHandBacks: 3, agentDirectoryBusyDeferrals: 30 } : {}) } }).where(eq(heartbeatRuns.id, second.id));
    // A claim that came back names the same wait in its history.
    const overdue = async () => {
      const { since } = (await waiting.claim()).failureDetail!.waitingForOwner as { since: string }, long = new Date(Date.now() - 601_000).toISOString();
      await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0),
        failureDetail: sql`replace(${nativeRunFinalizations.failureDetail}::text, ${since}, ${long})::jsonb`,
        recoveryHistory: sql`replace(${nativeRunFinalizations.recoveryHistory}::text, ${since}, ${long})::jsonb` }).where(eq(nativeRunFinalizations.runId, second.id));
    };
    await t.db.update(heartbeatRuns).set({ executionStatusDeliveryId: null }).where(eq(heartbeatRuns.id, second.id));
    if (end === "bound") await overdue();
    else await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, second.id));
    const directory = dirname(t.agentFiles), mode = (await stat(directory)).mode & 0o777;
    let signalLocked!: () => void, release!: () => void;
    const locked = new Promise<void>(resolve => { signalLocked = resolve; });
    const held = new Promise<void>(resolve => { release = resolve; });
    const previousMode = process.env.PAPERCLIP_EPHEMERAL_SERVER;
    const holder = how === "busy files" ? t.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`agent-directory:${t.companyId}:${t.agentId}`}, 0))`);
      signalLocked();
      await held;
    }) : null;
    if (holder) {
      await Promise.race([locked, holder]);
      process.env.PAPERCLIP_EPHEMERAL_SERVER = "true"; // Remote copies on disposable servers use the database lock.
    }
    const free = async () => {
      if (previousMode === undefined) delete process.env.PAPERCLIP_EPHEMERAL_SERVER;
      else process.env.PAPERCLIP_EPHEMERAL_SERVER = previousMode;
      release();
      await holder;
      await chmod(directory, mode);
    };
    if (how === "failed preparation") await chmod(directory, 0);
    try {
      await startWorkers();
      const failure = how === "busy files" ? /still using its files/ : /EACCES|permission/i;
      const ended = end === "bound, in the re-check" ? null : expectRecord(second.id, failure, true, free);
      await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
      if (!ended) {
        await expect.poll(async () => (await waiting.claim()).failureCode, { timeout: 40_000, interval: 50 }).toBe("resume_preparation_failed");
        await pause("pause");
        await t.heartbeat.drainActiveRunExecutions();
        await expect.poll(async () => {
          if ((await waiting.claim()).phase === "retryable_failure") await overdue();
          await take(t.db, second.id, 0);
          return (await row(second.id)).status;
        }, { timeout: 40_000, interval: 250 }).toBe("failed");
      }
      await (ended ?? expectRecord(second.id, failure, false, free));
    } finally { await free(); }
    if (end === "bound, in the re-check") await pause("resume");
    await answered(waiting);
    expect((await t.runs())[2]!.contextSnapshot?.debug).toEqual(debug);
  }, 300_000);

  boxIt.each([false, true])("keeps a chat file through two failed waits, without crossing a reset (reset: %s)", async reset => {
    await setup(false);
    const { companyId, agentId, issueId, db, owner } = t;
    const generation = { conversationSessionGeneration: 0 };
    await db.update(issues).set({ conversationAgentId: agentId, conversationUserId: owner, conversationState: "active" }).where(eq(issues.id, issueId));
    const other = await t.otherServer();
    await t.say("Check March.", generation, other.wakeup);
    const [first] = await t.drain();
    expect(first!.status).toBe("succeeded");
    const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: owner, body: WORDS }).returning();
    const file = await getStorageService().putFile({ companyId, namespace: "attachments", originalFilename: "april.csv",
      contentType: "text/csv", body: Buffer.from("amount\n14\n") });
    const [asset] = await db.insert(assets).values({ companyId, ...file }).returning();
    await db.insert(issueAttachments).values({ companyId, issueId, assetId: asset!.id, issueCommentId: comment!.id });

    // Start at a stored first wait. Its real re-check creates the wake for the second wait on the live remote owner.
    const runId = randomUUID(), wait = "native_controller_recovery_waiting_for_owner";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, nativeSessionId: first!.nativeSessionId,
      scopeKind: "issue", runtimeMode: "native", status: "running", invocationSource: "automation", responsibleUserId: owner,
      contextSnapshot: { issueId, wakeCommentId: comment!.id, ...generation }, runnerProfileJson: { nativeExecutionInput: first!.runnerProfileJson!.nativeExecutionInput } });
    await db.update(issues).set({ status: "in_progress", completedAt: null, executionRunId: runId }).where(eq(issues.id, issueId));
    const finalization = async (id: string) => (await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, id)))[0];
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "retryable_failure", recoveryState: "resuming_session",
      failureCode: wait, failureDetail: { originalFailureCode: wait, recoveryMode: "same_session_resume", providerSessionEstablished: false,
        providerEventsExist: false, waitingForOwner: { runId: first!.id, controllerBootId: (await finalization(first!.id))!.controllerBootId,
          since: new Date().toISOString() } } });
    const saved = async (id: string) => (await db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${id}`)))[0];
    await pause("pause");
    await take(db, runId, 660);
    expect(await row(runId)).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect.soft((await saved(runId))?.payload).toMatchObject({ _paperclipWakeContext: generation });
    await startWorkers();
    await pause("resume");
    await expect.poll(async () => {
      const third = (await t.runs())[2];
      if (third) return (await finalization(third.id))?.failureDetail;
    }, { timeout: 40_000 }).toMatchObject({ waitingForOwner: {} });
    const third = (await t.runs())[2]!;
    await pause("pause");
    await expect.poll(async () => (await finalization(first!.id))!.failureDetail, { timeout: 30_000 }).toMatchObject({ warmSessionClosed: {} });
    await take(db, third.id, 660);
    expect(await row(third.id)).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect.soft((await saved(third.id))?.payload).toMatchObject({ preDispatchInputOnly: true,
      _paperclipWakeContext: { ...generation, wakeCommentIds: [comment!.id] } });
    await pause("resume");
    if (reset) {
      await t.say("/new", generation);
      await t.drain();
    }
    const next = "Now check May.";
    await t.say(next, { conversationSessionGeneration: reset ? 1 : 0 });
    await t.drain();
    await expect.poll(() => t.heard(next), { timeout: 45_000 }).toBe(1);
    expect.soft(await t.heard(WORDS)).toBe(reset ? 0 : 1);
    expect(await t.heard("april.csv")).toBe(reset ? 0 : 1);
  }, 200_000);

  boxIt("publishes the diagnostic before handing the run to a reader even on a slow store", async () => {
    const marker = "Enabled run-scoped skills from issue mentions:";
    const atPublication: string[] = [];
    beforePut = async (path, bytes) => {
      if (!bytes.includes(marker)) return;
      const run = (await t.runs()).find(r => path.includes(r.id));
      if (!run) return;
      const [owner] = await t.db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, run.id));
      atPublication.push(owner!.phase);
    };
    const { second, firstRead } = await runWaits("in_progress", false, "comment", false, "diagnostic");
    expect.soft(firstRead!.content).toContain(marker);
    expect(firstRead!.content).toEqual((await t.heartbeat.readLog(second.id, { offset: 0 })).content);
    expect(atPublication).toEqual(["observed"]);
    // A later case drains this database too. Finish the waiting run while its own model is installed.
    beforePut = undefined;
    await startsAgain(second.id);
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await row(second.id)).status, { timeout: 60_000 }).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
  }, 200_000);

  boxIt("keeps the server's own lines when the store refuses the final attempt", async () => {
    const { second } = await runWaits("in_progress", false, "comment", true, "diagnostic");
    const refused: { ts: string; chunk: string }[] = [];
    beforePut = async (path, bytes) => {
      if (!path.includes(second.id) || path.endsWith("/head.json")) return;
      const lines = bytes.toString().split("\n").filter(line => line.startsWith('{"ts"')).map(line => JSON.parse(line));
      if (!lines.length) return;
      refused.push(...lines.filter(line => line.chunk.startsWith("[paperclip")));
      return "refuse";
    };
    await startsAgain(second.id);
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await row(second.id)).status, { timeout: 60_000 }).toBe("succeeded");
    beforePut = undefined;
    expect(await t.heard(WORDS)).toBe(1);
    expect(refused.length, "the store refused a server line").toBeGreaterThan(0);
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, second.id));
    for (const { ts, chunk } of refused) {
      const count = refused.filter(line => line.ts === ts && line.chunk === chunk).length;
      expect.soft(events.filter(event => event.payload?.ts === ts && event.message === chunk.trimEnd()), chunk.slice(0, 80)).toHaveLength(count);
    }
    const completed = await row(second.id);
    const diagnostics = [completed.stdoutExcerpt, completed.stderrExcerpt].flatMap(text =>
      text?.split("\n").filter(line => line.startsWith("[paperclip-runner]")) ?? []);
    for (const line of diagnostics) expect.soft(events.some(event => event.message === line.trimEnd()), line.slice(0, 80)).toBe(true);
  }, 200_000);

  async function refuseDiagnosticEvents(failFirstRow: boolean, agentId = t.agentId) {
    const key = agentId.replaceAll("-", "");
    const attempts = sql.identifier("events_" + key), writes = sql.identifier("writes_" + key);
    // Sequences count attempts even in a transaction which rolls back. Affect only this fixture's agent.
    await t.db.execute(sql`create sequence ${attempts}`);
    await t.db.execute(sql`create sequence ${writes}`);
    await t.db.execute(sql`create function ${attempts}() returns trigger language plpgsql as $$
      begin perform nextval('events_${sql.raw(key)}'); raise exception 'diagnostic refused'; end $$`);
    await t.db.execute(sql`create trigger ${attempts} before insert on heartbeat_run_events for each row
      when (new.agent_id = '${sql.raw(agentId)}' and new.payload->>'reason' in ('log_line_not_in_log', 'log_lines_dropped')) execute function ${attempts}()`);
    if (failFirstRow) {
      await t.db.execute(sql`create function ${writes}() returns trigger language plpgsql as $$
        begin if nextval('writes_${sql.raw(key)}') = 1 then raise exception 'run result refused'; end if; return new; end $$`);
      await t.db.execute(sql`create trigger ${writes} before update on heartbeat_runs for each row
        when (new.agent_id = '${sql.raw(agentId)}' and new.result_json ? 'refusedLogLines' and old.result_json->'refusedLogLines' is null)
        execute function ${writes}()`);
    }
    return {
      tried: async () => (await t.db.execute(sql`select is_called from ${attempts}`))[0]!.is_called,
      writes: async () => Number((await t.db.execute(sql`select last_value from ${writes}`))[0]!.last_value),
    };
  }

  type RefusedLine = { ts: string; chunk: string; stream: string };
  async function expectSavedLine(id: string, { ts, chunk, stream }: RefusedLine) {
    const run = await t.heartbeat.getRun(id);
    const lines = Object.values(run?.resultJson?.refusedLogLines ?? {}).flat();
    expect.soft(lines.filter(line => line.ts === ts && line.stream === stream && line.chunk === chunk), id).toHaveLength(1);
  }

  /** A colleague's ordinary program prints. The store refuses its first line, and that closes the log for all that follow. */
  async function printsAfterRefusal(blocks: number, eventsRefused = false) {
    await setup(false);
    const { db, companyId } = t, agentId = randomUUID(), cwd = dirname(t.controller), script = join(cwd, `print-${agentId}.cjs`);
    await writeFile(script, `const { existsSync } = require("node:fs");
process.stdout.write("first line\\n");
const wait = setInterval(() => {
  if (!existsSync(${JSON.stringify(`${script}.refused`)})) return;
  clearInterval(wait);
  for (let i = 0; i < ${blocks}; i++) process.stdout.write("line " + i + " " + "abcdefghij ".repeat(500) + "\\n");
  process.stdout.write("The invoice is paid.\\n");
}, 10);
`);
    await db.insert(agents).values({ id: agentId, companyId, name: "Printer", role: "engineer", status: "active", adapterType: "process",
      adapterConfig: { command: process.execPath, args: [script], cwd }, runtimeConfig: {}, permissions: {} });
    if (eventsRefused) await refuseDiagnosticEvents(false, agentId);
    let refused = false;
    beforePut = async (path, bytes) => {
      if (refused || !path.includes(agentId) || path.endsWith("/head.json") || !bytes.includes("first line")) return;
      refused = true;
      await writeFile(`${script}.refused`, "");
      return "refuse";
    };
    await t.heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner });
    await t.heartbeat.resumeQueuedRuns();
    await t.heartbeat.drainActiveRunExecutions();
    expect(refused).toBe(true);
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
    return { run: run!, events: await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run!.id)) };
  }

  boxIt.each([false, true])("ends a run with its own result when the log refused more than it can keep, and says so (events refused too: %s)", async eventsRefused => {
    const { run, events } = await printsAfterRefusal(400, eventsRefused);
    expect(run, run.id).toMatchObject({ status: "succeeded", exitCode: 0, errorCode: null });
    expect(run.stdoutExcerpt).toContain("The invoice is paid.");
    const kept = [...events.map(event => ({ reason: event.payload?.reason, text: event.message ?? "" })),
      ...Object.values(run.resultJson?.refusedLogLines ?? {}).flat().map(line => ({ reason: "in the result", text: line.chunk }))];
    expect(kept.filter(({ text }) => text.startsWith("Run log is incomplete")).map(({ reason }) => reason)).toEqual([eventsRefused ? "in the result" : "log_lines_dropped"]);
    expect(kept.some(({ text }) => text.includes("line 0 abcdefghij")), "the first lines are kept").toBe(true);
  }, 200_000);

  boxIt("deletes the lines a log refused with the content of the connection that the run used, and counts none as work", async () => {
    const { run, events } = await printsAfterRefusal(4);
    const { db, companyId } = t;
    expect(events.filter(event => event.payload?.reason === "log_line_not_in_log").map(event => event.message).join("\n"), run.id).toContain("The invoice is paid.");
    expect.soft(run.livenessReason, "its process, and no printed line, counts as a step of the work").toContain(", 1 tool/action event(s)");
    const [application] = await db.insert(toolApplications).values({ companyId, name: "Ledger", type: "mcp_http" }).returning();
    const [connection] = await db.insert(toolConnections).values({ companyId, applicationId: application!.id, name: "Ledger", uid: randomUUID(),
      transport: "mcp_remote", status: "active" }).returning();
    await db.insert(toolInvocations).values({ companyId, connectionId: connection!.id, runId: run.id, toolName: "read_invoice", status: "succeeded" });
    const deletion = createConnectionContentDeletion(db, { runLogStore: getRunLogStore });
    await deletion.request(connection!, { actorType: "user", actorId: t.owner });
    // As its worker does: an open log can only be removed half a minute after it was marked.
    await expect.poll(async () => {
      await deletion.processPending(new AbortController().signal).catch(() => undefined);
      return (await deletion.latestDeletion(connection!))?.status;
    }, { timeout: 90_000, interval: 1_000 }).toBe("completed");
    const left = [...await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)), ...await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id))];
    expect(left).toHaveLength(events.length + 1);
    for (const words of ["first line", "abcdefghij", "The invoice is paid."]) expect.soft(JSON.stringify(left), words).not.toContain(words);
  }, 200_000);

  boxIt.each([false, true])("keeps the original line and answers once after busy files and two refusals (first row refused: %s)", async failFirstRow => {
    await setup(true);
    await t.say("Check March.");
    const [first] = await t.drain();
    expect(first!.status).toBe("succeeded");
    const skill = await companySkillService(t.db).createLocalSkill(t.companyId, { name: `Ledger ${randomUUID().slice(0, 8)}`, markdown: "# Ledger" });
    await t.db.update(issues).set({ description: `Use [/skill](${buildSkillMentionHref(skill.id, skill.slug)}).` }).where(eq(issues.id, t.issueId));
    const words = `${WORDS} Use invoice ${randomUUID()}.`;
    const probe = await refuseDiagnosticEvents(failFirstRow);
    const refused: RefusedLine[] = [];
    beforePut = async (_path, bytes) => {
      if (!bytes.includes("Enabled run-scoped skills from issue mentions:")) return;
      for (const line of bytes.toString().trim().split("\n")) if (line.includes("Enabled run-scoped skills")) refused.push(JSON.parse(line));
      return "refuse";
    };
    const previous = process.env.PAPERCLIP_EPHEMERAL_SERVER;
    try {
      process.env.PAPERCLIP_EPHEMERAL_SERVER = "true";
      await t.db.transaction(async tx => {
        await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`agent-directory:${t.companyId}:${t.agentId}`}, 0))`);
        await t.say(words);
        await t.heartbeat.resumeQueuedRuns();
        // Release the files as soon as preparation has met the lock, before the old session needs to save them.
        await expect.poll(probe.tried,
          { timeout: 40_000 }).toBe(true);
      });
      await t.heartbeat.drainActiveRunExecutions();
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_EPHEMERAL_SERVER;
      else process.env.PAPERCLIP_EPHEMERAL_SERVER = previous;
      beforePut = undefined;
    }
    const [, busy, retry] = await t.runs();
    expect(busy).toMatchObject({ status: "cancelled", errorCode: "agent_directory_busy" });
    expect(retry).toMatchObject({ status: "scheduled_retry", retryOfRunId: busy!.id });
    expect(await t.heard(words)).toBe(0);
    expect(refused).toHaveLength(1);
    await expectSavedLine(busy!.id, refused[0]!);
    if (failFirstRow) expect(await probe.writes()).toBe(2);
    await startWorkers();
    await t.heartbeat.promoteDueScheduledRetries(new Date(retry!.scheduledRetryAt!.getTime() + 1));
    await expect.poll(async () => (await t.runs()).slice(2).map(run => run.status), { timeout: 90_000 }).toEqual(["succeeded"]);
    expect(await t.heard(words)).toBe(1);
    await expectSavedLine(busy!.id, refused[0]!);
  }, 200_000);

  boxIt.each(["failed preparation", "final turn"])("keeps a line refused by both stores through the answer after %s", async when => {
    const { second, claim } = await runWaits("in_progress", false, "comment", true, "diagnostic");
    const preparing = when === "failed preparation";
    const probe = await refuseDiagnosticEvents(true);
    const refused: RefusedLine[] = [];
    beforePut = async (path, bytes) => {
      if (!path.includes(second.id) || !bytes.includes("Enabled run-scoped skills from issue mentions:")) return;
      for (const line of bytes.toString().trim().split("\n")) if (line.includes("Enabled run-scoped skills")) refused.push(JSON.parse(line));
      return "refuse";
    };
    const open = preparing ? await shutFolder() : undefined;
    try {
      await startsAgain(second.id);
      await t.heartbeat.drainActiveRunExecutions();
      if (preparing) {
        expect((await claim()).failureCode, second.id).toBe("resume_preparation_failed");
        expect(await t.heard(WORDS)).toBe(0);
        expect(await probe.writes()).toBe(2);
      }
    } finally { await open?.(); beforePut = undefined; }
    expect(await probe.tried()).toBe(true);
    if (!preparing) expect(await probe.writes()).toBe(2);
    expect(refused).toHaveLength(1);
    await expectSavedLine(second.id, refused[0]!);
    if (preparing) await startsAgain(second.id);
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await row(second.id)).status, { timeout: 60_000 }).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    await expectSavedLine(second.id, refused[0]!);
  }, 200_000);

  boxIt.each(["the first wait", "a failed preparation"])("keeps every line that the store refused when the run is handed on after %s", async when => {
    // A later attempt can write the same words again: a line is known by its time too.
    const refused = new Map<string, { ts: string; chunk: string }>();
    const refuseLines = async (path: string, bytes: Buffer) => {
      const run = (await t.runs())[1];
      if (!run || !path.includes(run.id) || path.endsWith("/head.json")) return;
      const lines = bytes.toString().split("\n").filter(line => line.startsWith('{"ts"')).map(line => JSON.parse(line) as { ts: string; chunk: string });
      if (lines.length) { for (const line of lines) refused.set(line.ts + line.chunk, line); return "refuse" as const; }
    };
    if (when === "the first wait") beforePut = refuseLines;
    const waiting = await runWaits("in_progress", false, "comment", true, "diagnostic"), { second, claim } = waiting;
    if (when === "a failed preparation") {
      beforePut = refuseLines;
      const open = await shutFolder();
      try {
        await startsAgain(second.id);
        await t.heartbeat.drainActiveRunExecutions();
        await expect.poll(async () => (await claim()).failureCode, { timeout: 40_000, interval: 50 }).toBe("resume_preparation_failed");
      } finally { await open(); }
    }
    beforePut = undefined; // The store takes writes again.
    expect(refused.size, "the store refused log lines").toBeGreaterThan(0);
    await startsAgain(second.id);
    await t.heartbeat.drainActiveRunExecutions();
    await expect.poll(async () => (await row(second.id)).status, { timeout: 60_000 }).toBe("succeeded");
    expect(await t.heard(WORDS)).toBe(1);
    let log = "", offset: number | undefined = 0;
    while (offset !== undefined) { const page = await t.heartbeat.readLog(second.id, { offset }); log += page.content; offset = page.nextOffset; }
    const events = await t.db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, second.id));
    for (const { ts, chunk } of refused.values()) expect.soft(log.split("\n").some(line => line.includes(JSON.stringify(ts)) && line.includes(JSON.stringify(chunk)))
      || events.some(event => event.payload?.ts === ts && event.message === chunk.trimEnd()), chunk.slice(0, 200)).toBe(true);
  }, 200_000);

  boxIt.each([["taken", 0], ["expired", 0], ["rollback", 1], ["rollback", 3]] as const)("respects the claim through the status commit: %s, commits refused: %s", async (change, refused) => {
    const { second, claim } = await runWaits("in_progress", false, "comment", true);
    await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, resumePreparationHandBacks: 3 } })
      .where(eq(heartbeatRuns.id, second.id));
    const other = `other:resume:${randomUUID()}`;
    let intercepted = false;
    // The failure decision has been made. While the log closes, change the claim on another connection.
    beforePut = async (path, bytes) => {
      if (intercepted || !path.endsWith(`/${second.id}/head.json`) || !JSON.parse(bytes.toString()).closed) return;
      intercepted = true;
      if (change !== "rollback") await t.db.update(nativeRunFinalizations).set(change === "expired"
        ? { leaseExpiresAt: new Date(0) } : { leaseOwner: other, leaseExpiresAt: new Date(Date.now() + 120_000) })
        .where(eq(nativeRunFinalizations.runId, second.id));
    };
    if (change === "rollback") {
      // Reject the first commits after all the writes (including the receipt). A sequence survives the rollback. Only this run
      // counts: the reaper can end one that an earlier case left running.
      await t.db.execute(sql`drop function if exists reject_one_end() cascade`);
      await t.db.execute(sql`drop sequence if exists refuse_first_end`);
      await t.db.execute(sql`create sequence refuse_first_end`);
      await t.db.execute(sql`create function reject_one_end() returns trigger language plpgsql as $$
        begin if nextval('refuse_first_end') <= ${sql.raw(String(refused))} then raise exception 'status commit refused'; end if; return new; end $$`);
      await t.db.execute(sql`create constraint trigger reject_one_end after update on heartbeat_runs deferrable initially deferred
        for each row when (new.id = '${sql.raw(second.id)}' and old.status = 'running' and new.status = 'failed') execute function reject_one_end()`);
    }
    const report = await heldReport(), open = await shutFolder();
    try {
      await startsAgain(second.id);
      await t.heartbeat.drainActiveRunExecutions();
    } finally { await open(); }
    expect(intercepted).toBe(true);
    // Only the committed end lets the report go, and no other run ends here.
    expect.soft(await report()).toEqual(change === "rollback" ? { held: false, due: true } : { held: true, due: false });
    const run = await row(second.id);
    const receipts = await t.db.select().from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${second.id}`));
    if (change === "rollback") {
      const [writes] = await t.db.execute<{ count: number }>(sql`select last_value::integer as count from refuse_first_end`);
      expect(writes.count, "each refused end rolled back and the next one was committed").toBe(refused + 1);
      expect(run.status).toBe("failed");
      expect(receipts).toHaveLength(1);
      expect.soft(run.error).toMatch(/EACCES|permission/i);
      expect(run.logSha256).not.toBeNull();
    } else {
      expect(run.status).toBe("running");
      expect(receipts).toHaveLength(0);
      if (change === "taken") expect((await claim()).leaseOwner).toBe(other);
    }
  }, 200_000);

  boxIt.each(["tries used up", "deadline reached"])("seals the trace after Stop while the last try closes its log (%s)", async how => {
    const { second, claim } = await runWaits("in_progress", false, "comment", true);
    await t.db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, debug: { providerTrace: "raw" },
      resumePreparationHandBacks: how === "tries used up" ? 3 : 0 } }).where(eq(heartbeatRuns.id, second.id));
    if (how === "deadline reached") {
      const { since } = (await claim()).failureDetail!.waitingForOwner as { since: string };
      const past = new Date(Date.now() - 601_000).toISOString();
      await t.db.update(nativeRunFinalizations).set({ failureDetail: sql`replace(${nativeRunFinalizations.failureDetail}::text, ${since}, ${past})::jsonb`,
        recoveryHistory: sql`replace(${nativeRunFinalizations.recoveryHistory}::text, ${since}, ${past})::jsonb` }).where(eq(nativeRunFinalizations.runId, second.id));
    }
    const trace = async () => (await t.db.select().from(providerTraceRecords).where(eq(providerTraceRecords.runId, second.id)))[0];
    let stop: Promise<unknown> | undefined, during: string | undefined;
    beforePut = async (path, bytes) => {
      if (stop || !path.endsWith(`/${second.id}/head.json`) || path.includes("trace") || !JSON.parse(bytes.toString()).closed) return;
      during = (await trace())?.status;
      stop = t.heartbeat.cancelRun(second.id, "Cancelled by a user").then(r => r?.status, () => "stop failed");
      await expect.poll(async () => (await row(second.id)).status, { timeout: 10_000 }).toBe("cancelled")
        .catch(error => { stop = Promise.resolve(String(error)); });
    };
    const worker = registerProviderTraceRetentionWork(t.db, coordinator, () => true);
    workers.push(worker);
    await worker.ready;
    const open = await shutFolder();
    try { await startsAgain(second.id); await t.heartbeat.drainActiveRunExecutions(); } finally { await open(); }
    expect(during).toBe("capturing");
    expect(await stop).toBe("cancelled");
    expect(await row(second.id)).toMatchObject({ status: "cancelled", errorCode: "cancelled" });
    expect(await t.heard(WORDS)).toBe(0);
    expect(await trace(), second.id).toMatchObject({ status: "incomplete", reason: "cancelled",
      digest: `sha256:${createHash("sha256").update("").digest("hex")}`, byteCount: 0 });
  }, 200_000);

  boxIt.each(["right after the timeout", "right after the timeout, and no message goes back", "while its log closes", "between two refused writes"])("lets a person's Stop end a run whose wait for the owner is over, though the Stop broke off after its request (%s)", async when => {
    await setup(false);
    const { db } = t, peer = await t.otherServer();
    await t.say("Check March.", {}, peer.wakeup);
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    expect(peer.child.kill("SIGSTOP")).toBe(true); // It keeps the conversation past the bound.
    let second!: Awaited<ReturnType<typeof row>>;
    try {
      if (when.endsWith("no message goes back")) {
        await db.update(issues).set({ status: "in_review", completedAt: null }).where(eq(issues.id, t.issueId));
        await t.heartbeat.wakeup(t.agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", requestedByActorType: "user", requestedByActorId: t.owner,
          payload: { issueId: t.issueId }, contextSnapshot: { issueId: t.issueId, taskId: t.issueId, debug: { providerTrace: "raw" } } });
      } else await t.say(WORDS, { debug: { providerTrace: "raw" } });
      second = (await t.drain())[1]!;
      const { failureDetail } = await finalization(second.id);
      expect(failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
      const { since } = failureDetail!.waitingForOwner as { since: string }, past = new Date(Date.now() - 601_000).toISOString();
      await db.update(nativeRunFinalizations).set({ failureDetail: sql`replace(${nativeRunFinalizations.failureDetail}::text, ${since}, ${past})::jsonb`,
        recoveryHistory: sql`replace(${nativeRunFinalizations.recoveryHistory}::text, ${since}, ${past})::jsonb` }).where(eq(nativeRunFinalizations.runId, second.id));
      // The database refuses the Stop's second write, once. Until then it also refuses the run's failure.
      const id = sql.raw(second.id);
      await db.execute(sql`drop function if exists break_stop() cascade`);
      await db.execute(sql`drop function if exists refuse_failure() cascade`);
      await db.execute(sql`drop sequence if exists stop_broken`);
      await db.execute(sql`drop sequence if exists failure_refused`);
      await db.execute(sql`create sequence stop_broken`);
      await db.execute(sql`create sequence failure_refused`);
      await db.execute(sql`create function break_stop() returns trigger language plpgsql as $$
        begin if nextval('stop_broken') = 1 then raise exception 'stop broke off'; end if; return new; end $$`);
      await db.execute(sql`create trigger break_stop before update on heartbeat_runs for each row when (new.id = '${id}' and new.status = 'running'
        and old.result_json->'executionCancellation'->>'state' = 'requested' and not old.result_json ? 'cancellation' and new.result_json ? 'cancellation')
        execute function break_stop()`);
      await db.execute(sql`create function refuse_failure() returns trigger language plpgsql as $$
        begin if not (select is_called from stop_broken) then perform nextval('failure_refused'); raise exception 'status commit refused'; end if; return new; end $$`);
      await db.execute(sql`create constraint trigger refuse_failure after update on heartbeat_runs deferrable initially deferred
        for each row when (new.id = '${id}' and old.status = 'running' and new.status = 'failed') execute function refuse_failure()`);
      const called = async (name: string) => (await db.execute<{ is_called: boolean }>(sql`select is_called from ${sql.raw(name)}`))[0]!.is_called;
      const stops = () => t.heartbeat.cancelRun(second.id, "Cancelled by a user", { resultJson: { cancelledByActorType: "user", cancelledByUserId: t.owner } })
        .then(run => `answered ${run?.status}`, () => "broke off");
      let stop: string | undefined;
      if (when === "while its log closes") beforePut = async (path, bytes) => {
        if (stop || !path.endsWith(`/${second.id}/head.json`) || path.includes("trace") || !JSON.parse(bytes.toString()).closed) return;
        stop = "sent";
        stop = await stops();
      };
      if (when.startsWith("right after the timeout")) {
        // The attempt waits at its first write after the timeout, before that write takes a row.
        await db.execute(sql`drop function if exists hold_after_timeout() cascade`);
        await db.execute(sql`drop sequence if exists after_timeout`);
        await db.execute(sql`create sequence after_timeout`);
        await db.execute(sql`create function hold_after_timeout() returns trigger language plpgsql as $$
          begin
            if exists (select from native_run_finalizations where run_id = '${id}' and failure_code = 'native_warm_owner_handover_timeout')
              and not (select is_called from after_timeout) then
              perform nextval('after_timeout');
              perform pg_advisory_xact_lock(3573, 1);
            end if;
            return null;
          end $$`);
        await db.execute(sql`create trigger hold_after_timeout before update of execution_control_deadline_at on heartbeat_runs
          for each statement execute function hold_after_timeout()`);
        let attempt!: Promise<unknown>;
        await db.transaction(async tx => {
          await tx.execute(sql`select pg_advisory_xact_lock(3573, 1)`);
          attempt = startsAgain(second.id);
          await expect.poll(() => called("after_timeout"), { timeout: 45_000, interval: 25 }).toBe(true);
          stop = await stops();
          expect(await row(second.id)).toMatchObject({ status: "running", resultJson: { cancelledByActorType: "user", executionCancellation: { state: "requested" } } });
        });
        await attempt;
      } else await startsAgain(second.id);
      if (when === "between two refused writes") {
        await expect.poll(() => called("failure_refused"), { timeout: 60_000, interval: 20 }).toBe(true);
        stop = await stops();
      }
      await t.heartbeat.drainActiveRunExecutions();
      expect(stop).toBe("broke off");
      expect(await called("stop_broken")).toBe(true);
    } finally {
      const died = new Promise(resolve => peer.child.once("exit", resolve));
      peer.child.kill("SIGKILL"); // The server that stood still is gone for good.
      await died;
    }
    const events = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, second.id));
    expect(events.some(event => event.payload?.code === "native_warm_owner_handover_timeout"), "the executor gave the wait up").toBe(true);
    expect.soft(await row(second.id)).toMatchObject({ status: "cancelled", errorCode: "cancelled" });
    expect.soft((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ executionRunId: null, checkoutRunId: null });
    expect.soft((await db.select().from(providerTraceRecords).where(eq(providerTraceRecords.runId, second.id)))[0]).toMatchObject({ status: "incomplete", ...(when.endsWith("no message goes back") ? {} : { reason: "cancelled" }) });
    expect.soft(await db.$count(agentWakeupRequests, eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${second.id}`)), "nothing goes back in line").toBe(0);
    expect(await t.heard(WORDS)).toBe(0);
    // The task is free: her next message is answered.
    await startWorkers();
    await expect.poll(async () => (await db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]?.status,
      { timeout: 90_000, interval: 250 }).toBe("released");
    expect(await t.runs(), "nothing starts by itself").toHaveLength(2);
    const next = `Use invoice ${randomUUID()}.`;
    await t.say(next);
    await expect.poll(async () => { await t.drain(); return (await t.runs()).map(run => run.status); }, { timeout: 60_000 }).toEqual(["succeeded", "cancelled", "succeeded"]);
    expect(await t.heard(next)).toBe(1);
  }, 260_000);

  boxIt("looks ever more rarely for the end of a trace whose server died with it open, and says why it is open", async () => {
    await setup(false);
    const { db } = t, peer = await t.otherServer();
    await t.say("Check March."); // This server keeps the conversation, and the other one's run waits for it.
    const [first] = await t.drain();
    expect(first!.status, first!.error ?? "").toBe("succeeded");
    const died = new Promise(resolve => peer.child.once("exit", resolve));
    await t.say(WORDS, { debug: { providerTrace: "raw" } }, peer.wakeup);
    peer.child.kill("SIGKILL");
    await died;
    const run = (await t.runs())[1]!;
    expect((await finalization(run.id)).failureDetail).toMatchObject({ waitingForOwner: { runId: first!.id } });
    await pause("pause");
    await take(db, run.id, 660);
    expect(await row(run.id)).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    const trace = async () => (await db.select().from(providerTraceRecords).where(eq(providerTraceRecords.runId, run.id)))[0]!;
    /** A server starts, and its first pass goes through every open trace. How often it asked the store for this one. */
    const looks = async () => {
      let asked = 0;
      onRequest = (method, path) => {
        if (!path.includes(run.id) || !path.includes("trace")) return;
        expect(["GET", "HEAD"], "no byte of the trace changes").toContain(method);
        asked++;
      };
      const server = createDeliveryWorkCoordinator({ owner: db, canRun: () => true, onError: () => undefined });
      await registerProviderTraceRetentionWork(db, server, () => true).ready;
      await server.stop();
      onRequest = undefined;
      return asked;
    };
    expect(await looks(), run.id).toBeGreaterThan(0);
    expect(await trace()).toMatchObject({ status: "capturing", reason: "trace_not_closed", digest: null });
    const said = async () => (await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, run.id)))
      .filter(event => event.payload?.reason === "trace_not_closed").map(event => event.level);
    expect(await said(), "the run says so").toEqual(["warn"]);
    expect(await looks(), "right after a look").toBe(0);
    /** The run ended so many minutes ago, and the last look was so many minutes ago. */
    const minutesAgo = async (ended: number, looked: number) => {
      await db.update(heartbeatRuns).set({ finishedAt: new Date(Date.now() - ended * 60_000) }).where(eq(heartbeatRuns.id, run.id));
      await db.update(providerTraceRecords).set({ updatedAt: new Date(Date.now() - looked * 60_000) }).where(eq(providerTraceRecords.runId, run.id));
    };
    await minutesAgo(30, 10);
    expect(await looks(), "it had waited for 20 minutes at the last look, 10 minutes ago").toBe(0);
    await minutesAgo(30, 20);
    expect(await looks(), "it had waited for 10 minutes at the last look, 20 minutes ago").toBeGreaterThan(0);
    await minutesAgo(60 * 24 * 30, 61);
    expect(await looks(), "never less than once an hour").toBeGreaterThan(0);
    expect(await trace()).toMatchObject({ status: "capturing", reason: "trace_not_closed" });
    expect(await said(), "it says so once").toHaveLength(1);
  }, 200_000);

  /** The test agent's folder cannot be opened, so every start fails. */
  async function shutFolder() {
    const directory = dirname(t.agentFiles), mode = (await stat(directory)).mode & 0o777;
    await chmod(directory, 0);
    return () => chmod(directory, mode);
  }
  const startsAgain = async (runId: string) => {
    await t.db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
    await t.heartbeat.reapOrphanedRuns({ staleThresholdMs: 0 });
  };

  boxIt.each<["agent comment" | "by hand", "in_progress" | "blocked" | "in_review", boolean]>([
    ["agent comment", "in_progress", true], ["agent comment", "blocked", true], ["agent comment", "in_review", false], ["by hand", "in_review", false],
  ])("leaves a Retry or an answer when its tries are used up and no person's message goes back: %s, task %s, open dependency %s", async (wake, status, dependency) => {
    const { second } = await runWaits(status, dependency, wake, true);
    const open = await shutFolder();
    try {
      await startWorkers();
      await startsAgain(second.id);
      await expect.poll(async () => (await row(second.id)).status, { timeout: 150_000, interval: 100 }).toBe("failed");
    } finally { await open(); }
    const recovery = t.heartbeat.registerIssueStateRecoveryWork(coordinator, () => true);
    workers.push(recovery);
    await recovery.ready;
    // As without this change: the page offers Retry, or the product goes on by itself and answers.
    await expect.poll(async () => {
      const [task] = await t.db.select().from(issues).where(eq(issues.id, t.issueId));
      return (await taskInterruptionPresentation(t.db, task!))?.canRetry === true
        || ((await t.runs()).slice(2).some(run => run.status === "succeeded") && (wake === "by hand" || await t.heard(WORDS) === 1));
    }, { timeout: 150_000, interval: 500 }).toBe(true);
  }, 300_000);

  boxIt("says nothing when the replacement fails too but the task goes on by itself", async () => {
    const waiting = await runWaits("in_progress", false, "comment", true), { second } = waiting;
    const open = await shutFolder();
    try {
      await startWorkers();
      const recovery = t.heartbeat.registerIssueStateRecoveryWork(coordinator, () => true);
      workers.push(recovery);
      await recovery.ready;
      await startsAgain(second.id);
      await expect.poll(async () => (await t.runs())[2]?.status, { timeout: 200_000, interval: 20 }).toBe("failed");
    } finally { await open(); }
    await expect.poll(async () => (await t.runs()).at(-1)!.status, { timeout: 150_000, interval: 250 }).toBe("succeeded");
    expect((await t.runs()).filter(run => run.status === "succeeded"), "one run answers it").toHaveLength(2);
    // Not counted by turns: that run can be told a saved message a second time. That is older than this change.
    expect(await t.heard(WORDS)).toBeGreaterThan(0);
    const comments = await t.db.select().from(issueComments).where(eq(issueComments.issueId, t.issueId));
    expect(comments.filter(c => !c.authorUserId && !c.authorAgentId).map(c => c.body), "no notice beside the answer").toEqual([]);
  }, 420_000);

  boxIt("ends a refused run at its bound, also when an earlier start had asked for a process", async () => {
    const { second } = await runWaits("in_progress", false, "by hand");
    await t.db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: second.id, seq: 9_999, eventType: "native.process_start_requested" });
    await pause("pause");
    const report = await heldReport();
    await take(t.db, second.id, 660);
    expect(await row(second.id)).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
    expect(await report()).toEqual({ held: false, due: true });
  }, 200_000);

  boxIt.each(["open dependency", "person blocked"])("answers after all preparation tries fail without a pause (%s)", async why => {
    const waiting = await runWaits("in_progress", why === "open dependency"), { second } = waiting;
    if (why === "person blocked") await block("person");
    for (let i = 0; i < 4; i++) {
      const [taken] = await take(t.db, second.id);
      expect(taken).toMatchObject({ runId: second.id });
      await compared(second.id);
      if (i === 3) await startWorkers();
      await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, ...taken!, nextAttemptAt: new Date(),
        failure: describeReattachPreparationFailure(new Error("instructions"), "instructions") });
      if (i === 3) await attemptEnds(second.id, taken!.leaseOwner, true, "adapter_failed");
    }
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode: "adapter_failed", contextSnapshot: { resumePreparationHandBacks: 3 } });
    await answered(waiting);
  }, 260_000);

  async function expectAnswer(waiting: Awaited<ReturnType<typeof runWaits>>, errorCode: string) {
    const { second, claim } = waiting;
    const folder = second.runnerProfileJson!.remoteWorkspace as { state: string; workspaceId: string; remoteCwd: string };
    expect(folder.state).toBe("prepared");
    expect.soft((await claim()).failureDetail).toMatchObject({ refusedWaiterEndedAtBound: true });
    expect((await t.runs())[1]).toMatchObject({ status: "failed", errorCode });
    expect((await t.db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ executionRunId: null, checkoutRunId: null });
    const saved = await t.db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.idempotencyKey, `continuous-unanswered:${second.id}`));
    expect(saved.map(w => w.status)).toEqual(["deferred_issue_execution"]);
    expect(saved[0]!.payload).toMatchObject({ _paperclipWakeContext: { wakeCommentIds: [waiting.comment.id] } });
    const workspace = async () => (await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder.workspaceId)))[0]!;
    // Only the server workers settle the prepared folder and return its box.
    await expect.poll(async () => (await workspace()).metadata?.remoteWorkspace, { timeout: 90_000, interval: 250 })
      .toMatchObject({ dirty: false, writerRunId: null });
    await expect.poll(async () => (await t.db.select().from(environmentLeases).where(eq(environmentLeases.heartbeatRunId, second.id)))[0]?.status,
      { timeout: 90_000, interval: 250 }).toBe("released");
    await pause("resume");
    await answered(waiting);
  }

  async function answered({ second }: Awaited<ReturnType<typeof runWaits>>) {
    const folder = second.runnerProfileJson!.remoteWorkspace as { workspaceId: string; remoteCwd: string };
    await expect.poll(async () => (await t.runs()).slice(2).map(r => [r.status, r.errorCode]), { timeout: 100_000 }).toEqual([["succeeded", null]]);
    await t.heartbeat.drainActiveRunExecutions();
    expect((await t.runs())[2]!.runnerProfileJson!.remoteWorkspace).toMatchObject({ workspaceId: folder.workspaceId, remoteCwd: folder.remoteCwd });
    const [workspace] = await t.db.select().from(executionWorkspaces).where(eq(executionWorkspaces.id, folder.workspaceId));
    expect(workspace!.metadata?.remoteWorkspaceAbandonedEpochs).toBeUndefined();
    const opens = await t.opens();
    expect(opens.slice(1)).toEqual([{ event: "resume", thread: opens[0]!.thread }]);
    expect(t.boxes.size).toBe(1);
    expect(await t.heard(WORDS)).toBe(1);
  }

  boxIt.each(["", "true"])("keeps its run let in when a preparation fails, is refused as before when the comment is gone, and ends its wait when paused, cross-process work: '%s'", async crossProcess => {
    const { comment, second, claim } = await runWaits("blocked", true);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", crossProcess); // Every look from here on.
    await holdTimer(second.id);
    const due = (db: Db) => take(db, second.id);
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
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
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]).toMatchObject({ status: "blocked", executionRunId: null });
    });
    for (const age of [60, 660]) for (const matches of [true, false]) for (const plugin of [false, true]) await branch(async db => {
      const other = randomUUID();
      const [live] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: other, body: "And May." }).returning();
      await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, runId: second.id, source: "automation",
        reason: "issue_execution_same_name", status: "coalesced", requestedByActorType: "user", requestedByActorId: matches ? other : t.owner,
        payload: { issueId: t.issueId, commentId: live!.id } });
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeCommentIds: [live!.id, comment.id],
        ...(plugin ? { source: "plugin:example", sourceCommentId: comment.id } : {}) } }).where(eq(heartbeatRuns.id, second.id));
      await deleteComment(db);
      const taken = await take(db, second.id, age);
      if (matches) expect(taken, "the remaining comment has its own requester").toMatchObject([{ runId: second.id }]);
      else expect.soft(taken, "the requester of a deleted comment cannot vouch for another author").toEqual([]);
    });
    const wake = eq(agentWakeupRequests.id, second.wakeupRequestId!);
    for (const age of [60, 660]) await branch(async db => {
      await db.update(agentWakeupRequests).set({ requestedByActorId: randomUUID() }).where(wake);
      expect(await take(db, second.id, age), `somebody else than the comment's author asked for the run, ${age}`).toEqual([]);
    });
    for (const age of [60, 660]) for (const [source, sourceCommentId, actor, allowed] of [
      ["plugin:example", comment.id, t.owner, true],
      ["plugin:example", comment.id, randomUUID(), false],
      ["plugin:example", randomUUID(), t.owner, false],
      ["other", comment.id, t.owner, false],
      ["issue.comment", comment.id, "system", false],
    ] as const) await branch(async db => {
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, source, sourceCommentId } }).where(eq(heartbeatRuns.id, second.id));
      await db.update(agentWakeupRequests).set({ requestedByActorType: actor === "system" ? "system" : "user", requestedByActorId: actor }).where(wake);
      expect(await take(db, second.id, age), `${source}, age ${age}, matches: ${allowed}`).toHaveLength(allowed ? 1 : 0);
    });
    const asked: Record<string, (db: Db) => Promise<unknown>> = {
      "a comment that reopened the task": db => db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot,
        wakeReason: "issue_reopened_via_comment", source: "issue.comment.reopen" } }).where(eq(heartbeatRuns.id, second.id)),
      "a mention": db => db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot,
        wakeReason: "issue_comment_mentioned", source: "comment.mention" } }).where(eq(heartbeatRuns.id, second.id)),
      "another person's comment that joined the run": async db => {
        const other = randomUUID();
        const [joined] = await db.insert(issueComments).values({ companyId: t.companyId, issueId: t.issueId, authorType: "user", authorUserId: other, body: "And May." }).returning();
        await db.insert(agentWakeupRequests).values({ companyId: t.companyId, agentId: t.agentId, runId: second.id, source: "automation", reason: "issue_execution_same_name",
          status: "coalesced", requestedByActorType: "user", requestedByActorId: other, payload: { issueId: t.issueId, commentId: joined!.id } });
        await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeCommentIds: [comment.id, joined!.id], wakeCommentId: joined!.id } }).where(eq(heartbeatRuns.id, second.id));
      },
    };
    for (const [what, change] of Object.entries(asked)) await branch(async db => {
      await change(db);
      expect(await due(db), what).toMatchObject([{ runId: second.id }]);
    });
    await branch(async db => {
      await db.update(issues).set({ status: "done" }).where(eq(issues.id, t.issueId));
      expect(await due(db), "the task is done, and a comment starts a run there too").toMatchObject([{ runId: second.id }]);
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
      "task with a plugin comment": async db => {
        await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, source: "plugin:example", sourceCommentId: comment.id } })
          .where(eq(heartbeatRuns.id, second.id));
        await paused.task!(db);
      },
    };
    for (const [what, pause] of Object.entries(paused)) await branch(async db => {
      await pause(db);
      const look = async (seconds: number) => {
        expect(await take(db, second.id, seconds)).toEqual([]);
        const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, second.id));
        const [issue] = await db.select().from(issues).where(eq(issues.id, t.issueId));
        return { status: run!.status, errorCode: run!.errorCode, heldByRun: issue!.executionRunId, task: issue!.status };
      };
      expect(await look(300), what).toEqual({ status: "running", errorCode: null, heldByRun: second.id, task: "blocked" });
      expect(await look(660), what).toEqual({ status: "failed", errorCode: "native_warm_owner_handover_timeout", heldByRun: null, task: "blocked" });
    });
    await holdTimer(second.id);
    const [taken] = await due(t.db);
    expect(taken).toMatchObject({ runId: second.id });
    const held = await claim();
    expect(await handBackFailedResumePreparation({ db: t.db, companyId: t.companyId, runId: second.id, leaseOwner: held.leaseOwner!, attempt: held.attempt,
      failure: { step: "fixture", errorClass: "Error", errorCode: null } as never, nextAttemptAt: new Date() })).toMatchObject({ outcome: "handed_back" });
    expect((await claim()).failureCode).toBe("resume_preparation_failed");
    await holdTimer(second.id);
    await branch(async db => {
      await db.update(issueComments).set({ deletedAt: new Date() }).where(eq(issueComments.id, comment.id));
      expect(await due(db), "the comment was deleted after the first claim").toEqual([]);
    });
    expect(await due(t.db), "the same run is taken once more").toMatchObject([{ runId: second.id }]);
  }, 200_000);

  boxIt("stays refused where its own wake would not start it, and is looked at again", async () => {
    const waiting = await runWaits("in_progress", false, "by hand"), { second, claim } = waiting;
    const id = eq(heartbeatRuns.id, second.id);
    const blocked = (db: Db) => db.update(issues).set({ status: "blocked" }).where(eq(issues.id, t.issueId));
    const assignment = (db: Db) => db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, wakeReason: "issue_assigned" } }).where(id);
    await holdTimer(second.id);
    for (const wake of [undefined, assignment]) await branch(async db => {
      await blocked(db);
      await wake?.(db);
      expect(await take(db, second.id), "blocked, and nothing is open").toMatchObject([{ runId: second.id }]);
      expect(JSON.stringify((await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, second.id)))[0]!.recoveryHistory),
        "it is no stalled-blocker notice").not.toContain("blockerStallWakeId");
    });
    await branch(async db => {
      await blocked(db);
      expect(await take(db, second.id, 660), "at the bound of its wait it ends, as before").toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(id))[0]).toMatchObject({ status: "failed", errorCode: "native_warm_owner_handover_timeout" });
      expect((await db.select().from(issues).where(eq(issues.id, t.issueId)))[0]!.executionRunId).toBeNull();
    });
    await branch(async db => {
      await blocked(db);
      await db.update(heartbeatRuns).set({ contextSnapshot: { ...second.contextSnapshot, dependencyBlockedInteraction: true } }).where(id);
      expect(await take(db, second.id, 660), "the flag alone is not a comment").toEqual([]);
    });
    const refused: Record<string, (db: Db) => Promise<unknown>> = {
      "no named owner, so no bounded start exception": db => db.update(nativeRunFinalizations)
        .set({ failureDetail: sql`${nativeRunFinalizations.failureDetail} - 'waitingForOwner'` }).where(eq(nativeRunFinalizations.runId, second.id)),
      "it waits for the open task": openDependency,
      "an assignment waits for the open task": async db => { await assignment(db); await openDependency(db); },
      "a stalled-blocker notice retried after a busy workspace": db => db.update(heartbeatRuns).set({ contextSnapshot: {
        ...second.contextSnapshot, wakeReason: "workspace_busy_retry", retryOfRunId: randomUUID(),
        blockerStall: { stalledIssueId: randomUUID(), recoveryAction: { id: randomUUID() } },
      } }).where(id),
      "it began a turn": db => db.insert(heartbeatRunEvents).values({ companyId: t.companyId, agentId: t.agentId, runId: second.id, seq: 9_999, eventType: "turn.started" }),
      "a person stopped it": db => db.update(heartbeatRuns).set({ resultJson: { executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(id),
      "another run holds the task": async db => {
        const other = randomUUID();
        await db.insert(heartbeatRuns).values({ id: other, companyId: t.companyId, agentId: t.agentId, status: "running", invocationSource: "automation", contextSnapshot: { issueId: t.issueId } });
        await db.update(issues).set({ executionRunId: other }).where(eq(issues.id, t.issueId));
      },
      "the task is paused": db => db.insert(issueTreeHolds).values({ companyId: t.companyId, rootIssueId: t.issueId, mode: "pause", status: "active", reason: "a person paused it" }),
    };
    await holdTimer(second.id);
    for (const [why, change] of Object.entries(refused)) await branch(async db => {
      await blocked(db);
      await change(db);
      expect(await take(db, second.id), why).toEqual([]);
      expect((await db.select().from(heartbeatRuns).where(id))[0]!.status, why).toBe("running");
    });
    // Refused after a failed preparation: nobody looked at that run again. It goes on once the other task is done.
    await comesBack(waiting, "failed preparation");
    const blocker = await openDependency();
    await blocked(t.db);
    expect(await take(t.db, second.id)).toEqual([]);
    expect((await claim()).nextAttemptAt!.getTime(), "the next look").toBeGreaterThan(Date.now() + 60_000);
    await t.db.update(issues).set({ status: "done" }).where(eq(issues.id, blocker));
    expect(await take(t.db, second.id, 120)).toMatchObject([{ runId: second.id }]);
  }, 200_000);
});
