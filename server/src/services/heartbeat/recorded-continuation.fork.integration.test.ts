// Fork: a recorded continuation is not permission to undo a later board decision.
import { randomUUID } from "node:crypto";
import { once } from "node:events";
import { createServer } from "node:http";
import { join } from "node:path";
import { readFile } from "node:fs/promises";
import { and, eq, notInArray, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentWakeupRequests, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRuns,
  issueComments, issueRecoveryActions, issues, nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments,
} from "@paperclipai/db";
import { piConversationFixture } from "../../__tests__/helpers/pi-crash-continuation.fork.js";
import { createApp } from "../../app.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "../../__tests__/helpers/isolated-test-home.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import { createDecisionWakeOriginAgent } from "../decision-wakeup.js";
import { agentService } from "../agents.js";
import { boardAuthService } from "../board-auth.js";
import { deliverReconciledExecutions } from "../execution-recovery-resolution.js";
import { ensureFreshContinuation } from "../fresh-continuation-fallback.js";
import { heartbeatService } from "../heartbeat.js";
import { commitNativeStatusDecision } from "../native-runtime/status-decision-committer.js";
import { NATIVE_STATUS_ARBITER_POLICY_VERSION } from "../native-runtime/status-arbiter.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "./run-admission.js";

describe("recorded restart at the board decision boundary", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let app: Awaited<ReturnType<typeof createApp>>;
  const secret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  let server: ReturnType<typeof createServer>;
  let base: string;
  const home = createIsolatedTestHome();
  const origin = "http://127.0.0.1:3100";

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    temporary = await startEmbeddedPostgresTestDatabase("recorded-restart-");
    db = createDb(temporary.connectionString);
    app = await createApp(db, { uiMode: "none", serverPort: 3100, deploymentMode: "authenticated", deploymentExposure: "private",
      allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1", authReady: true, authPublicBaseUrl: origin,
      decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeatService(db).wakeup) },
      companyDeletionEnabled: false, instanceId: randomUUID(), localPluginDir: join(home.home, "plugins"), managedPluginAutoInstall: [],
      storageService: createStorageService(createLocalDiskStorageProvider(join(home.home, "storage"))) });
    server = createServer(app).listen(0, "127.0.0.1");
    await once(server, "listening");
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Expected local listener");
    base = "http://127.0.0.1:" + address.port;
  }, 90_000);
  afterEach(() => resetProcessRunAdmissionForTests());
  afterAll(async () => {
    if (secret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = secret;
    server?.close();
    await app?.locals.paperclipShutdown();
    await db?.$client.end();
    await temporary?.cleanup();
    home.cleanup();
  });

  async function record(forceFreshSession = false, chat = false) {
    closeProcessRunAdmission();
    const companyId = randomUUID(), userId = randomUUID(), agentId = randomUUID(), other = randomUUID();
    const issueId = randomUUID(), runId = randomUUID(), file = join(home.home, issueId);
    await db.insert(authUsers).values({ id: userId, name: "Owner", email: userId + "@example.test", createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Reports", issuePrefix: "RE" + companyId.slice(0, 6),
      defaultResponsibleUserId: userId, requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalId: userId, principalType: "user", status: "active", membershipRole: "owner" });
    const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId, name: "Reports" });
    const api = request.agent(app).set("Origin", origin).set("Authorization", "Bearer " + token);
    const path = "/api/issues/" + issueId;
    await db.insert(agents).values([agentId, other].map(id => ({ id, companyId, name: id, adapterType: "process", status: "idle",
      adapterConfig: { command: process.execPath, cwd: home.home,
        args: ["-e", `
          const run = process.env.PAPERCLIP_RUN_ID;
          require('node:fs').appendFileSync(process.argv[1], run+'\\n');
          if (process.argv[3] === 'chat') process.exit(0);
          fetch(process.argv[2], { method: 'PATCH', headers: {
            'Content-Type': 'application/json', 'X-Paperclip-Run-Id': run,
            Authorization: 'Bearer ' + process.env.PAPERCLIP_API_KEY
          }, body: JSON.stringify({ status: 'done', comment: 'Report written.' }) })
            .then(r => { if (!r.ok) throw new Error('Report update: ' + r.status); });
        `, file, base + path, chat ? "chat" : "task"] },
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } } })));
    const finishedAt = new Date(Date.now() - 60_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Write a report", status: "blocked", responsibleUserId: userId,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" as const } : {}),
      assigneeAgentId: agentId, statusVersion: 4, blockedTransitionAt: finishedAt });
    const errorCode = "controller_lease_lost";
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      invocationSource: "assignment", status: "failed", nativePhase: "terminal_failure", responsibleUserId: userId,
      errorCode, error: "controller lease lost", startedAt: finishedAt, finishedAt, createdAt: finishedAt,
      contextSnapshot: { issueId, wakeReason: "issue_assigned", forceFreshSession, ...(chat ? { conversationSessionGeneration: 0 } : {}) } });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure", failureCode: errorCode, recoveryState: "blocked" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
      status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
      fingerprint: "native-continuation:" + runId, nextAction: "Waiting for execution recovery.", maxAttempts: 3,
      evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: 4 } } });
    const heartbeat = heartbeatService(db);
    expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" })).toMatchObject({ kind: "continued", delivery: "recorded" });
    const managerRunId = randomUUID();
    const runs = () => db.select().from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), notInArray(heartbeatRuns.id, [runId, managerRunId])));
    const deliver = () => deliverReconciledExecutions(db, heartbeat.wakeup);
    const task = async () => (await api.get(path).expect(200)).body;
    expect((await task()).status).toBe("todo");
    const block = () => api.patch(path).send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for approval" } }).expect(200);
    async function drain(worker = heartbeat) {
      resetProcessRunAdmissionForTests();
      await worker.resumeQueuedRuns();
      await worker.drainActiveRunExecutions();
      await deliverReconciledExecutions(db, worker.wakeup);
      await worker.resumeQueuedRuns();
      await worker.drainActiveRunExecutions();
      const starts = await readFile(file, "utf8").then(s => s.trim().split("\n"), e => { if (e.code !== "ENOENT") throw e; return []; });
      const rows = await runs();
      console.info({ issueId, starts, runs: rows.map(r => [r.id, r.status, r.errorCode, r.contextSnapshot?.wakeReason, r.contextSnapshot?.source, r.scheduledRetryReason]) });
      return { starts, rows };
    }
    return { api, path, task, block, other, drain, runs, deliver, companyId, userId, agentId, managerRunId };
  }

  async function queue(forceFreshSession = false) {
    const f = await record(forceFreshSession);
    await f.deliver();
    const [queued] = await f.runs();
    expect(queued?.status).toBe("queued");
    console.info("queued", queued!.id, "forceFreshSession", queued!.contextSnapshot?.forceFreshSession);
    return { ...f, queued: queued! };
  }

  it("does not re-authorize a Block between release and delivery", async () => {
    const f = await record();
    await f.block();
    await f.deliver();
    expect(await f.runs()).toHaveLength(0);
    expect((await f.task()).status).toBe("blocked");
  });

  it.each(["Block", "Backlog", "in_review", "done", "cancelled", "Reassign", "Stop"])("respects %s before claim", async change => {
    const f = await queue();
    if (change === "Block") await f.block();
    if (["Backlog", "in_review", "done", "cancelled"].includes(change))
      await f.api.patch(f.path).send({ status: change.toLowerCase() }).expect(200);
    if (change === "Reassign") await f.api.patch(f.path).send({ assigneeAgentId: f.other }).expect(200);
    if (change === "Stop") await f.api.post("/api/heartbeat-runs/" + f.queued.id + "/cancel").send({}).expect(200);
    const decision = await f.task();
    const { rows, starts } = await f.drain();
    expect(starts).not.toContain(f.queued.id);
    expect(rows.filter(r => r.agentId === f.queued.agentId)).toMatchObject([{ status: "cancelled", startedAt: null }]);
    const after = await f.task();
    expect(after.assigneeAgentId).toBe(decision.assigneeAgentId);
    if (change !== "Reassign") expect(after.status).toBe(decision.status);
  });

  async function joinComment(f: Awaited<ReturnType<typeof record>>, queued: typeof heartbeatRuns.$inferSelect) {
    const { body } = await f.api.post(f.path + "/comments").send({ body: "Include the December totals." }).expect(201);
    const receipt = async () => (await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, queued.companyId), eq(agentWakeupRequests.agentId, queued.agentId),
      eq(agentWakeupRequests.requestedByActorType, "user"), sql`${agentWakeupRequests.payload}->>'commentId' = ${body.id}`)))[0];
    await expect.poll(receipt, { timeout: 15_000 }).toBeDefined();
    expect((await receipt())?.runId).toBe(queued.id);
    return { body, receipt };
  }

  it.each(["deliver", "Block"])("keeps a message joined before the locked claim: %s", async change => {
    const f = await queue();
    const { body, receipt } = await joinComment(f, f.queued);
    let atClaim = false;
    const worker = heartbeatService(db, { beforeChatControlRecoveryCheck: async input => {
      if (input.stage !== "claim" || atClaim) return;
      atClaim = true;
      if (change === "Block") await f.block();
    } });
    const { starts, rows } = await f.drain(worker);
    expect(atClaim).toBe(true);
    if (change === "deliver") {
      expect(starts).toEqual([f.queued.id]);
      expect(rows[0]?.contextSnapshot?.wakeCommentIds).toContain(body.id);
    } else {
      expect(starts).toEqual([]);
      expect(rows).toMatchObject([{ status: "cancelled", startedAt: null }]);
      expect((await f.task()).status).toBe("blocked");
      expect(await receipt()).toMatchObject({ status: "deferred_issue_execution", runId: null });
    }
  });

  it.each(["checkout", "dispatch"])("honors Block before %s", async stage => {
    const f = await queue();
    let intervened = false;
    const intervene = async () => {
      if (!intervened) {
        await f.block();
        intervened = true;
      }
    };
    const worker = heartbeatService(db, stage === "checkout"
      ? { beforeRunAttempt: intervene }
      : { beforeResolvedInteractionContinuationDispatchCheck: intervene });
    const { starts, rows } = await f.drain(worker);
    expect(intervened).toBe(true);
    expect(starts).toEqual([]);
    expect(rows).toMatchObject([{ status: "cancelled" }]);
    expect((await f.task()).status).toBe("blocked");
  });

  describe("one start after a lost lease", () => {
    const open = piConversationFixture();

    it("starts once without a change and honors the saved writer when a message joins", async () => {
      // Nothing was published in the process case: there is no conversation to resume.
      const f = await queue();
      expect(f.queued.sessionIdBefore).toBeNull();
      expect(f.queued.contextSnapshot?.forceFreshSession).toBe(true);
      const { starts, rows } = await f.drain();
      expect(starts).toEqual([f.queued.id]);
      expect(rows).toMatchObject([{ status: "succeeded" }]);

      await withPublishedWriter(false);
      await withPublishedWriter(true);
    }, 120_000);

    async function withPublishedWriter(block: boolean) {
      // A monitor wake, unlike assignment, does not reset. Join the owner's
      // message to a recorded restart while its claim is still held.
      const t = await open(undefined, true);
      const { db, companyId, agentId, issueId, owner, first, heartbeat } = t;
      const runId = randomUUID(), now = new Date(), errorCode = "controller_lease_lost";
      expect(first.nativeSessionId).toBeTruthy();
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId,
        runtimeMode: "native", invocationSource: "automation", status: "failed",
        nativePhase: "terminal_failure", responsibleUserId: owner, errorCode, error: "controller lease lost",
        sessionIdBefore: first.sessionIdAfter, createdAt: now, startedAt: now, finishedAt: now,
        contextSnapshot: { issueId, taskId: issueId, wakeReason: "issue_monitor_due" } });
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
        failureCode: errorCode, recoveryState: "blocked" });
      const [blocked] = await db.update(issues).set({ status: "blocked", blockedTransitionAt: now })
        .where(eq(issues.id, issueId)).returning();
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "active", ownerType: "board", returnOwnerAgentId: agentId, cause: "native_continuation_requires_reconciliation",
        fingerprint: "native-continuation:" + runId, nextAction: "Waiting for execution recovery.",
        evidence: { runId, originalFailureCode: errorCode, nativeFailureBlock: { runId, statusVersion: blocked!.statusVersion } } });
      t.edits.holdClaim = true;
      expect(await ensureFreshContinuation(db, { companyId, runId, trigger: "held_recovery" }))
        .toMatchObject({ kind: "continued", delivery: "recorded" });
      await deliverReconciledExecutions(db, heartbeat.wakeup);
      const queued = (await t.runs()).at(-1)!;
      expect(queued.status).toBe("queued");
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
        authorUserId: owner, body: "Check the violet ledger." }).returning();
      await heartbeat.wakeup(agentId, { source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: owner, payload: { issueId, commentId: comment!.id, mutation: "comment" },
        contextSnapshot: { issueId, taskId: issueId, wakeCommentId: comment!.id, source: "issue.comment", wakeReason: "issue_commented" } });
      if (block) {
        const board = await createApp(db, { uiMode: "none", serverPort: 3100, deploymentMode: "authenticated",
          deploymentExposure: "private", allowedHostnames: ["127.0.0.1"], bindHost: "127.0.0.1", authReady: true,
          authPublicBaseUrl: origin, companyDeletionEnabled: false, instanceId: randomUUID(), managedPluginAutoInstall: [],
          decisionServiceOptions: { wakeOriginAgent: createDecisionWakeOriginAgent(heartbeat.wakeup) },
          storageService: createStorageService(createLocalDiskStorageProvider(join(t.root, "storage"))) });
        try {
          const { token } = await boardAuthService(db).createNamedBoardApiKey({ companyId, userId: owner, name: "Reports" });
          await request(board).patch("/api/issues/" + issueId).set("Origin", origin).set("Authorization", "Bearer " + token)
            .send({ status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for approval" } }).expect(200);
        } finally {
          await board.locals.paperclipShutdown();
        }
      }
      t.edits.holdClaim = false;
      const all = await t.drain();
      expect(all).toHaveLength(3);
      const next = all[2]!;
      if (block) {
        expect(next).toMatchObject({ id: queued.id, status: "cancelled", startedAt: null });
        expect((await db.select().from(issues).where(eq(issues.id, issueId)))[0]?.status).toBe("blocked");
        expect(await t.opens()).toEqual(["thread/start:-"]);
        const receipts = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
          eq(agentWakeupRequests.agentId, agentId), sql`${agentWakeupRequests.payload}->>'commentId' = ${comment!.id}`));
        expect(receipts).toMatchObject([{ status: "deferred_issue_execution", runId: null }]);
        return;
      }
      expect(next.status, next.error ?? "continued run").toBe("succeeded");
      expect(next.id).toBe(queued.id);
      expect(next.responsibleUserId).toBe(owner);
      expect(next.contextSnapshot?.wakeCommentIds).toEqual([comment!.id]);
      expect(next.nativeSessionId).toBe(first.nativeSessionId);
      expect(await t.opens()).toEqual(["thread/start:-", t.resume]);
      expect((await readFile(join(t.root, "deliveries"), "utf8")).trim().split("\n")).toEqual(["0", "1"]);
      console.info("lease conversation", first.nativeSessionId, next.nativeSessionId, "one delivery");
    }
  });

  it.each(["release", "queued", "checkout", "dispatch"])("starts the recorded run once through runnable board moves at %s", async stage => {
    for (const back of [false, true]) {
      const f = await record();
      let moved = false;
      const move = async () => {
        if (moved) return;
        await f.api.patch(f.path).send({ status: "in_progress" }).expect(200);
        if (back) await f.api.patch(f.path).send({ status: "todo" }).expect(200);
        expect((await f.task()).status).toBe(back ? "todo" : "in_progress");
        moved = true;
      };
      if (stage === "release") await move();
      await f.deliver();
      const [queued] = await f.runs();
      expect(queued?.status).toBe("queued");
      if (stage === "queued") await move();
      const worker = heartbeatService(db, stage === "checkout" ? { beforeRunAttempt: move }
        : stage === "dispatch" ? { beforeResolvedInteractionContinuationDispatchCheck: move } : {});
      const { starts, rows } = await f.drain(worker);
      expect(moved).toBe(true);
      expect(starts).toEqual([queued!.id]);
      expect(rows).toMatchObject([{ status: "succeeded" }]);
    }
  }, 90_000);

  async function managedTask() {
    const f = await record();
    await db.update(agents).set({ reportsTo: f.other }).where(eq(agents.id, f.agentId));
    const key = await agentService(db).createApiKey(f.other, "Manager", { kind: "standard" }, { responsibleUserId: f.userId });
    await db.insert(heartbeatRuns).values({ id: f.managerRunId, companyId: f.companyId, agentId: f.other,
      invocationSource: "timer", status: "running", startedAt: new Date(), responsibleUserId: f.userId });
    const manager = request.agent(app).set("Authorization", "Bearer " + key.token).set("X-Paperclip-Run-Id", f.managerRunId);
    return { ...f, manager };
  }

  it.each([
    ["in_progress", "before queue"],
    ["in_progress", "while queued"],
    ["todo", "before queue"],
    ["todo", "while queued"],
    ["todo", "while queued and bound"],
  ] as const)("starts the recorded run once when the manager requests %s %s", async (status, stage) => {
    const f = await managedTask();
    // Isolate the reverse move: the board sets the starting position.
    if (status === "todo") await f.api.patch(f.path).send({ status: "in_progress" }).expect(200);
    if (stage === "before queue") await f.manager.patch(f.path).send({ status }).expect(200);
    await f.deliver();
    const [queued] = await f.runs();
    expect(queued).toMatchObject({ status: "queued", contextSnapshot: { recordedContinuationDecision: { kind: "recorded" } } });
    // Enqueue alone does not lock the task. A joining wake binds the queued run.
    const refused = stage === "while queued and bound";
    if (refused) await joinComment(f, queued!);
    if (stage !== "before queue") {
      const { body } = await f.manager.patch(f.path).send({ status }).expect(refused ? 409 : 200);
      if (refused) expect(body.details).toMatchObject({
        code: "issue_status_change_live_run", runId: queued!.id, requestedStatus: status,
      });
    }
    expect((await f.task()).status).toBe(refused ? "in_progress" : status);
    const { starts, rows } = await f.drain();
    expect(starts).toEqual([queued!.id]);
    expect(rows).toMatchObject([{ id: queued!.id, status: "succeeded" }]);
    expect((await f.task()).status).toBe("done");
  });

  it("keeps the task blocked when the manager adds a blocker before queue", async () => {
    const f = await managedTask();
    const { body } = await f.api.post("/api/companies/" + f.companyId + "/issues")
      .send({ title: "Supply the report figures", status: "backlog" }).expect(201);
    await f.manager.patch(f.path).send({ status: "blocked", blockedByIssueIds: [body.id] }).expect(200);
    await f.deliver();
    expect(await f.drain()).toEqual({ starts: [], rows: [] });
    expect((await f.task()).status).toBe("blocked");
  });

  it("starts the recorded run once when an older run commits a preserve decision while it waits", async () => {
    const f = await queue();
    const { companyId, agentId, issueId } = f.queued;
    if (!issueId) throw new Error("Expected a task");
    const [released] = await db.select().from(issues).where(eq(issues.id, issueId));
    const runId = randomUUID(), contractId = randomUUID(), resultId = randomUUID(), assessmentId = randomUUID();
    const owner = { companyId, issueId, runId }, old = new Date(f.queued.createdAt.getTime() - 120_000);
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1, schemaVersion: "1",
      policyVersion: "1", risk: "low", completionAuthority: "agent", incompleteCriteriaPolicy: "block",
      contractJson: {}, canonicalSha256: randomUUID(), createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      invocationSource: "assignment", status: "succeeded", createdAt: old, startedAt: old, finishedAt: old, completionContractId: contractId });
    await db.insert(nativeRunResults).values({ ...owner, id: resultId, completionContractId: contractId,
      serverFingerprint: randomUUID(), schemaStatus: "accepted", resultJson: {}, canonicalSha256: randomUUID() });
    await db.insert(workAssessments).values({ ...owner, id: assessmentId, contractId, resultId, triggerKind: "run_result",
      triggerActorCompanyId: companyId, priorIssueStatus: released!.status, priorStatusVersion: released!.statusVersion,
      policyVersion: "1", assessmentJson: {}, inputDigest: randomUUID() });
    await db.insert(nativeRunFinalizations).values({ ...owner, phase: "assessed", assessmentId, resultId });
    await commitNativeStatusDecision({ ...owner, db, assessmentId, priorStatus: released!.status,
      priorStatusVersion: released!.statusVersion, priorDecisionId: released!.lastStatusDecisionId,
      decision: { policyVersion: NATIVE_STATUS_ARBITER_POLICY_VERSION, statusAction: "preserve", toStatus: "todo",
        reasonCode: "completion_run_superseded", unblockDescriptor: null, effects: [] } });
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .toMatchObject([{ applicationState: "applied", decisionJson: { statusAction: "preserve" } }]);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toMatchObject([{ status: "todo",
      statusVersion: released!.statusVersion, lastStatusDecisionId: released!.lastStatusDecisionId }]);
    const { starts, rows } = await f.drain();
    expect(starts).toEqual([f.queued.id]);
    expect(rows.filter(row => row.id !== runId)).toMatchObject([{ status: "succeeded" }]);
  });

  it("starts once after Block and release", async () => {
    const f = await queue();
    await f.block();
    await f.api.patch(f.path).send({ status: "todo" }).expect(200);
    const { starts, rows } = await f.drain();
    expect(starts).toHaveLength(1);
    expect(rows.find(r => r.id === starts[0])?.contextSnapshot?.wakeReason).toBe("issue_status_changed");
  });

  it("starts the released chat once without mistaking its own activation for a board change", async () => {
    const f = await record(false, true);
    await f.deliver();
    const [queued] = await f.runs();
    expect(queued?.status).toBe("queued");
    expect((await f.drain()).starts).toEqual([queued!.id]);
  });

  it("preserves a request for a fresh conversation across a controller lease loss", async () => {
    const f = await queue(true);
    expect(f.queued.contextSnapshot?.forceFreshSession).toBe(true);
  });
});
