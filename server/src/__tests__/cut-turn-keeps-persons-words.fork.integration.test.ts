// test-budget:allow-standalone-db: one agent's cut turn, whose Pause is carried out by a server that does not run it.
import { randomUUID } from "node:crypto";
import { and, asc, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, assets, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRunEvents,
  heartbeatRuns, issueAttachments, issueComments, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { queuedCommentIdsFromRunContext, queuedCommentIdsFromWakePayload } from "../lib/queued-comment-context.js";
import { applyAgentPolicyHoldsInTransaction } from "../modules/agent-lifecycle/index.js";
import { configureAgentLifecycle, createAgentLifecycle, createAgentLifecycleEffects } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { emergencyResumeCompany, emergencyStopCompany } from "../services/company-emergency-stop.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { notifyNativeCancellation } from "../services/native-runtime/native-cancellation-delivery.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { SETTLING_GRACE_MS } from "../services/recovery/assigned-work-invariant.js";
import { createOwnershipReportState, runOwnershipReconciliationPass } from "../services/recovery/ownership-invariant-report.js";
import { recoveryService } from "../services/recovery/service.js";

// Production services and PostgreSQL. This server carries out the Pause; the turn belongs to another one, of which only the
// database rows are made up, and it never takes the Pause handed to it: its claim, its receipt of the Stop, and the settled end of its box. No agent program runs.
describe("what a person put into a turn that was cut", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
    vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
    temporary = await startEmbeddedPostgresTestDatabase("cut-turn-words-");
    db = createDb(temporary.connectionString);
    closeProcessRunAdmission();
  }, 90_000);
  afterAll(async () => {
    resetProcessRunAdmissionForTests();
    vi.unstubAllEnvs();
    await db?.$client.end({ timeout: 5 });
    await temporary?.cleanup();
  });

  /** A turn at work on another server; `joined` messages were taken into it. */
  async function turnAtWork(chat: boolean, joined: number, behind = 0) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), person = randomUUID(), startedAt = new Date(Date.now() - 20_000);
    await db.insert(authUsers).values({ id: person, name: "Ann", email: `${person}@example.test`, createdAt: startedAt, updatedAt: startedAt });
    await db.insert(companies).values({ id: companyId, name: "Test", issuePrefix: `C${companyId.slice(0, 6)}`, defaultResponsibleUserId: person });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Work", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: person,
      ...(chat ? { conversationAgentId: agentId, conversationUserId: person, conversationState: "active" } : {}) });
    const write = async (offset: number, wake: Partial<typeof agentWakeupRequests.$inferInsert>) => {
      const id = randomUUID(), at = new Date(startedAt.getTime() + offset), context = { issueId, taskId: issueId, source: "issue.comment",
        wakeReason: "issue_commented", commentId: id, wakeCommentId: id, wakeCommentIds: [id], ...(chat ? { conversationSessionGeneration: 0 } : {}) };
      await db.insert(issueComments).values({ id, companyId, issueId, authorType: "user", authorUserId: person, body: `Message ${offset}`, createdAt: at, updatedAt: at });
      const [saved] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented",
        status: "cancelled", requestedByActorType: "user", requestedByActorId: person, requestedAt: at, idempotencyKey: `conversation-comment:${id}`,
        payload: { issueId, commentId: id, _paperclipWakeContext: context }, ...wake }).returning();
      return { id, context, wakeId: saved!.id };
    };
    const opening = await write(-1000, { status: "claimed" });
    const messages = [];
    for (let n = 1; n <= joined; n++) messages.push(await write(n * 2000, { finishedAt: new Date() }));
    for (let n = 1; n <= behind; n++) messages.push(await write((joined + n) * 2000, { status: "deferred_issue_execution" }));
    const taken = messages.slice(0, joined);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, scopeKind: "issue", status: "running", startedAt, nextEventSeq: 100,
      createdAt: startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, responsibleUserId: person, wakeupRequestId: opening.wakeId, contextSnapshot: opening.context,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, resultJson: { queuedSteeringAcknowledgements: Object.fromEntries(taken.map((m, n) =>
        [m.id, { status: "acknowledged", queueId: m.wakeId, turnId: "turn-1", acknowledgedAt: new Date(startedAt.getTime() + n * 2000 + 2500).toISOString() }])) } });
    await db.update(agentWakeupRequests).set({ runId }).where(eq(agentWakeupRequests.id, opening.wakeId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", controllerBootId: randomUUID(), controllerGeneration: 1,
      leaseOwner: "the other server", leaseExpiresAt: new Date(Date.now() + 120_000) });
    await db.insert(heartbeatRunEvents).values([{ companyId, runId, agentId, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId: "turn-1" } } },
      ...taken.map((m, n) => ({ companyId, runId, agentId, seq: n + 2, sourceEventId: `entered-${m.id}`, eventType: "item.started",
        payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${m.id}`, payload: { kind: "userMessage" } } } }))]);
    const heartbeat = heartbeatService(db), work = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    const run = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
    const until = async (what: string, done: () => Promise<boolean>) => {
      for (const end = Date.now() + 70_000; !await done(); await new Promise(resolve => setTimeout(resolve, 100))) if (Date.now() > end) throw new Error(`Not in time: ${what}`);
    };
    /** The other server takes the Stop as soon as it is written down, and its box is put away. */
    const ownerTakesTheStop = async () => {
      await until("the Stop is written down", async () => Boolean((await run()).resultJson?.nativeCancellation));
      await db.transaction(async tx => {
        await notifyNativeCancellation(tx, runId);
        await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{nativeCancellation}', ${heartbeatRuns.resultJson}->'nativeCancellation'
          || ${JSON.stringify({ dispatchState: "acknowledged", dispatched: true, acknowledgementAuditId: randomUUID() })}::jsonb)` }).where(eq(heartbeatRuns.id, runId));
      });
      await until("the turn is cancelled", async () => (await run()).status === "cancelled");
      await settle();
    };
    /** The end of the turn's box, and the note that its files were saved but its work is never replayed. */
    const settle = async () => {
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
      const lease = { id: randomUUID(), heartbeatRunId: runId, companyId, provider: "sandbox-test", providerLeaseId: randomUUID() };
      await db.insert(environmentLeases).values({ ...lease, environmentId: environment!.id, issueId, leasePolicy: "reuse_by_environment", status: "released",
        releasedAt: new Date(), cleanupStatus: "success", metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } });
      await db.delete(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation",
        fingerprint: `native-workspace:${runId}`, status: "resolved", outcome: "recovered", ownerType: "system", resolvedAt: new Date(), attemptCount: 1, nextAction: "Saved.",
        evidence: { runId, automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown", recordedAt: new Date().toISOString() } } });
    };
    const reaches = (state: string) => until(`the agent is ${state}`, async () => {
      await work.process(agentId);
      return (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!.lifecycleState === state;
    });
    /** The company's Resume, and its holds taken off this agent as the product's own sweep does. */
    const companyResumes = async () => {
      await emergencyResumeCompany(db, companyId, { actor: { actorType: "user", actorId: person } });
      await db.transaction(tx => applyAgentPolicyHoldsInTransaction(tx as unknown as typeof db, createAgentLifecycleEffects(), companyId, agentId, { companyStatus: "active" }));
    };
    /** The worker's later passes, their waits over: nobody writes. */
    const passes = async () => { for (let pass = 0; pass < 4; pass++) {
      await db.update(agentWakeupRequests).set({ updatedAt: sql`${agentWakeupRequests.updatedAt} - interval '120 seconds'` }).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.status, "deferred_issue_execution")));
      await heartbeat.resumeDeferredExecutionReceipts({ companyId });
    } };
    const next = () => db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), ne(heartbeatRuns.id, runId))).orderBy(asc(heartbeatRuns.createdAt));
    /** Her messages in the order they will be heard: those of the next turn, then those that wait behind it. */
    const heard = async () => {
      const waiting = await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId),
        eq(agentWakeupRequests.status, "deferred_issue_execution"))).orderBy(asc(agentWakeupRequests.requestedAt));
      const runs = await next();
      return { turns: runs.length, by: runs[0]?.responsibleUserId ?? null, first: runs[0] ? queuedCommentIdsFromRunContext(runs[0].contextSnapshot) : [],
        all: [...runs.flatMap(one => queuedCommentIdsFromRunContext(one.contextSnapshot)), ...waiting.flatMap(wake => queuedCommentIdsFromWakePayload(wake.payload))] };
    };
    return { companyId, agentId, runId, person, opening, messages, heartbeat, work, run, ownerTakesTheStop, settle, reaches, passes, next, heard, companyResumes, lifecycle: createAgentLifecycle(db) };
  }

  it.each([["chat", "Pause"], ["task", "Pause"], ["chat", "the company's STOP"], ["task", "the company's STOP"]] as const)(
    "%s, cut by %s on another server: heard once after Resume, and not before", async (kind, by) => {
      const f = await turnAtWork(kind === "chat", 1), stop = by !== "Pause", actor = { actorType: "user" as const, actorId: f.person };
      try {
        const owner = f.ownerTakesTheStop();
        if (stop) await emergencyStopCompany(db, f.companyId, { actor }, { cancelRun: f.heartbeat.cancelRun });
        else await f.lifecycle.pauseAgent(f.agentId);
        await Promise.all([owner, f.reaches("paused")]);
        expect((await f.run()).status).toBe("cancelled");
        await f.passes();
        expect(await f.next(), "nothing begins before Resume").toEqual([]);
        if (stop) await f.companyResumes();
        else await f.lifecycle.resumeAgent(f.agentId);
        await f.reaches("ready");
        await f.passes();
        const heard = await f.heard();
        console.info(`after Resume: ${kind}, ${by}`, JSON.stringify(heard));
        expect(heard).toMatchObject({ turns: 1, by: f.person });
        // On this line one start carries both, in the order in which she wrote them.
        expect(heard.all).toEqual(kind === "chat" ? [f.opening.id, f.messages[0]!.id] : [f.messages[0]!.id]);
      } finally { await f.work.stop(); }
    }, 180_000);

  it.each(["chat", "task"] as const)("%s, cut by Pause after he had copied her picture: the message is heard once more after Resume, and she isn't asked to send it again", async kind => {
    const f = await turnAtWork(kind === "chat", 1), { issueId } = f.opening.context, message = f.messages[0]!.id;
    const [asset] = await db.insert(assets).values({ companyId: f.companyId, provider: "local_disk", objectKey: message, originalFilename: "total.png",
      contentType: "image/png", byteSize: 3, sha256: "0".repeat(64) }).returning();
    await db.insert(issueAttachments).values({ companyId: f.companyId, issueId, assetId: asset!.id, issueCommentId: message });
    await db.insert(activityLog).values({ companyId: f.companyId, actorType: "agent", actorId: f.agentId, runId: f.runId, action: "runner.artifact_install",
      entityType: "issue", entityId: issueId, details: { artifactId: asset!.id, outcome: "completed" } });
    try {
      await f.lifecycle.pauseAgent(f.agentId);
      await Promise.all([f.ownerTakesTheStop(), f.reaches("paused")]);
      await f.lifecycle.resumeAgent(f.agentId);
      await f.reaches("ready");
      await f.passes();
      const heard = await f.heard();
      expect(heard).toMatchObject({ turns: 1, by: f.person });
      expect(heard.all).toEqual(kind === "chat" ? [f.opening.id, message] : [message]);
      const notices = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorType, "system")));
      expect(notices.filter(row => row.body.includes("send the files again"))).toEqual([]);
    } finally { await f.work.stop(); }
  }, 180_000);

  // The agent's places are taken: the turn has a run, but no server has begun it.
  async function leaveInLine(f: Awaited<ReturnType<typeof turnAtWork>>) {
    await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.runId));
    await db.delete(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, f.runId));
    await db.update(heartbeatRuns).set({ status: "queued", startedAt: null, runtimeMode: "legacy", runtimeModeResolvedAt: null, nativeIssueId: null,
      runnerProfileJson: null, resultJson: null }).where(eq(heartbeatRuns.id, f.runId));
    await db.update(agentWakeupRequests).set({ status: "queued" }).where(eq(agentWakeupRequests.id, f.opening.wakeId));
  }

  it.each([["chat", "behind the turn"], ["task", "behind the turn"], ["task", "in line, never begun"], ["chat", "in line, never begun"]] as const)("the company's STOP: %s, a message %s is heard once after Resume", async (kind, where) => {
    const inLine = where !== "behind the turn", f = await turnAtWork(kind === "chat", 0, inLine ? 0 : 1), actor = { actorType: "user" as const, actorId: f.person };
    try {
      if (inLine) await leaveInLine(f);
      const scope = { companyId: f.companyId, issueId: f.opening.context.issueId };
      const watch = async () => {
        if (!inLine) return;
        await f.heartbeat.reconcileStrandedAssignedIssues({ ...scope, skipRelatedRecovery: true });
        await f.heartbeat.checkAssignedWorkInvariant(scope);
        expect((await db.select().from(issues).where(eq(issues.id, scope.issueId)))[0]?.status).toBe("in_progress");
        expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, scope.issueId))).toEqual([]);
        expect(await db.select().from(activityLog).where(and(eq(activityLog.entityId, scope.issueId),
          eq(activityLog.action, "issue.recovery_action_created")))).toEqual([]);
      };
      await Promise.all([inLine ? undefined : f.ownerTakesTheStop(), emergencyStopCompany(db, f.companyId, { actor }, { cancelRun: f.heartbeat.cancelRun })]);
      if (inLine) expect(await f.run()).toMatchObject({ status: "cancelled", errorCode: "company_emergency_stop", startedAt: null });
      await watch();
      await f.reaches("paused");
      if (inLine) await emergencyStopCompany(db, f.companyId, { actor }, { cancelRun: f.heartbeat.cancelRun });
      await f.passes();
      await watch();
      expect(await f.next(), "nothing begins before Resume").toEqual([]);
      await f.companyResumes();
      await watch();
      await f.reaches("ready");
      await watch();
      await f.passes();
      await watch();
      // In a chat that turn answers the question that was cut off as well. In a task it is the work itself, which goes on.
      expect(await f.heard()).toMatchObject({ turns: 1, by: f.person, all: inLine ? [f.opening.id] : [...kind === "chat" ? [f.opening.id] : [], f.messages[0]!.id],
        ...(inLine ? { first: [f.opening.id] } : {}) });
    } finally { await f.work.stop(); }
  }, 180_000);

  it.each(["during STOP", "just after Resume"])("rejects a late stranded handoff for a directly cancelled start %s", async when => {
    const f = await turnAtWork(false, 0), actor = { actorType: "user" as const, actorId: f.person };
    try {
      await leaveInLine(f);
      // No cancellation hook: the fallback writes the code, not a full cancellation receipt.
      await emergencyStopCompany(db, f.companyId, { actor });
      const latestRun = await f.run();
      expect(latestRun).toMatchObject({ status: "cancelled", errorCode: "company_emergency_stop", startedAt: null });
      const [issue] = await db.select().from(issues).where(eq(issues.id, f.opening.context.issueId));
      if (when === "just after Resume") await emergencyResumeCompany(db, f.companyId, { actor });
      // The queue's post-release handoff can arrive after the company changed but the issue did not.
      const recovery = recoveryService(db, { enqueueWakeup: f.heartbeat.wakeup });
      expect.soft(await recovery.escalateStrandedAssignedIssue({ issue: issue!, previousStatus: "in_progress", latestRun })).toBeNull();
      expect.soft((await db.select().from(issues).where(eq(issues.id, issue!.id)))[0]?.status).toBe("in_progress");
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issue!.id))).toEqual([]);
    } finally { await f.work.stop(); }
  });

  it("gives a stopped monitor start first turn and finds work still missing after Resume", async () => {
    const f = await turnAtWork(false, 0), { companyId, agentId } = f, { issueId } = f.opening.context;
    const actor = { actorType: "user" as const, actorId: f.person };
    const old = new Date(Date.now() - 30 * 60_000), missing = randomUUID(), blocked = randomUUID();
    const orphan = { companyId, issueId: missing }, monitor = { companyId, issueId, skipRelatedRecovery: true };
    const report = async () => (await runOwnershipReconciliationPass(db, { state: createOwnershipReportState(), kinds: [], record: false }))
      .violations.filter(v => v.companyId === companyId && v.rule === "I7_visible_next_action" && v.kind === "issue").map(v => v.issueId);
    try {
      await leaveInLine(f);
      const context = { issueId, source: "issue.monitor", wakeReason: "issue_monitor_due" };
      await db.update(heartbeatRuns).set({ contextSnapshot: context, invocationSource: "automation" }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(agentWakeupRequests).set({ requestedByActorType: "system", requestedByActorId: null, reason: context.wakeReason,
        source: "automation", triggerDetail: "system", payload: { issueId }, idempotencyKey: null }).where(eq(agentWakeupRequests.id, f.opening.wakeId));
      await db.delete(issueComments).where(eq(issueComments.id, f.opening.id));
      const task = { companyId, assigneeAgentId: agentId, responsibleUserId: f.person, createdAt: old, updatedAt: old };
      await db.insert(issues).values([{ ...task, id: missing, title: "No start", status: "in_progress" },
        { ...task, id: blocked, title: "Already blocked", status: "blocked" }]);
      const [card] = await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: blocked, kind: "stranded_assigned_issue",
        cause: "stranded_assigned_issue", ownerType: "board", fingerprint: randomUUID(), nextAction: "Review" }).returning();
      expect(await report()).toEqual([missing]);

      // The company was active when this pass looked. Only its agent changes under it, not the task row.
      const racing = recoveryService(db, { enqueueWakeup: f.heartbeat.wakeup, afterStrandedLatestRunRead: async () => {
        await emergencyStopCompany(db, companyId, { actor, reason: "maintenance" }, { cancelRun: f.heartbeat.cancelRun });
        await f.reaches("paused");
      } });
      expect.soft((await racing.reconcileStrandedAssignedIssues({ ...orphan, skipRelatedRecovery: true })).escalated).toBe(0);
      expect(await f.run()).toMatchObject({ status: "cancelled", errorCode: "company_emergency_stop", startedAt: null });
      await f.heartbeat.reconcileStrandedAssignedIssues(monitor);
      // A long stand has spent both the run's settling time and the task's reporting grace.
      await db.update(heartbeatRuns).set({ createdAt: old, finishedAt: old }).where(eq(heartbeatRuns.id, f.runId));
      await db.update(issues).set({ createdAt: old, updatedAt: old }).where(eq(issues.id, issueId));
      expect.soft(await report()).toEqual([]);
      await f.heartbeat.reconcileStrandedAssignedIssues(monitor);
      expect.soft((await f.heartbeat.checkAssignedWorkInvariant(monitor))?.verdict)
        .toMatchObject({ kind: "ok", clause: "waiting", reason: "company_paused" });
      expect(await f.next()).toEqual([]);
      await f.companyResumes();
      await f.reaches("ready");
      const [company] = await db.select().from(companies).where(eq(companies.id, companyId));
      const due = company!.lastResumedAt!.getTime() + SETTLING_GRACE_MS;
      expect.soft(await report()).toEqual([]);
      for (const scope of [monitor, orphan]) {
        const deadlines: number[] = [];
        expect.soft(await f.heartbeat.checkAssignedWorkInvariant({ ...scope, onDeferredDeadline: at => deadlines.push(at) }))
          .toMatchObject({ outcome: "settling" });
        expect.soft(deadlines).toContain(due);
      }
      await f.heartbeat.reconcileStrandedAssignedIssues(monitor);
      await f.heartbeat.reconcileStrandedAssignedIssues(monitor);
      expect(await f.next()).toMatchObject([{ retryOfRunId: f.runId, status: expect.stringMatching(/^(queued|scheduled_retry)$/), contextSnapshot: { issueId } }]);
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.companyId, companyId))).toEqual([card]);
      expect((await db.select().from(issues).where(eq(issues.id, blocked)))[0]?.status).toBe("blocked");
      await db.update(companies).set({ lastResumedAt: old }).where(eq(companies.id, companyId));
      expect(await report()).toEqual([missing]);
      expect((await f.heartbeat.checkAssignedWorkInvariant(orphan))?.verdict).toMatchObject({ kind: "violation", reason: "no_pending_path" });
    } finally { await f.work.stop(); }
  }, 180_000);

  it.each([["one of two was answered in the turn", 2], ["nothing had joined", 0]] as const)("a task: %s", async (_scene, joined) => {
    const f = await turnAtWork(false, joined);
    try {
      if (joined) await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: {
        one: { questionCommentIds: [f.messages[0]!.id] } } })}::jsonb` }).where(eq(heartbeatRuns.id, f.runId));
      await f.lifecycle.pauseAgent(f.agentId);
      await Promise.all([f.ownerTakesTheStop(), f.reaches("paused")]);
      await f.lifecycle.resumeAgent(f.agentId);
      await f.reaches("ready");
      await f.passes();
      expect(await f.heard()).toMatchObject(joined ? { turns: 1, all: [f.messages[1]!.id] } : { turns: 0, all: [] });
    } finally { await f.work.stop(); }
  }, 180_000);
});
