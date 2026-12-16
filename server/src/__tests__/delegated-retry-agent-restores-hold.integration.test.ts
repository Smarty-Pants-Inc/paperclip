import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  principalPermissionGrants,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { agentPermissionGrantRoutes } from "../routes/agent-permission-grants.js";
import { issueRoutes } from "../routes/issues.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { deliverReconciledExecutions } from "../services/execution-recovery-resolution.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueService } from "../services/issues.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * A board user can save a tasks:retry grant so an agent presses Retry for them.
 * When a native run is cut off, Paperclip holds its task with a board-owned
 * reconciliation hold, and the board releases it with the recovery resolve
 * route (outcome restored), which keeps the agent's session. The agent holding
 * the grant should be able to make that same release from its own run.
 */
suite("an agent holding a board user's Retry grant restores a board-owned reconciliation hold", () => {
  const BOARD_USER = "restore-grant-board";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  const OTHER_USER = "restore-grant-other-person";
  let companyId = "", workerId = "", leadId = "", leadRunId = "", peerId = "", peerRunId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-delegated-restore-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); workerId = randomUUID(); leadId = randomUUID(); leadRunId = randomUUID();
    peerId = randomUUID(); peerRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "DRH",
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: BOARD_USER, name: "Board", email: "board@delegated-restore.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(authUsers).values({ id: OTHER_USER, name: "Other person", email: "other@delegated-restore.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: BOARD_USER, status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: OTHER_USER, status: "active", membershipRole: "member" },
    ]);
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
      // Not the CEO and not the worker's manager: only the board user's grant can speak for it.
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "running", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
      { id: peerId, companyId, name: "Peer", role: "engineer", status: "running", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
    ]);
    await db.insert(companyMemberships).values([workerId, leadId, peerId].map((principalId) => ({ companyId,
      principalType: "agent", principalId, status: "active", membershipRole: "member" })));
    for (const [agentId, runId] of [[leadId, leadRunId], [peerId, peerRunId]] as const) {
      const taskId = randomUUID();
      await db.insert(issues).values({ id: taskId, companyId, title: "Watch the team's work", status: "in_progress",
        assigneeAgentId: agentId });
      await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "automation",
        issueId: taskId, status: "running", startedAt: new Date(), contextSnapshot: { issueId: taskId } });
      await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId }).where(eq(issues.id, taskId));
    }
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  function app(actor: Record<string, unknown>) {
    const instance = express();
    instance.use(express.json());
    instance.use((req, _res, next) => { (req as any).actor = actor; next(); });
    instance.use("/api", agentPermissionGrantRoutes(db));
    instance.use("/api", issueRoutes(db, {} as never));
    instance.use(errorHandler);
    return instance;
  }
  const board = () => ({ type: "board", source: "local_implicit", userId: BOARD_USER, companyIds: [companyId],
    isInstanceAdmin: false });
  const lead = (extra: Record<string, unknown> = {}) => ({ type: "agent", source: "agent_jwt", companyId, agentId: leadId,
    runId: leadRunId, onBehalfOfUserId: null, onBehalfOfMemberships: [], ...extra });
  const peer = () => ({ type: "agent", source: "agent_jwt", companyId, agentId: peerId, runId: peerRunId,
    onBehalfOfUserId: null, onBehalfOfMemberships: [] });

  let granted = false;
  /** The board user saves the lead's tasks:retry grant through the real route. */
  async function grantLead() {
    if (granted) return;
    const grant = await request(app(board())).patch(`/api/agents/${leadId}/permission-grants`)
      .send({ permissionKey: "tasks:retry", enabled: true });
    expect(grant.status, JSON.stringify(grant.body)).toBe(200);
    const [saved] = await db.select().from(principalPermissionGrants)
      .where(eq(principalPermissionGrants.principalId, leadId));
    expect(saved).toMatchObject({ permissionKey: "tasks:retry", grantedByUserId: BOARD_USER, scope: null });
    granted = true;
  }
  const holdOf = async (holdId: string) =>
    (await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, holdId)))[0];
  const taskOf = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0];

  /** A worker's native run was cut off; Paperclip blocks its task behind a board-owned reconciliation hold. */
  async function heldTask(task: Partial<typeof issues.$inferInsert> = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "in_progress",
      assigneeAgentId: workerId, ...task });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "automation",
      issueId, nativeIssueId: issueId, status: "cancelled", errorCode: "cancelled", runtimeMode: "native",
      startedAt: new Date(Date.now() - 60_000), finishedAt: new Date(), contextSnapshot: { issueId } });
    // The recovery service call the native executor makes when it parks a run it cannot replay.
    const blocked = await issueService(db).update(issueId, { status: "blocked" });
    const hold = await issueRecoveryActionService(db).upsertSourceScoped({ companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", ownerType: "board", returnOwnerAgentId: workerId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${runId}`,
      evidence: { runId, originalFailureCode: "cancelled",
        nativeFailureBlock: { runId, previousStatus: "in_progress", statusVersion: blocked!.statusVersion } },
      nextAction: "The run stopped before it finished.", maxAttempts: 3, wakePolicy: null, supersedeOnIdentityChange: true });
    expect(hold).toMatchObject({ status: "active", ownerType: "board", cause: "native_continuation_requires_reconciliation" });
    return { issueId, runId, holdId: hold.id };
  }

  const restore = (actor: Record<string, unknown>, held: { issueId: string; holdId: string }) =>
    request(app(actor)).post(`/api/issues/${held.issueId}/recovery-actions/resolve`)
      .send({ actionId: held.holdId, outcome: "restored", sourceIssueStatus: "in_review" });

  it("the board itself can restore the hold this way", async () => {
    const held = await heldTask();
    const res = await restore(board(), held);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held.holdId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
  }, 60_000);

  it("the agent holding the board user's tasks:retry grant restores it from its own run", async () => {
    await grantLead();
    const held = await heldTask();
    const res = await restore(lead(), held);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    expect(await holdOf(held.holdId)).toMatchObject({ status: "resolved", outcome: "restored" });
    expect((await taskOf(held.issueId))?.status).toBe("in_review");
    // One activity row names the agent and the person it acted for.
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.entityId, held.issueId),
      eq(activityLog.action, "issue.restore_requested_by_agent")));
    expect(rows).toHaveLength(1);
    expect(rows[0]).toMatchObject({ actorType: "agent", actorId: leadId,
      details: { grantedByUserId: BOARD_USER, recoveryActionId: held.holdId } });
  }, 60_000);

  it("an agent without the grant is still refused", async () => {
    const held = await heldTask();
    const res = await restore(peer(), held);
    expect(res.status).toBe(403);
    expect(res.body.error).toBe("Agent cannot resolve another owner's recovery action");
    expect(await holdOf(held.holdId)).toMatchObject({ status: "active" });
  }, 60_000);

  it("a scoped key cannot use the grant", async () => {
    await grantLead();
    const held = await heldTask();
    const res = await restore(lead({ keyScope: { kind: "issue", issueId: held.issueId } }), held);
    expect(res.status).toBe(403);
    expect(res.body.error).toBe("Scoped credentials cannot use the Retry grant");
    expect(await holdOf(held.holdId)).toMatchObject({ status: "active" });
  }, 60_000);

  it("the agent cannot restore a task it cannot read", async () => {
    await grantLead();
    const held = await heldTask({ visibility: "private", createdByUserId: OTHER_USER, responsibleUserId: OTHER_USER });
    const res = await restore(lead(), held);
    expect(res.status).not.toBe(200);
    expect(await holdOf(held.holdId)).toMatchObject({ status: "active" });
    const rows = await db.select().from(activityLog).where(and(eq(activityLog.entityId, held.issueId),
      eq(activityLog.action, "issue.restore_requested_by_agent")));
    expect(rows).toEqual([]);
  }, 60_000);

  it("Retries and restores share the per-task daily cap of three", async () => {
    await grantLead();
    const held = await heldTask();
    for (let attempt = 0; attempt < 3; attempt += 1) {
      const retry = await request(app(lead())).post(`/api/issues/${held.issueId}/retry`)
        .send({ idempotencyKey: randomUUID(), observedRunId: held.runId });
      expect(retry.status, JSON.stringify(retry.body)).not.toBe(429);
    }
    const res = await restore(lead(), held);
    expect(res.status, JSON.stringify(res.body)).toBe(429);
    expect(res.body.details?.code ?? res.body.code).toBe("agent_task_retry_cap_reached");
  }, 60_000);

  it("a restore by the agent does not make the grantor the next run's responsible person", async () => {
    await grantLead();
    // The task belongs to another person; its last run ran for them.
    const held = await heldTask({ responsibleUserId: OTHER_USER, createdByUserId: OTHER_USER });
    await db.update(heartbeatRuns).set({ responsibleUserId: OTHER_USER }).where(eq(heartbeatRuns.id, held.runId));
    const before = new Date();
    const res = await request(app(lead())).post(`/api/issues/${held.issueId}/recovery-actions/resolve`)
      .send({ actionId: held.holdId, outcome: "restored", sourceIssueStatus: "todo",
        executionReconciliation: { runId: held.runId, providerStopped: true, actionOutcome: "not_performed",
          outcomeEvidence: "The run was cancelled before it performed any action." } });
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    // The restore hands the task back; Paperclip's continuation worker delivers it to the task's agent.
    await deliverReconciledExecutions(db, heartbeatService(db).wakeup);
    const wakes = (await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, workerId)))
      .filter((wake) => wake.requestedAt >= before && (wake.payload as Record<string, unknown> | null)?.issueId === held.issueId);
    expect(wakes.length, "the restore wakes the task's agent").toBeGreaterThan(0);
    const runs = (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.issueId, held.issueId)))
      .filter((run) => run.id !== held.runId);
    for (const wake of wakes) {
      expect((wake.payload as Record<string, unknown>)?.responsibleUserId ?? null).not.toBe(BOARD_USER);
    }
    for (const run of runs) {
      expect(run.responsibleUserId, `run ${run.id}`).not.toBe(BOARD_USER);
      expect((run.contextSnapshot as Record<string, unknown> | null)?.responsibleUserId ?? null).not.toBe(BOARD_USER);
    }
    // The task's agent runs for the task's own person, as its last run did.
    expect(runs.map((run) => run.responsibleUserId)).toEqual([OTHER_USER]);
    expect(wakes.map((wake) => `${wake.requestedByActorType}:${wake.requestedByActorId}`)).toEqual(["system:execution-recovery"]);
  }, 60_000);
  it("refuses a restore on a person's own chat, and allows one on work bound to an external chat", async () => {
    await grantLead();
    const ownChat = await heldTask({ assigneeAgentId: workerId, conversationAgentId: workerId, conversationUserId: OTHER_USER,
      conversationState: "active", createdByUserId: OTHER_USER });
    const refused = await restore(lead(), ownChat);
    expect(refused.status).toBe(403);
    expect(refused.body.error).toBe("Only the conversation owner can restore a chat run");
    expect(await holdOf(ownChat.holdId)).toMatchObject({ status: "active" });

    const channelTask = await heldTask({ originKind: "chat_channel", createdByUserId: OTHER_USER });
    const allowed = await restore(lead(), channelTask);
    expect(allowed.status, JSON.stringify(allowed.body)).toBe(200);
    expect(await holdOf(channelTask.holdId)).toMatchObject({ status: "resolved", outcome: "restored" });
  }, 60_000);
});
