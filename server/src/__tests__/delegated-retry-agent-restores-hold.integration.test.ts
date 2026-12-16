import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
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
  let companyId = "", workerId = "", leadId = "", leadRunId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-delegated-restore-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); workerId = randomUUID(); leadId = randomUUID(); leadRunId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "DRH",
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: BOARD_USER, name: "Board", email: "board@delegated-restore.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: BOARD_USER,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
      // Not the CEO and not the worker's manager: only the board user's grant can speak for it.
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "running", adapterType: "paperclip_runner",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
    ]);
    await db.insert(companyMemberships).values([workerId, leadId].map((principalId) => ({ companyId,
      principalType: "agent", principalId, status: "active", membershipRole: "member" })));
    const leadTaskId = randomUUID();
    await db.insert(issues).values({ id: leadTaskId, companyId, title: "Watch the team's work", status: "in_progress",
      assigneeAgentId: leadId });
    await db.insert(heartbeatRuns).values({ id: leadRunId, companyId, agentId: leadId, invocationSource: "automation",
      issueId: leadTaskId, status: "running", startedAt: new Date(), contextSnapshot: { issueId: leadTaskId } });
    await db.update(issues).set({ checkoutRunId: leadRunId, executionRunId: leadRunId }).where(eq(issues.id, leadTaskId));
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
  const lead = () => ({ type: "agent", source: "agent_jwt", companyId, agentId: leadId, runId: leadRunId,
    onBehalfOfUserId: null, onBehalfOfMemberships: [] });

  /** A worker's native run was cut off; Paperclip blocks its task behind a board-owned reconciliation hold. */
  async function heldTask() {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Review the pull request", status: "in_progress",
      assigneeAgentId: workerId });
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
    const grant = await request(app(board())).patch(`/api/agents/${leadId}/permission-grants`)
      .send({ permissionKey: "tasks:retry", enabled: true });
    expect(grant.status, JSON.stringify(grant.body)).toBe(200);
    const [saved] = await db.select().from(principalPermissionGrants)
      .where(eq(principalPermissionGrants.principalId, leadId));
    expect(saved).toMatchObject({ permissionKey: "tasks:retry", grantedByUserId: BOARD_USER, scope: null });

    const held = await heldTask();
    const res = await restore(lead(), held);
    expect(res.status, JSON.stringify(res.body)).toBe(200);
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, held.holdId));
    expect(hold).toMatchObject({ status: "resolved", outcome: "restored" });
  }, 60_000);
});
