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
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { terminalizeLegacyExecution } from "../services/legacy-execution-recovery.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * Once saved-work recovery gives up, the writer stores the
 * board's hold as resolved with outcome blocked (preserve_without_replay_v1).
 * The task stays blocked, but the board's attention list reads only active or
 * escalated recovery actions, so nobody is told.
 */
suite("a spent saved-work recovery on a still-blocked task", () => {
  const BOARD_USER = "spent-recovery-board";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let companyId = "", agentId = "";

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-spent-recovery-attention-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID(); agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Paperclip", issuePrefix: "SRA",
      requireBoardApprovalForNewAgents: false });
    await db.insert(authUsers).values({ id: BOARD_USER, name: "Board", email: "board@spent-recovery.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: BOARD_USER,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Coder", role: "engineer", status: "idle",
      adapterType: "codex_local", adapterConfig: {}, runtimeConfig: {}, permissions: {} });
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  /** A blocked task whose interrupted run's saved files could not be restored; the real writer records the hold. */
  async function spentRecovery() {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Ship the report", status: "blocked",
      assigneeAgentId: agentId, statusVersion: 3 });
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, invocationSource: "assignment",
      issueId, status: "running", runtimeMode: "legacy", startedAt: new Date(Date.now() - 60_000), nextEventSeq: 1,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" } }).returning();
    const terminal = await terminalizeLegacyExecution({ db, run: run!, status: "failed",
      patch: { finishedAt: new Date(), errorCode: "adapter_failed", resultJson: { workspaceRestoreFailure: "restore_failed",
        workspaceRestoreRecovery: { schema: "paperclip.workspace-restore-recovery.v1", leaseIds: [] } } } });
    expect(terminal?.status).toBe("failed");
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    // As the writer stores a spent recovery: resolved, blocked, the board's, replay blocked.
    expect(hold).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });
    expect(hold!.evidence.automaticRecovery).toMatchObject({ policy: "preserve_without_replay_v1", replay: "blocked" });
    return { issueId, runId, holdId: hold!.id };
  }

  function boardApp() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "session", userId: BOARD_USER, companyIds: [companyId],
        isInstanceAdmin: false };
      next();
    });
    app.use("/api", attentionRoutes(db));
    app.use(errorHandler);
    return app;
  }

  async function boardRecoveryItems() {
    const res = await request(boardApp()).get(`/api/companies/${companyId}/attention?view=company&all=true`);
    expect(res.status).toBe(200);
    return (res.body.items as Array<{ sourceKind: string; subject: { id: string; metadata?: { sourceIssueId?: string } } }>)
      .filter((item) => item.sourceKind === "recovery_action");
  }

  it("lists the spent recovery on the board's attention list while the task stays blocked", async () => {
    const spent = await spentRecovery();
    const [task] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, spent.issueId));
    expect(task?.status).toBe("blocked");

    const items = await boardRecoveryItems();
    expect(items.map((item) => item.subject.id)).toContain(spent.holdId);
  }, 60_000);

  it("drops the spent recovery once the task is done", async () => {
    const spent = await spentRecovery();
    await db.update(issues).set({ status: "done", completedAt: new Date() }).where(eq(issues.id, spent.issueId));

    const items = await boardRecoveryItems();
    expect(items.filter((item) => item.subject.metadata?.sourceIssueId === spent.issueId)).toEqual([]);
  }, 60_000);

  it("lists only the newer active recovery action when one follows the spent recovery", async () => {
    const spent = await spentRecovery();
    const newer = await issueRecoveryActionService(db).upsertSourceScoped({ companyId, sourceIssueId: spent.issueId,
      kind: "active_run_watchdog", ownerType: "board", returnOwnerAgentId: agentId,
      cause: "native_continuation_requires_reconciliation", fingerprint: `native-continuation:${randomUUID()}`,
      evidence: { runId: randomUUID() }, nextAction: "The run stopped before it finished.", maxAttempts: 3,
      wakePolicy: null, supersedeOnIdentityChange: true });

    const items = await boardRecoveryItems();
    expect(items.filter((item) => item.subject.metadata?.sourceIssueId === spent.issueId)
      .map((item) => item.subject.id)).toEqual([newer.id]);
  }, 60_000);
});
