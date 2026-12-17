import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { errorHandler } from "../middleware/index.js";
import { attentionRoutes } from "../routes/attention.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();
const suite = support.supported ? describe : describe.skip;

/**
 * When a native run stops before it finishes on its assignee's open task,
 * Paperclip holds the task for reconciliation. While the system's own recovery
 * can still act on that hold, nothing about the task belongs in a person's
 * Inbox; the person is told only once the system has given up.
 */
suite("a native run's terminal hold while the system can still recover it", () => {
  const PERSON = "native-hold-person";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-hold-owner-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@native-hold.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);

  afterAll(async () => { await db?.$client.end({ timeout: 1 }); await temporary?.cleanup(); });

  let seq = 0;
  async function company() {
    seq += 1;
    const companyId = randomUUID(), workerId = randomUUID(), leadId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Native hold ${seq}`, issuePrefix: `NH${seq}`,
      requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "codex_local",
        adapterConfig: {}, runtimeConfig: {}, permissions: {} },
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "running", adapterType: "codex_local",
        adapterConfig: {}, runtimeConfig: {}, permissions: {}, reportsTo: leadId },
    ]);
    return { companyId, workerId, leadId };
  }

  /** The person's task; the worker's native run on it is cut off by the system. */
  async function cutOffRun(companyId: string, workerId: string, task: Partial<typeof issues.$inferInsert> = {}) {
    const issueId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Write the quarterly summary", status: "in_progress",
      assigneeAgentId: workerId, createdByUserId: PERSON, originKind: "manual", ...task });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, invocationSource: "assignment",
      triggerDetail: "system", status: "running", runtimeMode: "native", nativeIssueId: issueId, driverKind: "codex",
      startedAt: new Date(Date.now() - 60_000), contextSnapshot: { issueId, taskId: issueId } });
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
    await db.update(issues).set({ checkoutRunId: runId, executionRunId: runId, executionLockedAt: new Date() })
      .where(eq(issues.id, issueId));
    await heartbeatService(db).cancelRun(runId, "The controller stopped", { errorCode: "cancelled",
      suppressImmediateRecovery: true });
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(holds, "Paperclip holds the task for reconciliation").toEqual([expect.objectContaining({
      cause: "native_continuation_requires_reconciliation", status: "active" })]);
    const [row] = await db.select({ status: issues.status }).from(issues).where(eq(issues.id, issueId));
    expect(row?.status).toBe("blocked");
    return { issueId, runId, hold: holds[0]! };
  }

  function boardApp(companyId: string) {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      (req as any).actor = { type: "board", source: "session", userId: PERSON, companyIds: [companyId], isInstanceAdmin: false };
      next();
    });
    app.use("/api", attentionRoutes(db));
    app.use(errorHandler);
    return app;
  }

  /** Every Inbox item, in both views, that is about the task, whatever kind of card carries it. */
  async function inboxItemsAbout(companyId: string, issueId: string) {
    const found: Array<{ view: string; kind: string; id: string }> = [];
    for (const view of ["mine", "company"]) {
      const res = await request(boardApp(companyId)).get(`/api/companies/${companyId}/attention?view=${view}&all=true`);
      expect(res.status).toBe(200);
      for (const item of res.body.items as Array<Record<string, unknown>>) {
        if (JSON.stringify(item).includes(issueId)) found.push({ view, kind: String(item.sourceKind), id: String(item.id) });
      }
    }
    return found;
  }

  it("puts nothing about the task in the person's Inbox while the system can still recover it", async () => {
    const { companyId, workerId } = await company();
    const cut = await cutOffRun(companyId, workerId);

    expect(await inboxItemsAbout(companyId, cut.issueId)).toEqual([]);
  }, 60_000);
});
