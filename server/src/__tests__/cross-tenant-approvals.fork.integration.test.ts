import { afterAll, beforeAll, describe, expect, it } from "vitest";
import express from "express";
import request from "supertest";
import { agents, approvals, companies, companyMemberships, createDb, type Db } from "@paperclipai/db";
import { eq } from "drizzle-orm";
import {
  getEmbeddedPostgresTestSupport,
  startEmbeddedPostgresTestDatabase,
} from "./helpers/embedded-postgres.js";
import { approvalRoutes } from "../routes/approvals.js";
import { errorHandler } from "../middleware/error-handler.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

// Fork: approving a proposal whose agent is not activated answers 422 and leaves the proposal open.
// cross-tenant-approvals.test.ts, "never activates or rejects another company's pending agent when deciding a legacy approval", expects 200 there.
describeEmbeddedPostgres("an old hire proposal that names another company’s agent", () => {
  let db!: Db;
  let cleanupDb!: () => Promise<void>;
  let companyAId!: string;
  let companyBId!: string;
  let pendingAgentBId!: string;

  beforeAll(async () => {
    const pg = await startEmbeddedPostgresTestDatabase("paperclip-approvals-tenant-");
    db = createDb(pg.connectionString);
    cleanupDb = pg.cleanup;

    const [companyA] = await db.insert(companies).values({ name: "Tenant A", issuePrefix: "TA", status: "active" }).returning();
    const [companyB] = await db.insert(companies).values({ name: "Tenant B", issuePrefix: "TB", status: "active" }).returning();
    companyAId = companyA!.id;
    companyBId = companyB!.id;

    await db.insert(companyMemberships).values({
      companyId: companyAId,
      principalType: "user",
      principalId: "user-a",
      status: "active",
      membershipRole: "owner",
    });

    const [pendingB] = await db.insert(agents).values({
      companyId: companyBId,
      name: "Pending Victim Agent",
      role: "engineer",
      status: "pending_approval",
      lifecycleState: "pending_approval",
      adapterType: "process",
    }).returning();
    pendingAgentBId = pendingB!.id;
  }, 60_000);

  afterAll(async () => {
    await cleanupDb();
  });

  function makeApp() {
    const app = express();
    app.use(express.json());
    app.use((req, _res, next) => {
      req.actor = {
        type: "board",
        userId: "user-a",
        source: "session",
        isInstanceAdmin: false,
        companyIds: [companyAId],
      };
      next();
    });
    app.use("/api", approvalRoutes(db));
    app.use(errorHandler);
    return app;
  }

  it("refuses the approval, and neither approve nor reject touches that agent", async () => {
    const app = makeApp();
    const [legacyApprove] = await db.insert(approvals).values({
      companyId: companyAId,
      type: "hire_agent",
      status: "pending",
      payload: { agentId: pendingAgentBId, name: "Hijacked" },
    }).returning();

    const approveRes = await request(app)
      .post(`/api/approvals/${legacyApprove!.id}/approve`)
      .send({ decisionNote: "approve" });
    expect(approveRes.status).toBe(422);
    const [kept] = await db.select().from(approvals).where(eq(approvals.id, legacyApprove!.id));
    expect(kept?.status).toBe("pending");
    const [afterApprove] = await db.select().from(agents).where(eq(agents.id, pendingAgentBId));
    expect(afterApprove?.status).toBe("pending_approval");
    expect(afterApprove?.lifecycleState).toBe("pending_approval");

    const [legacyReject] = await db.insert(approvals).values({
      companyId: companyAId,
      type: "hire_agent",
      status: "pending",
      payload: { agentId: pendingAgentBId, name: "Hijacked" },
    }).returning();

    const rejectRes = await request(app)
      .post(`/api/approvals/${legacyReject!.id}/reject`)
      .send({ decisionNote: "reject" });
    expect(rejectRes.status).toBe(200);
    const [afterReject] = await db.select().from(agents).where(eq(agents.id, pendingAgentBId));
    expect(afterReject?.status).toBe("pending_approval");
    expect(afterReject?.lifecycleState).toBe("pending_approval");
  });
});
