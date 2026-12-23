import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import {
  companies, connectionGrants, createDb, issueConnectionContentDeletions, issues,
  toolApplications, toolConnectionContentDeletions, toolConnections, toolInvocations,
} from "@paperclipai/db";
import { errorHandler } from "../middleware/index.js";
import { toolAccessRoutes } from "../routes/tool-access.js";
import { createDeliveryWorkCoordinator } from "../services/delivery-work-coordinator.js";
import { registerGoogleTechnicalInformationWork } from "../services/google-technical-information-work.js";
import { issueService } from "../services/issues.js";
import { registerToolConnectionContentDeletionWork } from "../services/tool-connection-content-deletion-work.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const support = await getEmbeddedPostgresTestSupport();
const flag = "PAPERCLIP_CONNECTION_CONTENT_DELETION";
const refusal = "Deletion is switched off on this server; nothing was removed. The request was raised for a decision.";

describe.skipIf(!support.supported)("connection content deletion switched off", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const board = express();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-connection-deletion-off-");
    db = createDb(database.connectionString);
    board.use(express.json());
    board.use((req, _res, next) => {
      req.actor = { type: "board", userId: "board-user", isInstanceAdmin: true, source: "local_implicit" };
      next();
    });
    board.use("/api", toolAccessRoutes(db));
    board.use(errorHandler);
  }, 30_000);
  afterAll(async () => { await database?.cleanup(); });
  beforeEach(() => { vi.stubEnv(flag, "off"); });
  afterEach(() => { vi.unstubAllEnvs(); });

  async function fixture() {
    const companyId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Deletion control", issuePrefix: `DC${companyId.slice(0, 6).toUpperCase()}` });
    const applicationId = randomUUID();
    await db.insert(toolApplications).values({ id: applicationId, companyId, name: "Google Workspace", type: "mcp_http" });
    const connectionId = randomUUID();
    await db.insert(toolConnections).values({
      id: connectionId, companyId, applicationId, name: "Google", uid: randomUUID(), transport: "mcp_remote",
      status: "active", config: { sourceTemplateKey: "google-workspace" },
    });
    const url = `/api/tool-connections/${connectionId}`;
    const jobs = () => db.select().from(toolConnectionContentDeletions).where(eq(toolConnectionContentDeletions.connectionId, connectionId));
    return { companyId, connectionId, url, jobs };
  }

  it("refuses Delete data without recording a request", async () => {
    const { url, jobs } = await fixture();
    const response = await request(board).post(`${url}/stored-content/deletion`);
    expect(response.status).toBe(403);
    expect(response.body.error).toBe(refusal);
    expect(await jobs()).toEqual([]);
  });

  it("refuses combined deletion before archiving, but still permits ordinary removal", async () => {
    const { url, connectionId, jobs } = await fixture();
    const response = await request(board).delete(`${url}?deleteStoredContent=true`);
    expect(response.status).toBe(403);
    expect(response.body.error).toBe(refusal);
    const connection = async () => (await db.select().from(toolConnections).where(eq(toolConnections.id, connectionId)))[0];
    expect((await connection())?.status).toBe("active");
    expect(await jobs()).toEqual([]);
    await request(board).delete(url).expect(200);
    expect((await connection())?.status).toBe("archived");
    // Switched off, access ending queues nothing; the case is raised as a task instead.
    expect(await jobs()).toEqual([]);
  });

  it("revokes Google access without recording an automatic deletion", async () => {
    const { companyId, connectionId, url, jobs } = await fixture();
    const id = randomUUID();
    await db.insert(connectionGrants).values({ id, companyId, connectionId, kind: "organization", status: "active" });
    await request(board).delete(`${url}/grants/${id}`).expect(200);
    const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, id));
    expect(grant?.status).toBe("revoked");
    expect(await jobs()).toEqual([]);
    await request(board).post(`${url}/stored-content/deletion`).expect(403);
    expect(await jobs()).toEqual([]);
  });

  it("removes a task with a tool call and records the automatic deletion for later", async () => {
    const { companyId, connectionId } = await fixture();
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Read the notes" });
    await db.insert(toolInvocations).values({ companyId, connectionId, issueId, toolName: "read_doc", status: "succeeded" });
    await issueService(db).remove(issueId);
    expect(await db.select().from(issues).where(eq(issues.id, issueId))).toEqual([]);
    const jobs = await db.select().from(issueConnectionContentDeletions).where(eq(issueConnectionContentDeletions.issueId, issueId));
    expect(jobs).toMatchObject([{ status: "pending" }]);
  });

  it("exposes a parked deletion to the dialog without changing the record", async () => {
    const { url, jobs } = await fixture();
    vi.stubEnv(flag, "on");
    await request(board).post(`${url}/stored-content/deletion`).expect(202);
    const pending = await jobs();
    vi.stubEnv(flag, "off");
    for (const path of ["/stored-content", "/stored-content/deletion"]) {
      const response = await request(board).get(`${url}${path}`).expect(200);
      expect(response.body).toMatchObject({ contentDeletionDisabled: true, deletion: { id: pending[0]!.id, status: "pending" } });
    }
    expect(await jobs()).toEqual(pending);
  });

  it("leaves an earlier request pending while the worker only raises cases, but runs Google technical retention", async () => {
    const { companyId, connectionId, url, jobs } = await fixture();
    vi.stubEnv(flag, "on");
    await request(board).post(`${url}/stored-content/deletion`).expect(202);
    const pending = await jobs();
    expect(pending[0]?.status).toBe("pending");
    vi.stubEnv(flag, "off");
    const id = randomUUID();
    await db.insert(toolInvocations).values({
      id, companyId, connectionId, toolName: "read_doc", status: "failed", errorMessage: "quota exceeded",
      createdAt: new Date(Date.now() - 31 * 86_400_000),
    });
    const errors: unknown[] = [];
    const canRun = () => true;
    const coordinator = createDeliveryWorkCoordinator({ owner: db, canRun, onError: error => errors.push(error) });
    let deletion: ReturnType<typeof registerToolConnectionContentDeletionWork> | null = registerToolConnectionContentDeletionWork(db, coordinator, canRun);
    const retention = registerGoogleTechnicalInformationWork(db, coordinator, canRun);
    try {
      await Promise.all([deletion.ready, retention.ready]);
      expect(errors).toEqual([]);
      const [call] = await db.select().from(toolInvocations).where(eq(toolInvocations.id, id));
      expect(call).toMatchObject({ status: "failed", errorMessage: null });
      expect(await jobs()).toEqual(pending);
      // Switched off, the worker writes owed cases only; stop it before the switched-on worker takes the queue.
      await deletion.stop();
      deletion = null;
      vi.stubEnv(flag, "on");
      // A server restarted with the switch on.
      const restarted = createDeliveryWorkCoordinator({ owner: db, canRun, onError: error => errors.push(error) });
      const resumed = registerToolConnectionContentDeletionWork(db, restarted, canRun);
      try {
        await resumed.ready;
        expect(errors).toEqual([]);
        expect((await jobs())[0]?.status).toBe("completed");
      } finally {
        await resumed.stop();
        await restarted.stop();
      }
    } finally {
      await deletion?.stop();
      await retention.stop();
      await coordinator.stop();
    }
  });
});
