import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { join } from "node:path";
import express from "express";
import request from "supertest";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests,
  agents,
  authUsers,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  projects,
} from "@paperclipai/db";
import { startRecoveryPostgres } from "../__tests__/helpers/recovery-postgres.js";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { createLocalDiskStorageProvider } from "../storage/local-disk-provider.js";
import { createStorageService } from "../storage/service.js";
import { headlessChannelsSchemasRoutes } from "./headless-channels-schemas.js";
import { issueRoutes } from "./issues.js";

const POOL_CONNECTIONS = 2;
const CONCURRENT_REQUESTS = 6;
const COMPLETION_DEADLINE_MS = 15_000;

async function completeWithin<T>(promise: Promise<T>, label: string): Promise<T> {
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    return await Promise.race([
      promise,
      new Promise<never>((_, reject) => {
        timer = setTimeout(() => {
          reject(
            new Error(
              `${label} did not complete within ${COMPLETION_DEADLINE_MS}ms with a ${POOL_CONNECTIONS}-connection pool`,
            ),
          );
        }, COMPLETION_DEADLINE_MS);
      }),
    ]);
  } finally {
    if (timer) clearTimeout(timer);
  }
}

describe("low-trust assignee boundary checks on intake use the open transaction", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let batchDb: ReturnType<typeof createDb>;
  let channelDb: ReturnType<typeof createDb>;
  const originalAgentJwtSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = "intake-boundary-pool-test-secret";
    temporary = await startRecoveryPostgres("low-trust-intake-pool-");
    batchDb = createDb(temporary.connectionString, {
      maxConnections: POOL_CONNECTIONS,
    });
    channelDb = createDb(temporary.connectionString, {
      maxConnections: POOL_CONNECTIONS,
    });
  }, 60_000);

  afterAll(async () => {
    await batchDb?.$client.end({ timeout: 1 });
    await channelDb?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    if (originalAgentJwtSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalAgentJwtSecret;
  });

  async function fixture(db: ReturnType<typeof createDb>) {
    const companyId = randomUUID();
    const managerId = randomUUID();
    const workerId = randomUUID();
    const runId = randomUUID();
    const insideProjectId = randomUUID();
    const outsideProjectId = randomUUID();
    const userId = randomUUID();
    const channelPath = `boundary-pool-${randomUUID().slice(0, 8)}`;
    const now = new Date();
    await db.insert(authUsers).values({
      id: userId,
      name: "Owner",
      email: `${userId}@example.test`,
      createdAt: now,
      updatedAt: now,
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Intake Boundary Pool",
      issuePrefix: `P${companyId.slice(0, 7)}`,
      defaultResponsibleUserId: userId,
    });
    await db.insert(projects).values([
      { id: insideProjectId, companyId, name: "Project A", status: "in_progress" },
      { id: outsideProjectId, companyId, name: "Project B", status: "in_progress" },
    ]);
    await db.insert(agents).values([
      {
        id: managerId,
        companyId,
        name: "Manager",
        role: "ceo",
        status: "running",
        adapterType: "paperclip_runner",
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      },
      {
        id: workerId,
        companyId,
        name: "Worker",
        role: "engineer",
        status: "idle",
        adapterType: "paperclip_runner",
        permissions: {
          trustPreset: "low_trust_review",
          authorizationPolicy: {
            trustBoundary: { mode: "low_trust_review", companyId, projectIds: [insideProjectId] },
          },
        },
        runtimeConfig: { heartbeat: { wakeOnDemand: true, maxConcurrentRuns: 1 } },
      },
    ]);
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId: managerId,
      status: "running",
      startedAt: now,
    });
    const token = createLocalAgentJwt(managerId, companyId, "paperclip_runner", runId, null);
    if (!token) throw new Error("Agent JWT secret is not configured");
    const app = express();
    app.use(express.json());
    app.use(
      actorMiddleware(db, {
        deploymentMode: "authenticated",
        resolveSession: async () => null,
      }),
    );
    app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    app.use(
      "/api",
      issueRoutes(
        db,
        createStorageService(
          createLocalDiskStorageProvider(join(tmpdir(), `boundary-pool-${randomUUID()}`)),
        ),
      ),
    );
    app.use(errorHandler);
    const post = (path: string) =>
      request(app).post(path).set("Authorization", `Bearer ${token}`);
    const rows = async () =>
      (await db.select().from(issues).where(eq(issues.companyId, companyId))).map((row) => ({
        title: row.title,
        projectId: row.projectId,
        assigneeAgentId: row.assigneeAgentId,
        status: row.status,
      }));
    const wakes = () =>
      db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, workerId));
    return {
      companyId,
      insideProjectId,
      outsideProjectId,
      workerId,
      channelPath,
      post,
      rows,
      wakes,
    };
  }

  it("completes more concurrent assigned batch creations than the pool has connections", async () => {
    const f = await fixture(batchDb);
    const pending = Array.from({ length: CONCURRENT_REQUESTS }, (_, index) =>
      f
        .post(`/api/companies/${f.companyId}/issues/batch`)
        .send({
          projectId: f.insideProjectId,
          tasks: [
            {
              key: `pool-batch-${index}`,
              title: `Boundary pool batch ${index}`,
              assigneeAgentId: f.workerId,
            },
          ],
        })
        .then((response) => ({ index, response })),
    );

    const responses = await completeWithin(
      Promise.all(pending),
      "concurrent assigned batch creations",
    );
    for (const { index, response } of responses) {
      expect.soft(response.status, `${index}: ${JSON.stringify(response.body)}`).toBe(201);
    }
    await completeWithin(
      (async () => {
        const rows = await f.rows();
        expect.soft(rows).toHaveLength(CONCURRENT_REQUESTS);
        for (const row of rows) {
          expect.soft(row.projectId).toBe(f.insideProjectId);
          expect.soft(row.assigneeAgentId).toBe(f.workerId);
        }
        expect.soft(await f.wakes()).toHaveLength(0);
      })(),
      "persisted batch rows",
    );
  });

  it("completes more concurrent assigned channel posts than the pool has connections", async () => {
    const f = await fixture(channelDb);
    const channel = await f
      .post(`/api/companies/${f.companyId}/channels`)
      .send({
        path: f.channelPath,
        defaultProjectId: f.insideProjectId,
      });
    expect(channel.status, channel.body.error).toBe(201);

    const pending = Array.from({ length: CONCURRENT_REQUESTS }, (_, index) =>
      f
        .post(`/api/companies/${f.companyId}/channels/posts`)
        .send({
          channel: f.channelPath,
          status: "todo",
          title: `Boundary pool post ${index}`,
          assigneeAgentId: f.workerId,
          idempotencyKey: `pool-post-${index}-${f.channelPath}`,
        })
        .then((response) => ({ index, response })),
    );

    const responses = await completeWithin(
      Promise.all(pending),
      "concurrent assigned channel posts",
    );
    for (const { index, response } of responses) {
      expect.soft(response.status, `${index}: ${JSON.stringify(response.body)}`).toBe(201);
    }
    await completeWithin(
      (async () => {
        const rows = await f.rows();
        expect.soft(rows).toHaveLength(CONCURRENT_REQUESTS);
        for (const row of rows) {
          expect.soft(row.projectId).toBe(f.insideProjectId);
          expect.soft(row.assigneeAgentId).toBe(f.workerId);
        }
        expect.soft(await f.wakes()).toHaveLength(0);
      })(),
      "persisted channel post rows",
    );
  });
});
