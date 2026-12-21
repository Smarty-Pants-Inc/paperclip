import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agents,
  authUsers,
  budgetReservations,
  companies,
  companyMemberships,
  createDb,
  heartbeatRuns,
  issues,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { drainHeartbeatRunsToQuiescence } from "./helpers/drain-heartbeat-runs.js";
import { heartbeatService } from "../services/heartbeat.js";

const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a run cancelled at startup by reassignment", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let root: string;
  let heartbeat: ReturnType<typeof heartbeatService>;

  beforeAll(async () => {
    root = await mkdtemp(path.join(tmpdir(), "paperclip-startup-reassignment-"));
    vi.stubEnv("PAPERCLIP_HOME", path.join(root, "home"));
    database = await startEmbeddedPostgresTestDatabase("paperclip-startup-reassignment");
    db = createDb(database.connectionString);
    heartbeat = heartbeatService(db);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    if (db && heartbeat) await drainHeartbeatRunsToQuiescence(db, heartbeat);
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (root) await rm(root, { recursive: true, force: true });
  }, 60_000);

  async function seedRun(patch: Partial<typeof heartbeatRuns.$inferInsert> = {}, reservation = false) {
    const userId = randomUUID();
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const issuePrefix = `RSC${randomUUID().slice(0, 6).toUpperCase()}`;
    await db.insert(authUsers).values({
      id: userId,
      name: "Responsible user",
      email: `${userId}@example.test`,
      createdAt: new Date(),
      updatedAt: new Date(),
    });
    await db.insert(companies).values({
      id: companyId,
      name: "Startup reassignment co",
      issuePrefix,
      defaultResponsibleUserId: userId,
    });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: userId, membershipRole: "owner", status: "active" },
      { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" },
    ]);
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Process worker",
      adapterType: "process",
      adapterConfig: { command: process.execPath, args: ["-e", "process.exit(0)"] },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 2 } },
      status: "idle",
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      identifier: `${issuePrefix}-1`,
      title: "Reassigned task",
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
      responsibleUserId: userId,
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      issueId,
      status: "queued",
      runtimeMode: "legacy",
      invocationSource: "assignment",
      triggerDetail: "system",
      responsibleUserId: userId,
      contextSnapshot: { issueId, wakeReason: "issue_assigned" },
      ...patch,
    });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    if (reservation) {
      await db.insert(budgetReservations).values({
        companyId,
        runId,
        agentId,
        amountCents: "0",
        state: "held",
      });
    }
    return { companyId, agentId, issueId, runId, userId };
  }

  it("ends as cancelled with the recorded errorCode instead of failed/adapter_failed", async () => {
    const f = await seedRun({
      resultJson: {
        startupCancellation: {
          errorCode: "issue_reassigned",
          requestedAt: new Date().toISOString(),
          beforeNativeSelection: false,
        },
      },
    });

    await heartbeat.resumeQueuedRunsAfterDrain({ companyId: f.companyId });
    await heartbeat.drainActiveRunExecutions();

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({
      status: "cancelled",
      errorCode: "issue_reassigned",
    });
    expect(run?.resultJson?.startupCancellation).toMatchObject({ errorCode: "issue_reassigned" });
  });

  it("keeps other budget reservation refusals as failed/adapter_failed", async () => {
    const f = await seedRun({}, true);

    await heartbeat.resumeQueuedRunsAfterDrain({ companyId: f.companyId });
    await heartbeat.drainActiveRunExecutions();

    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({
      status: "failed",
      errorCode: "adapter_failed",
      error: "Provider dispatch has already reserved this run",
    });
  });
});
