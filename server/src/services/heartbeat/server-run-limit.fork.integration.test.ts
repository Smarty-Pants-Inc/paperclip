import type { Db } from "@paperclipai/db";
import { agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues } from "@paperclipai/db";
import type { PatchInstanceGeneralSettings } from "@paperclipai/shared";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { createHeartbeatQueueTestDependencies } from "../../__tests__/helpers/heartbeat-queue.js";
import { executionProjectionsForRuns } from "../execution-projection.js";
import { instanceSettingsService } from "../instance-settings.js";
import { createHeartbeatQueue } from "./queue.js";

// Fork: the server-wide running-runs limit is one stored runtime setting that
// every role reads with a short cache, not a per-process environment value.
// Today an api role and a controller role each keep their own
// PAPERCLIP_SERVER_MAX_RUNNING_RUNS copy, so changing it needs every process
// restarted and the board projection can disagree with controller admission.
// Real PostgreSQL, the real queue/claim path and the real projection; only run
// execution is the existing queue test stub so a claimed run stays running.
const support = await getEmbeddedPostgresTestSupport();
if (!support.supported) console.warn(`Skipping server run limit database test: ${support.reason}`);

describe.skipIf(!support.supported)("one runtime setting for the server-wide running-runs limit", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-fork-server-run-limit");
    db = createDb(database.connectionString, { maxConnections: 8 });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  beforeEach(async () => {
    await db.execute(sql`truncate table instance_settings restart identity cascade`);
    await db.execute(sql`truncate table companies restart identity cascade`);
  });

  afterEach(() => {
    vi.unstubAllEnvs();
    vi.restoreAllMocks();
  });

  it("applies a runtime change to controller admission and board projection without restart, and lowering only stops new starts", async () => {
    const [company] = await db.insert(companies).values({ name: "Runtime limit", issuePrefix: "RL" }).returning();
    const ownerId = "runtime-limit-owner";
    await db.insert(authUsers).values({
      id: ownerId,
      name: "Owner",
      email: "runtime-limit-owner@paperclip.test",
      createdAt: new Date(),
      updatedAt: new Date(),
    }).onConflictDoNothing();
    await db.insert(companyMemberships).values({
      companyId: company!.id,
      principalType: "user",
      principalId: ownerId,
      status: "active",
      membershipRole: "operator",
    });
    await db.update(companies).set({ defaultResponsibleUserId: ownerId }).where(eq(companies.id, company!.id));
    const makeAgent = async (name: string) => (await db.insert(agents).values({
      companyId: company!.id,
      name,
      role: "engineer",
      status: "idle",
      adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { maxConcurrentRuns: 5 } },
    }).returning())[0]!;
    const busy = await makeAgent("Busy");
    const worker = await makeAgent("Worker");

    // One other agent's run already holds a server slot.
    const [running] = await db.insert(heartbeatRuns).values({
      companyId: company!.id,
      agentId: busy.id,
      status: "running",
      invocationSource: "automation",
      triggerDetail: "system",
      startedAt: new Date(),
    }).returning();
    const [task] = await db.insert(issues).values({
      companyId: company!.id,
      title: "First task",
      status: "todo",
      assigneeAgentId: worker.id,
    }).returning();
    const [queued] = await db.insert(heartbeatRuns).values({
      companyId: company!.id,
      agentId: worker.id,
      status: "queued",
      invocationSource: "automation",
      triggerDetail: "system",
      contextSnapshot: { issueId: task!.id, taskId: task!.id, wakeReason: "issue_assigned" },
    }).returning();

    const deps = createHeartbeatQueueTestDependencies(db);
    deps.getAgent.mockImplementation(async (id: string) =>
      (await db.select().from(agents).where(eq(agents.id, id)))[0] ?? null);
    deps.instanceSettings.getExperimental.mockResolvedValue(
      {} as Awaited<ReturnType<typeof deps.instanceSettings.getExperimental>>,
    );
    deps.canStartNewExternalBotWork.mockResolvedValue(true);
    const queue = createHeartbeatQueue(db, deps);
    const settle = async () => {
      while (deps.activeRunExecutionPromises.size > 0) {
        await Promise.allSettled([...deps.activeRunExecutionPromises]);
      }
    };
    const statusOf = async (runId: string) =>
      (await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!.status;

    // Each server role runs in its own process with its own unchanged copy of
    // the environment value. Give each call the value that role's process holds.
    const asRole = async <T>(envLimit: string, work: () => Promise<T>): Promise<T> => {
      vi.stubEnv("PAPERCLIP_SERVER_MAX_RUNNING_RUNS", envLimit);
      return work();
    };
    const project = (envLimit: string, runId: string) =>
      asRole(envLimit, () => executionProjectionsForRuns(db, company!.id, [runId]));
    const admit = (envLimit: string, runId: string) =>
      asRole(envLimit, async () => {
        await queue.resumeQueuedRunsAfterDrain();
        await settle();
        return statusOf(runId);
      });

    // Before a stored setting exists, the environment value is the default.
    // The controller's copy (1) holds the queued run; the api's copy (60)
    // projects it as startable. Today the two roles disagree.
    expect((await project("1", queued!.id)).get(queued!.id)?.cause).toBe("server_at_capacity");
    expect((await project("60", queued!.id)).get(queued!.id)?.cause).not.toBe("server_at_capacity");
    expect(await admit("1", queued!.id)).toBe("queued");

    // Change the stored limit at runtime, with no restart of either role.
    await instanceSettingsService(db).updateGeneral(
      { serverMaxRunningRuns: 2 } as unknown as PatchInstanceGeneralSettings,
    );

    // Both roles now apply 2: one running run leaves one free slot, so the
    // controller admits the queued run and the board projection agrees it is
    // not held by the server limit, even though each role's env copy differs.
    const controllerView = (await project("1", queued!.id)).get(queued!.id);
    const apiView = (await project("60", queued!.id)).get(queued!.id);
    expect(controllerView?.cause).not.toBe("server_at_capacity");
    expect(apiView?.cause).not.toBe("server_at_capacity");
    expect(apiView?.cause ?? null).toBe(controllerView?.cause ?? null);
    expect(await admit("1", queued!.id)).toBe("running");

    // Lowering the limit stops only new starts: both running runs keep running.
    await instanceSettingsService(db).updateGeneral(
      { serverMaxRunningRuns: 1 } as unknown as PatchInstanceGeneralSettings,
    );
    expect(await statusOf(running!.id)).toBe("running");
    expect(await statusOf(queued!.id)).toBe("running");

    const [secondTask] = await db.insert(issues).values({
      companyId: company!.id,
      title: "Second task",
      status: "todo",
      assigneeAgentId: worker.id,
    }).returning();
    const [next] = await db.insert(heartbeatRuns).values({
      companyId: company!.id,
      agentId: worker.id,
      status: "queued",
      invocationSource: "automation",
      triggerDetail: "system",
      contextSnapshot: { issueId: secondTask!.id, taskId: secondTask!.id, wakeReason: "issue_assigned" },
    }).returning();
    expect(await admit("1", next!.id)).toBe("queued");
    expect((await project("1", next!.id)).get(next!.id)?.cause).toBe("server_at_capacity");
    expect((await project("60", next!.id)).get(next!.id)?.cause).toBe("server_at_capacity");
  }, 120_000);
});
