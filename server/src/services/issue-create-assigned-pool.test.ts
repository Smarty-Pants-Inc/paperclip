// Regression: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21909
// Upstream: https://github.com/paperclipai/paperclip/issues/18700
// Single-connection transaction shape: https://github.com/paperclipai/paperclip/pull/18744
import { randomUUID } from "node:crypto";
import { performance } from "node:perf_hooks";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents,
  closeRegisteredClients,
  companies,
  companyMemberships,
  createDb,
  databaseClientOptionsFromEnv,
  issues,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { issueService } from "./issues.js";

const CREATE_DEADLINE_MS = 10_000;
const APPLICATION_NAME = "issue-create-assigned-pool";

describe("user issue creation with a one-connection pool", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let svc: ReturnType<typeof issueService>;
  let companyId: string;
  let agentId: string;
  let userId: string;

  beforeAll(async () => {
    // Unsupported Postgres must fail this regression suite, not silently skip it.
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-assigned-create-pool-");
  }, 30_000);

  beforeEach(async () => {
    // Exercise DATABASE_POOL_MAX parsing without leaking process.env changes.
    db = createDb(temporary.connectionString, {
      ...databaseClientOptionsFromEnv({ DATABASE_POOL_MAX: "1" }),
      applicationName: APPLICATION_NAME,
    });
    expect(db.$client.options.max).toBe(1);
    svc = issueService(db);
    companyId = randomUUID();
    agentId = randomUUID();
    userId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Assigned create pool regression",
      issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 8).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(companyMemberships).values({
      companyId,
      principalType: "user",
      principalId: userId,
      membershipRole: "member",
      status: "active",
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Assignable engineer",
      role: "engineer",
      status: "active",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
  });

  afterEach(async () => {
    await closeRegisteredClients(temporary.connectionString, { scope: "database" });
  });

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function boundedCreate<T>(operation: Promise<T>): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const started = performance.now();
    try {
      const result = await Promise.race([
        operation,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => reject(new Error(
            `Issue create exceeded ${CREATE_DEADLINE_MS}ms with DATABASE_POOL_MAX=1`,
          )), CREATE_DEADLINE_MS);
        }),
      ]);
      console.info("assigned-pool-completed", JSON.stringify({
        maxConnections: db.$client.options.max,
        elapsedMs: performance.now() - started,
      }));
      return result;
    } catch (error) {
      // Diagnostic connection is NOT available to the service's exhausted pool.
      // Capture the real backend state before releasing its held transaction.
      const observer = createDb(temporary.connectionString, { maxConnections: 1 });
      try {
        const backends = await observer.execute(sql`
          select state, wait_event_type, wait_event, query
          from pg_stat_activity
          where datname = current_database() and application_name = ${APPLICATION_NAME}
        `);
        console.info("assigned-pool-failure-backends", JSON.stringify(backends));
      } finally {
        await observer.$client.end({ timeout: 0 });
        // Reject the queued query and join the transaction before teardown.
        await db.$client.end({ timeout: 0 });
        await operation.catch(() => undefined);
      }
      throw error;
    } finally {
      clearTimeout(timer);
    }
  }

  it("CONTROL: creates an unassigned backlog issue without an outer transaction", async () => {
    const created = await boundedCreate(svc.create(companyId, {
      title: "Unassigned backlog control",
      status: "backlog",
      assigneeAgentId: null,
      createdByUserId: userId,
      workspaceSelectionActor: { type: "board", userId },
    }));
    const [stored] = await db.select().from(issues).where(eq(issues.id, created.id));
    expect(stored).toMatchObject({
      id: created.id,
      companyId,
      status: "backlog",
      assigneeAgentId: null,
      createdByUserId: userId,
    });
  }, 15_000);

  it("creates a user-authored agent-assigned todo issue on the caller transaction", async () => {
    // routes/issues.ts createAcceptedIssue takes this road for a user actor,
    // an assigned agent, and todo (not backlog/done/cancelled). This isolates
    // svc.create's real transaction preamble; it does not test HTTP or enqueue.
    const created = await boundedCreate(db.transaction(async (tx) =>
      svc.create(companyId, {
        title: "User-authored assigned todo regression",
        status: "todo",
        assigneeAgentId: agentId,
        createdByUserId: userId,
        actorResponsibleUserId: userId,
        workspaceSelectionActor: { type: "board", userId },
      }, tx),
    ));
    expect(created.assigneeAgentId).toBe(agentId);
    const [stored] = await db.select().from(issues).where(eq(issues.id, created.id));
    expect(stored).toMatchObject({
      id: created.id,
      companyId,
      status: "todo",
      assigneeAgentId: agentId,
      createdByUserId: userId,
      responsibleUserId: userId,
    });
  }, 15_000);
});
