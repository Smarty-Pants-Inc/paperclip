// Regression probe: https://github.com/Smarty-Pants-Inc/smarty-dev/issues/21909
// Extends issue-create-assigned-pool.test.ts with a project-primary-workspace arm.
// Real postgres.js / embedded Postgres / issueService; no product modifications.
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { performance } from "node:perf_hooks";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  agents, closeRegisteredClients, companies, companyMemberships, createDb,
  databaseClientOptionsFromEnv, executionWorkspaces, issues, projects,
  projectWorkspaces, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { issueService } from "./issues.js";
import { invalidateInstanceSettingsCache } from "./instance-settings-cache.js";

const DEADLINE_MS = 10_000;
const APPLICATION_NAME = "issue-create-project-workspace-pool";

type ObservedQuery = {
  state: unknown;
  handler: (query: ObservedQuery) => unknown;
  resolve: (...args: unknown[]) => unknown;
  reject: (...args: unknown[]) => unknown;
};
type Acquire = { statement: string; stack: string; query: ObservedQuery };

// postgres.js has no public pg.Pool.connect/waitingCount. Its real Query.handler
// is the pool admission seam; Query.state is assigned only by Connection.execute.
// Observe that seam through unsafe's returned query, without replacing the pool,
// editing the driver, invoking then(), or starting/resolving any extra query.
function observePool(db: ReturnType<typeof createDb>) {
  const pending = new Set<Acquire>();
  const client = db.$client;
  const unsafe = client.unsafe;
  let settingsReads = 0;
  client.unsafe = function (...args: Parameters<typeof unsafe>) {
    const query = unsafe.apply(client, args);
    const observed = query as unknown as ObservedQuery;
    const previousLimit = Error.stackTraceLimit;
    Error.stackTraceLimit = 100;
    const stack = new Error("real postgres.js pool acquisition").stack ?? "";
    Error.stackTraceLimit = previousLimit;
    const entry = { statement: String(args[0]), stack, query: observed };
    if (/instance_settings/.test(entry.statement)) settingsReads++;
    const handler = observed.handler;
    observed.handler = function (q) {
      pending.add(entry);
      return handler(q);
    };
    for (const key of ["resolve", "reject"] as const) {
      const settle = observed[key];
      observed[key] = function (...values) {
        pending.delete(entry);
        return settle(...values);
      };
    }
    return query;
  } as typeof unsafe;
  return {
    settingsReads: () => settingsReads,
    snapshot: () => {
      const acquiring = [...pending].filter(entry => entry.query.state == null);
      return {
        driver: "postgres.js", maxConnections: client.options.max,
        waitingCount: acquiring.length,
        inFlightWithConnection: [...pending].filter(entry => entry.query.state != null).length,
        waiting: acquiring.map(({ statement, stack }) => ({ statement, stack })),
      };
    },
  };
}

describe("cold project workspace create with a one-connection pool", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let svc: ReturnType<typeof issueService>;
  let observed: ReturnType<typeof observePool>;
  let companyId: string;
  let agentId: string;
  let userId: string;
  let projectId: string;
  let sourceId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-workspace-create-pool-");
  }, 30_000);

  beforeEach(async () => {
    db = createDb(temporary.connectionString, {
      ...databaseClientOptionsFromEnv({ DATABASE_POOL_MAX: "1" }),
      applicationName: APPLICATION_NAME,
    });
    expect(db.$client.options.max).toBe(1);
    observed = observePool(db);
    svc = issueService(db);
    companyId = randomUUID(); agentId = randomUUID(); userId = randomUUID();
    projectId = randomUUID(); sourceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Workspace pool probe",
      issuePrefix: `T${companyId.replaceAll("-", "").slice(0, 8).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false });
    await db.insert(companyMemberships).values({ companyId, principalType: "user",
      principalId: userId, membershipRole: "member", status: "active" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Assignable engineer",
      role: "engineer", status: "active", adapterType: "codex_local",
      adapterConfig: {}, runtimeConfig: {}, permissions: {} });
    // Identical fixture for W0 and W1: only create's projectId differs.
    await db.insert(projects).values({ id: projectId, companyId,
      name: "Workspace project", status: "in_progress" });
    // A configured source (a path): since upstream #25212 (40dd8a3e5a) a project
    // source with no path and no repository leaves a new task unbound.
    await db.insert(projectWorkspaces).values({ id: sourceId, companyId, projectId,
      name: "PRIMARY workspace", isPrimary: true, cwd: tmpdir() });
    await db.insert(executionWorkspaces).values({ id: randomUUID(), companyId,
      projectId, projectWorkspaceId: sourceId, name: "Primary execution workspace",
      mode: "shared_workspace", strategyType: "project_primary", status: "active",
      providerType: "local_path" });
    const [source] = await db.select().from(projectWorkspaces).where(eq(projectWorkspaces.id, sourceId));
    expect(source.isPrimary).toBe(true);
    // Exported production invalidation increments generation; every existing
    // cached entry now misses. Also a fresh db key, with zero prior settings reads.
    expect(observed.settingsReads()).toBe(0);
    invalidateInstanceSettingsCache();
    console.info("workspace-pool-cold-cache", JSON.stringify({
      method: "explicit invalidateInstanceSettingsCache immediately before create; fresh DB client",
      settingsReadsBeforeCreate: observed.settingsReads(), maxConnections: db.$client.options.max,
    }));
  });

  afterEach(async () => {
    await closeRegisteredClients(temporary.connectionString, { scope: "database" });
  });
  afterAll(async () => { await temporary?.cleanup(); });

  async function boundedCreate<T>(arm: string, operation: Promise<T>): Promise<T> {
    let timer: ReturnType<typeof setTimeout> | undefined;
    const started = performance.now();
    try {
      const result = await Promise.race([operation, new Promise<never>((_, reject) => {
        timer = setTimeout(() => reject(new Error(`${arm}: create exceeded ${DEADLINE_MS}ms`)), DEADLINE_MS);
      })]);
      console.info("workspace-pool-completed", JSON.stringify({ arm,
        elapsedMs: performance.now() - started, pool: observed.snapshot() }));
      return result;
    } catch (error) {
      // Snapshot JS admissions BEFORE opening the independent diagnostic client.
      const pool = observed.snapshot();
      const observer = createDb(temporary.connectionString, {
        maxConnections: 1, applicationName: "workspace-pool-observer",
      });
      try {
        const backends = await observer.execute(sql`
          select pid, application_name, state, wait_event_type, wait_event,
            pg_blocking_pids(pid) as blocking_pids, query
          from pg_stat_activity where datname = current_database() order by pid
        `);
        // Holder LAST statement first, then the waiting JS query/stack (which
        // cannot appear in pg_stat_activity until the pool grants a connection).
        console.info("workspace-pool-deadline-backends", JSON.stringify({ arm, backends }));
        console.info("workspace-pool-deadline-acquisitions", JSON.stringify({ arm, ...pool }));
      } finally {
        await observer.$client.end({ timeout: 0 });
        await db.$client.end({ timeout: 0 });
        await operation.catch(() => undefined);
      }
      throw error;
    } finally { clearTimeout(timer); }
  }

  for (const arm of ["W0", "W1"]) {
    it(`${arm}: assigned todo caller-transaction create ${arm === "W1" ? "with PRIMARY project workspace" : "without projectId"}`, async () => {
      const created = await boundedCreate(arm, db.transaction(tx => svc.create(companyId, {
        title: "User-authored assigned todo workspace regression", status: "todo",
        assigneeAgentId: agentId, createdByUserId: userId, actorResponsibleUserId: userId,
        workspaceSelectionActor: { type: "board", userId },
        ...(arm === "W1" ? { projectId } : {}),
      }, tx)));
      const [stored] = await db.select().from(issues).where(eq(issues.id, created.id));
      expect(stored).toMatchObject({ id: created.id, companyId, status: "todo",
        assigneeAgentId: agentId, createdByUserId: userId, responsibleUserId: userId,
        projectId: arm === "W1" ? projectId : null,
        projectWorkspaceId: arm === "W1" ? sourceId : null });
    }, 15_000);
  }
});
