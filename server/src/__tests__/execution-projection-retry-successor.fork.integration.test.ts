import { randomUUID } from "node:crypto";
import express from "express";
import { eq, sql } from "drizzle-orm";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns,
  issueRelations,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlan } from "./helpers/query-plan.js";
import { errorHandler } from "../middleware/index.js";
import { activityRoutes } from "../routes/activity.js";
import { executionProjectionsForRuns } from "../services/execution-projection.js";
import { heartbeatService } from "../services/heartbeat.js";

// A server-retried failure continues in a new run whose retryOfRunId names the
// failed run. The board reads successorRunId from the run projection: it hides
// the automatic failure notice only when that field names the successor.
const support = await getEmbeddedPostgresTestSupport();
const now = new Date("2026-12-21T06:30:00.000Z");
const at = (secondsBeforeNow: number) => new Date(now.getTime() - secondsBeforeNow * 1000);

describe.skipIf(!support.supported)("automatic retry successor projection", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("execution-projection-retry-successor-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function fixture() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    await db.insert(companies).values({
      id: companyId,
      name: "Automatic retry projection",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
    });
    await db.insert(agents).values({ id: agentId, companyId, name: "Writer" });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Continue after a server retry",
      status: "blocked",
      assigneeAgentId: agentId,
    });
    const failedRun = async (createdAt: Date) => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({
        id,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
        scopeKind: "issue",
        runtimeMode: "native",
        status: "failed",
        errorCode: "native_provider_terminal_failed",
        contextSnapshot: { issueId },
        createdAt,
        startedAt: new Date(createdAt.getTime() + 1_000),
        finishedAt: new Date(createdAt.getTime() + 60_000),
      });
      return id;
    };
    const automaticRetry = async (parentRunId: string, createdAt: Date, status = "queued") => {
      const id = randomUUID();
      await db.insert(heartbeatRuns).values({
        id,
        companyId,
        agentId,
        issueId,
        nativeIssueId: issueId,
        scopeKind: "issue",
        runtimeMode: "native",
        status,
        retryOfRunId: parentRunId,
        contextSnapshot: { issueId },
        createdAt,
      });
      return id;
    };
    return { companyId, agentId, issueId, failedRun, automaticRetry };
  }

  it("fills successorRunId from an automatic retry for a failed native run", async () => {
    const f = await fixture();
    const failedRunId = await f.failedRun(at(180));
    const retryRunId = await f.automaticRetry(failedRunId, at(30));

    const projection = (await executionProjectionsForRuns(db, f.companyId, [failedRunId], now)).get(failedRunId);

    expect(projection?.successorRunId).toBe(retryRunId);
  });

  it("uses the newest automatic retry when several runs name the failed run", async () => {
    const f = await fixture();
    const failedRunId = await f.failedRun(at(240));
    await f.automaticRetry(failedRunId, at(90));
    const newestRetryId = await f.automaticRetry(failedRunId, at(10));

    const projection = (await executionProjectionsForRuns(db, f.companyId, [failedRunId], now)).get(failedRunId);

    expect(projection?.successorRunId).toBe(newestRetryId);
  });

  it("keeps a coordinator-recorded successor ahead of an automatic retry", async () => {
    const f = await fixture();
    const failedRunId = await f.failedRun(at(180));
    await f.automaticRetry(failedRunId, at(30));
    const recordedSuccessorId = randomUUID();
    await db.insert(nativeRunFinalizations).values({
      runId: failedRunId,
      companyId: f.companyId,
      issueId: f.issueId,
      phase: "terminal_failure",
      failureDetail: { successorRunId: recordedSuccessorId },
    });

    const projection = (await executionProjectionsForRuns(db, f.companyId, [failedRunId], now)).get(failedRunId);

    expect(projection?.successorRunId).toBe(recordedSuccessorId);
  });

  it("reads automatic retry successors for a batch of failed runs with the runs themselves", async () => {
    const f = await fixture();
    const firstFailedId = await f.failedRun(at(300));
    const secondFailedId = await f.failedRun(at(280));
    const firstRetryId = await f.automaticRetry(firstFailedId, at(40));
    const secondRetryId = await f.automaticRetry(secondFailedId, at(20));

    const { result: projections, queries } = await captureClientQueries(db, () =>
      executionProjectionsForRuns(db, f.companyId, [firstFailedId, secondFailedId], now));

    expect(projections.get(firstFailedId)?.successorRunId).toBe(firstRetryId);
    expect(projections.get(secondFailedId)?.successorRunId).toBe(secondRetryId);
    expect(queries.filter(({ query }) => query.includes('from "heartbeat_runs"'))).toHaveLength(1);
  });

  it("reads retry successors through an index that covers retries in every status", async () => {
    const f = await fixture();
    const failedId = await f.failedRun(at(300));
    const finishedRetryId = await f.automaticRetry(failedId, at(60), "failed");
    await db.execute(sql`insert into heartbeat_runs (company_id, agent_id, status, created_at)
      select ${f.companyId}::uuid, ${f.agentId}::uuid, 'succeeded', now() - make_interval(mins => n)
      from generate_series(1, 20000) n`);
    await db.execute(sql`analyze heartbeat_runs`);

    const { result: projections, queries } = await captureClientQueries(db, () =>
      executionProjectionsForRuns(db, f.companyId, [failedId], now));

    // A retry that already ran (here it failed too) is still the failed run's successor.
    expect(projections.get(failedId)?.successorRunId).toBe(finishedRetryId);
    const retryQuery = queries.find(({ query }) => query.includes('from "heartbeat_runs"'));
    expect(retryQuery).toBeDefined();
    // The generic plan on a long history: no scan of the whole run table.
    const planDb = createDb(database.connectionString, { maxConnections: 1 });
    let plan: Awaited<ReturnType<typeof explainGenericPlan>>;
    try {
      plan = await explainGenericPlan(planDb, retryQuery!);
    } finally {
      await planDb.$client.end({ timeout: 5 });
    }
    expect(plan.filter((node) => node.relation === "heartbeat_runs" && node.type === "Seq Scan")).toEqual([]);
    expect(plan.some((node) => node.index === "heartbeat_runs_company_retry_of_idx")).toBe(true);
  });

  // The run page offers Retry on a failed run that names no successor, and never on a
  // cancelled one. A retry that never ran must not take the button away.
  it("names no successor after a new dependency cancels the automatic retry before it starts", async () => {
    const f = await fixture();
    const heartbeat = heartbeatService(db);
    await db.update(agents).set({ status: "idle", adapterType: "process" }).where(eq(agents.id, f.agentId));
    await db.update(companies).set({ defaultResponsibleUserId: "responsible-user" }).where(eq(companies.id, f.companyId));
    await db.update(issues).set({ status: "in_progress" }).where(eq(issues.id, f.issueId));
    const failedId = await f.failedRun(at(300));
    await db.update(heartbeatRuns).set({
      runtimeMode: "legacy",
      errorCode: "adapter_failed",
      resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
    }).where(eq(heartbeatRuns.id, failedId));

    const scheduled = await heartbeat.scheduleBoundedRetry(failedId, { now, random: () => 0 });
    if (scheduled.outcome !== "scheduled" || !scheduled.run) throw new Error(`Expected a scheduled retry: ${JSON.stringify(scheduled)}`);
    const read = async () => (await executionProjectionsForRuns(db, f.companyId, [failedId], now)).get(failedId);
    expect((await read())?.successorRunId).toBe(scheduled.run.id);

    const [blocker] = await db.insert(issues).values({ companyId: f.companyId, title: "Required first", status: "todo" }).returning();
    await db.insert(issueRelations).values({
      companyId: f.companyId, issueId: blocker!.id, relatedIssueId: f.issueId, type: "blocks",
    });
    await heartbeat.promoteDueScheduledRetries(scheduled.run.scheduledRetryAt!);

    const [retry] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, scheduled.run.id));
    expect(retry).toMatchObject({
      status: "cancelled", startedAt: null, errorCode: "issue_dependencies_blocked", retryOfRunId: failedId,
    });
    expect(await read()).toMatchObject({ phase: "failed", successorRunId: null });
  });

  it("names only a retry that is pending, running, done, or offers Retry itself", async () => {
    const f = await fixture();
    for (const status of ["scheduled_retry", "queued", "running", "succeeded", "failed", "timed_out", "cancelled", "interrupted"]) {
      const failedId = await f.failedRun(at(300));
      const olderId = await f.automaticRetry(failedId, at(200), "failed");
      const newestId = await f.automaticRetry(failedId, at(100), status);
      await db.update(heartbeatRuns).set({ startedAt: at(90) }).where(eq(heartbeatRuns.id, newestId));
      const projection = (await executionProjectionsForRuns(db, f.companyId, [failedId], now)).get(failedId);
      expect(projection?.successorRunId, status).toBe(["cancelled", "interrupted"].includes(status) ? olderId : newestId);
    }
  });

  it("names the retry in a task's full, selected and recent run lists", async () => {
    const f = await fixture();
    const failedId = await f.failedRun(at(300));
    const retryId = await f.automaticRetry(failedId, at(200), "cancelled");
    const app = express();
    app.use((req, _res, next) => {
      req.actor = { type: "board", source: "local_implicit", companyIds: [f.companyId], userId: "viewer" };
      next();
    });
    app.use("/api", activityRoutes(db));
    app.use(errorHandler);
    const successorIn = async (query: Record<string, string>) => {
      const { body } = await request(app).get(`/api/issues/${f.issueId}/runs`).query(query).expect(200);
      const row = body.find((run: { runId: string }) => run.runId === failedId);
      expect(Object.keys(row).filter((key) => key.startsWith("_"))).toEqual([]);
      return row.execution.successorRunId;
    };
    const lists: Record<string, string>[] = [{}, { runIds: failedId }, { view: "recent" }];
    for (const query of lists) expect(await successorIn(query), JSON.stringify(query)).toBeNull();
    await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, retryId));
    for (const query of lists) expect(await successorIn(query), JSON.stringify(query)).toBe(retryId);
  });
});
