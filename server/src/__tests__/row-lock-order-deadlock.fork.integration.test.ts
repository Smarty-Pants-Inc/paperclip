import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createPostgresWatchdogAdapter } from "../modules/active-run-watchdog/adapters/postgres.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";

const embeddedPostgresSupport = await getEmbeddedPostgresTestSupport();
const describeEmbeddedPostgres = embeddedPostgresSupport.supported ? describe : describe.skip;

function errorSqlState(error: unknown): string | undefined {
  let current: unknown = error;
  for (let depth = 0; depth < 4 && current && typeof current === "object"; depth += 1) {
    if ("code" in current && typeof (current as { code?: unknown }).code === "string") {
      return (current as { code: string }).code;
    }
    current = "cause" in current ? (current as { cause?: unknown }).cause : undefined;
  }
  return undefined;
}

function describeError(error: unknown): string {
  return `${errorSqlState(error) ?? postgresErrorCode(error) ?? "no SQLSTATE"}: ${String(error)}`;
}

describeEmbeddedPostgres("row-lock order deadlock (issues before heartbeat_runs)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("row-lock-order-deadlock-");
    db = createDb(temporary.connectionString, { maxConnections: 6 });
  }, 90_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const issueId = randomUUID();
    const runId = randomUUID();
    const startedAt = new Date(Date.now() - 60_000);
    await db.insert(companies).values({
      id: companyId,
      name: "Row Lock Order Co",
      issuePrefix: `L${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Worker",
      role: "engineer",
      status: "active",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(heartbeatRuns).values({
      id: runId,
      companyId,
      agentId,
      status: "running",
      invocationSource: "assignment",
      startedAt,
      contextSnapshot: { issueId },
    });
    await db.insert(issues).values({
      id: issueId,
      companyId,
      title: "Source-resolved task",
      status: "done",
      priority: "medium",
      assigneeAgentId: agentId,
      executionRunId: runId,
      executionAgentNameKey: "worker",
      executionLockedAt: startedAt,
    });
    return { companyId, agentId, issueId, runId, startedAt };
  }

  /** Poll the database lock-wait signal with one deadline; no fixed sleep. */
  async function waitForFoldLockWait(foldOutcome: Promise<unknown>) {
    let settled = false;
    const tracked = foldOutcome.then(
      (value) => {
        settled = true;
        return value;
      },
      (error) => {
        settled = true;
        throw error;
      },
    );
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      if (settled) throw new Error("the fold transaction finished without waiting on a row lock");
      const [row] = await db.execute<{ waiting: number }>(sql`
        select count(*)::int as waiting from pg_stat_activity
        where wait_event_type = 'Lock' and query not like '%pg_stat_activity%'`);
      if (Number(row?.waiting ?? 0) > 0) return;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error("the fold transaction never waited on the issue/run row lock");
  }

  it("does not deadlock against an issues-then-heartbeat_runs writer (40P01 on the old run-then-issue fold)", async () => {
    const { companyId, issueId, runId, startedAt } = await seed();
    const adapter = createPostgresWatchdogAdapter(db);
    const run = await adapter.findRunForCompany(companyId, runId);
    const sourceIssue = await adapter.findSourceIssue(companyId, issueId);
    expect(run).not.toBeNull();
    expect(sourceIssue).not.toBeNull();

    let issueLockedResolve!: () => void;
    const issueLocked = new Promise<void>((resolve) => {
      issueLockedResolve = resolve;
    });
    let releaseCompetitorResolve!: () => void;
    const releaseCompetitor = new Promise<void>((resolve) => {
      releaseCompetitorResolve = resolve;
    });
    let released = false;
    const release = () => {
      if (released) return;
      released = true;
      releaseCompetitorResolve();
    };

    // Issues-first writer: holds the issue row, then wants the run row.
    const competitor = db.transaction(async (tx) => {
      await tx.execute(sql`set local deadlock_timeout = '200ms'`);
      await tx.execute(sql`set local statement_timeout = '12s'`);
      await tx.select({ id: issues.id }).from(issues)
        .where(eq(issues.id, issueId)).for("update");
      issueLockedResolve();
      await releaseCompetitor;
      await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId)).for("update");
    });
    const competitorOutcome = competitor.then(
      () => ({ ok: true as const }),
      (error: unknown) => ({ ok: false as const, error }),
    );

    const now = new Date();
    const fold = adapter.foldSourceResolvedRun(companyId, {
      run: run!,
      sourceIssue: sourceIssue!,
      evidence: {
        kind: "activity",
        id: randomUUID(),
        createdAt: startedAt,
        action: "issue.updated",
      },
      existingEvaluation: null,
      silenceStartedAt: startedAt,
      silenceAgeMs: 60_000,
      cleanup: { attempted: false, outcome: "no_process_metadata", adapterType: "process" },
      now,
    });
    const foldOutcome = fold.then(
      (value) => ({ ok: true as const, value }),
      (error: unknown) => ({ ok: false as const, error }),
    );

    try {
      await issueLocked;
      await waitForFoldLockWait(foldOutcome);
    } finally {
      release();
    }

    const [competitorResult, foldResult] = await Promise.all([competitorOutcome, foldOutcome]);
    expect(
      competitorResult.ok,
      `issues-first writer failed: ${competitorResult.ok ? "ok" : describeError(competitorResult.error)}`,
    ).toBe(true);
    expect(
      foldResult.ok,
      `run-then-issue fold failed: ${foldResult.ok ? "ok" : describeError(foldResult.error)}`,
    ).toBe(true);
    if (!foldResult.ok) throw foldResult.error;
    expect(foldResult.value).toMatchObject({ kind: "folded" });

    const [storedRun] = await db.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
      .where(eq(heartbeatRuns.id, runId));
    const [storedIssue] = await db.select({ executionRunId: issues.executionRunId }).from(issues)
      .where(eq(issues.id, issueId));
    expect(storedRun?.status).toBe("succeeded");
    expect(storedIssue?.executionRunId).toBeNull();
  }, 30_000);
});
