import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issues } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { issueService } from "../services/issues.js";
import { workProductService } from "../services/work-products.js";
import { postgresErrorCode } from "../services/transient-lock-contention.js";
import type { ImportIssueCommentRow, ImportIssueWorkProductRow } from "../services/import-write-types.js";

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

function isDeadlock(error: unknown): boolean {
  return errorSqlState(error) === "40P01" || postgresErrorCode(error) === "40P01";
}

describeEmbeddedPostgres("issue-row lock order deadlock (ascending issues.id)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("issue-row-lock-order-deadlock-");
    db = createDb(temporary.connectionString, { maxConnections: 8 });
  }, 90_000);

  afterAll(async () => {
    await temporary?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID();
    const agentId = randomUUID();
    const firstIssueId = randomUUID();
    const secondIssueId = randomUUID();
    const ordered = [firstIssueId, secondIssueId].sort();
    await db.insert(companies).values({
      id: companyId,
      name: "Issue Lock Order Co",
      issuePrefix: `I${companyId.replace(/-/g, "").slice(0, 6).toUpperCase()}`,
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
    await db.insert(issues).values([
      { id: ordered[0]!, companyId, title: "First issue", status: "todo", priority: "medium", assigneeAgentId: agentId },
      { id: ordered[1]!, companyId, title: "Second issue", status: "todo", priority: "medium", assigneeAgentId: agentId },
    ]);
    return { companyId, agentId, lowIssueId: ordered[0]!, highIssueId: ordered[1]! };
  }

  function workProductRows(companyId: string, issueIds: [string, string]): ImportIssueWorkProductRow[] {
    return issueIds.map((issueId, index) => ({
      companyId,
      issueId,
      projectId: null,
      type: "document",
      provider: "manual",
      externalId: null,
      title: `Imported product ${index + 1}`,
      url: null,
      status: "open",
      reviewState: "none",
      isPrimary: false,
      healthStatus: "unknown",
      summary: null,
      metadata: null,
      executionWorkspaceId: null,
      runtimeServiceId: null,
      createdByRunId: null,
      sourceTrust: null,
    }));
  }

  function commentRows(companyId: string, issueIds: [string, string]): ImportIssueCommentRow[] {
    return issueIds.map((issueId, index) => ({
      id: randomUUID(),
      companyId,
      issueId,
      body: `Imported comment ${index + 1}`,
      authorType: "system",
      authorAgentId: null,
      authorUserId: null,
      presentation: null,
      metadata: null,
      createdAt: new Date("2026-01-01T00:00:00.000Z"),
    }));
  }

  async function waitForLockWaiters(minimum: number) {
    const deadline = Date.now() + 10_000;
    while (Date.now() < deadline) {
      const [row] = await db.execute<{ waiting: number }>(sql`
        select count(*)::int as waiting from pg_stat_activity
        where wait_event_type = 'Lock' and query not like '%pg_stat_activity%'`);
      if (Number(row?.waiting ?? 0) >= minimum) return;
      await new Promise((resolve) => setTimeout(resolve, 20));
    }
    throw new Error(`timed out waiting for ${minimum} lock waiter(s)`);
  }

  it("createManyForImport and addImportedComments do not deadlock when given the same two issues in reverse row order", async () => {
    const { companyId, agentId, lowIssueId, highIssueId } = await seed();
    const products = workProductService(db);
    const issuesSvc = issueService(db);

    let barrierLockedResolve!: () => void;
    const barrierLocked = new Promise<void>((resolve) => {
      barrierLockedResolve = resolve;
    });
    let releaseBarrierResolve!: () => void;
    const releaseBarrier = new Promise<void>((resolve) => {
      releaseBarrierResolve = resolve;
    });

    const barrierTx = db.transaction(async (tx) => {
      await tx.execute(sql`set local statement_timeout = '25s'`);
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, agentId)).for("update");
      barrierLockedResolve();
      await releaseBarrier;
    });
    await barrierLocked;

    // Sent in ascending order, and in descending order: on the old code each call locks its
    // first issue row then blocks on the shared agent row before reaching the second issue.
    const firstCall = products.createManyForImport(
      workProductRows(companyId, [lowIssueId, highIssueId]),
      agentId,
      companyId,
    );
    const secondCall = issuesSvc.addImportedComments(
      commentRows(companyId, [highIssueId, lowIssueId]),
      agentId,
      companyId,
    );

    await waitForLockWaiters(2);
    releaseBarrierResolve();
    await barrierTx;

    const settled = await Promise.allSettled([firstCall, secondCall]);
    const deadlocks = settled.filter((result) => result.status === "rejected" && isDeadlock(result.reason));
    expect(
      deadlocks,
      settled.map((result) => result.status === "rejected" ? String(result.reason) : "fulfilled").join(" | "),
    ).toHaveLength(0);
    expect(settled.every((result) => result.status === "fulfilled")).toBe(true);
  }, 45_000);
});
