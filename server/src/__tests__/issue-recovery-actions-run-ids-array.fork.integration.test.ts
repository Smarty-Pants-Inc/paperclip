// test-budget:allow-standalone-db: measure the real projection SQL text for 1, 2 and 5 resumed native runs.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { meterDatabaseStatements } from "./helpers/database-statement-meter.js";
import { captureClientQueries, explainGenericPlan } from "./helpers/query-plan.js";

function isProjectionRead(query: string) {
  const sql = query.toLowerCase();
  return sql.includes('from "heartbeat_runs"')
    && sql.includes('left join "workspace_operations"');
}

describe("projectNativeRunActivity run-id array parameter", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;
  let issueIds: string[];
  let runIds: string[];

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("recovery-run-ids-");
    db = createDb(temporary.connectionString);
    companyId = randomUUID();
    agentId = randomUUID();
    issueIds = Array.from({ length: 5 }, () => randomUUID());
    runIds = Array.from({ length: 5 }, () => randomUUID());
    const prefix = `RN${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`;

    await db.insert(companies).values({
      id: companyId,
      name: "Recovery Run Ids",
      issuePrefix: prefix,
      requireBoardApprovalForNewAgents: false,
    });
    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Coder",
      status: "idle",
      adapterType: "codex_local",
      adapterConfig: {},
      runtimeConfig: {},
      permissions: {},
    });
    await db.insert(issues).values(issueIds.map((id, index) => ({
      id,
      companyId,
      title: `Resumed native run ${index + 1}`,
      status: "in_progress",
      priority: "medium",
      assigneeAgentId: agentId,
      issueNumber: index + 1,
      identifier: `${prefix}-${index + 1}`,
    })));
    await db.insert(heartbeatRuns).values(runIds.map((id, index) => ({
      id,
      companyId,
      agentId,
      status: "queued",
      runtimeMode: "native",
      nativeIssueId: issueIds[index]!,
      nativePhase: "finalizing",
      scheduledRetryReason: null,
      contextSnapshot: { issueId: issueIds[index]! },
    })));
    await db.insert(issueRecoveryActions).values(issueIds.map((sourceIssueId, index) => ({
      companyId,
      sourceIssueId,
      kind: "active_run_watchdog",
      status: "active",
      ownerType: "agent",
      ownerAgentId: agentId,
      cause: "native_finalization_invalid",
      fingerprint: `native:${runIds[index]}`,
      nextAction: "Finish the existing run.",
      wakePolicy: { kind: "resume_native_run", runId: runIds[index]!, notBefore: "2020-01-01T00:00:00Z" },
      maxAttempts: 3,
    })));
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  it("renders one SQL text for 1, 2 and 5 resumed native runs and keeps the same activity", async () => {
    const service = issueRecoveryActionService(db);
    const meter = meterDatabaseStatements(db, temporary.connectionString);
    const projectionTexts = new Set<string>();
    const activityByCount = new Map<number, unknown[]>();
    const expectedActivity = (count: number) => runIds.slice(0, count).map((runId) => ({
      runId,
      status: "queued",
      workspaceOperationId: null,
    }));

    try {
      for (const count of [1, 2, 5]) {
        meter.startLog();
        const result = await service.listActiveForIssues(companyId, issueIds.slice(0, count));
        const statements = meter.stopLog();
        const projectionReads = statements.filter((statement) => isProjectionRead(statement.sql));
        expect(projectionReads).toHaveLength(1);
        projectionTexts.add(projectionReads[0]!.sql);
        const activity = issueIds.slice(0, count).map((issueId) => result.get(issueId)?.nativeRunActivity);
        expect(activity).toEqual(expectedActivity(count));
        activityByCount.set(count, activity);
      }

      meter.startLog();
      const single = await service.getActiveForIssue(companyId, issueIds[0]!);
      const singleStatements = meter.stopLog();
      const singleReads = singleStatements.filter((statement) => isProjectionRead(statement.sql));
      expect(singleReads).toHaveLength(1);
      projectionTexts.add(singleReads[0]!.sql);
      expect(single?.nativeRunActivity).toEqual(expectedActivity(1)[0]);
      expect(activityByCount.get(1)).toEqual([expectedActivity(1)[0]]);
    } finally {
      meter.uninstall();
    }

    expect([...projectionTexts]).toHaveLength(1);

    const { queries } = await captureClientQueries(db, () =>
      service.listActiveForIssues(companyId, issueIds.slice(0, 2)),
    );
    const projectionRead = queries.find((query) => isProjectionRead(query.query));
    expect(projectionRead).toBeDefined();
    const plan = await explainGenericPlan(db, projectionRead!, { disableSeqScan: true });
    expect(plan.some((node) => node.relation === "heartbeat_runs" && node.type === "Seq Scan")).toBe(false);
    expect(plan.some((node) => node.index === "heartbeat_runs_company_native_issue_contract_id_uq")).toBe(true);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
