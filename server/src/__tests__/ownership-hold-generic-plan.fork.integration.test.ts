import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  issues,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { captureClientQueries, explainGenericPlan } from "./helpers/query-plan.js";
import { OWNABLE_KINDS } from "../services/recovery/ownership-registry.js";

function findKind(id: string) {
  const kind = OWNABLE_KINDS.find((entry) => entry.id === id);
  if (!kind || !kind.listInProgress) throw new Error(`Missing ownable kind ${id}`);
  return { ...kind, listInProgress: kind.listInProgress };
}

describe("ownership-hold generic plan under force_generic_plan", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;
  let db: ReturnType<typeof createDb>;
  let companyId: string;
  let agentId: string;
  let ownershipHoldIssueId: string;
  let ownershipHoldRunId: string;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-ownership-hold-plan-");
    db = createDb(temporary.connectionString, { maxConnections: 1, idleTimeoutSeconds: 0, maxLifetimeSeconds: 0 });
    companyId = randomUUID();
    agentId = randomUUID();
    ownershipHoldIssueId = randomUUID();
    ownershipHoldRunId = randomUUID();

    await db.insert(companies).values({
      id: companyId,
      name: "Ownership Hold Plan Company",
      issuePrefix: `OH${companyId.slice(0, 6)}`,
      requireBoardApprovalForNewAgents: false,
    });

    await db.insert(agents).values({
      id: agentId,
      companyId,
      name: "Ownership Hold Plan Agent",
      status: "idle",
      adapterType: "process",
      adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: true, intervalSec: 0, wakeOnDemand: true } },
    });

    await db.insert(issues).values({
      id: ownershipHoldIssueId,
      companyId,
      title: "Ownership-unverified hold issue",
      status: "in_progress",
      assigneeAgentId: agentId,
    });

    await db.$client.unsafe(`
      INSERT INTO heartbeat_runs (
        id, company_id, agent_id, scope_kind, status, runtime_mode, created_at, updated_at,
        context_snapshot, result_json, runner_profile_json
      )
      SELECT
        md5('ownership-hold-plan-run-' || n::text)::uuid,
        '${companyId}'::uuid,
        '${agentId}'::uuid,
        'company',
        CASE WHEN n % 10 = 0 THEN 'failed' ELSE 'succeeded' END,
        CASE WHEN n % 3 = 0 THEN 'native' ELSE 'legacy' END,
        now() - (n || ' seconds')::interval,
        now() - (n || ' seconds')::interval,
        '{}'::jsonb,
        '{}'::jsonb,
        '{}'::jsonb
      FROM generate_series(1, 20000) AS n
    `);

    await db.$client.unsafe(`
      INSERT INTO heartbeat_runs (
        id, company_id, agent_id, scope_kind, issue_id, native_issue_id,
        status, runtime_mode, error_code, native_phase, created_at, updated_at,
        context_snapshot, result_json, runner_profile_json
      ) VALUES (
        '${ownershipHoldRunId}'::uuid, '${companyId}'::uuid, '${agentId}'::uuid, 'issue',
        '${ownershipHoldIssueId}'::uuid, '${ownershipHoldIssueId}'::uuid,
        'running', 'native', 'native_execution_ownership_unverified', 'terminal_failure',
        now() - interval '30 seconds', now() - interval '30 seconds',
        '{}'::jsonb, '{}'::jsonb, '{}'::jsonb
      )
    `);

    await db.$client.unsafe("VACUUM ANALYZE heartbeat_runs");
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  afterAll(async () => {
    await db?.$client.end({ timeout: 5 }).catch(() => {});
    await temporary?.cleanup();
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);

  it("uses the native ownership-unverified hold partial index across run history", async () => {
    const kind = findKind("native_ownership_unverified_hold");
    const { result, queries } = await captureClientQueries(db, () => kind.listInProgress(db, 50, 0));
    expect(result.records.map((r) => r.recordId)).toEqual([ownershipHoldRunId]);
    const runQuery = queries.find((q) => q.query.includes('"heartbeat_runs"'));
    expect(runQuery).toBeDefined();
    const nodes = await explainGenericPlan(db, runQuery!);
    expect(nodes.some((n) => n.type === "Seq Scan" && n.relation === "heartbeat_runs")).toBe(false);
    expect(nodes.some((n) => n.index === "heartbeat_runs_native_ownership_hold_idx")).toBe(true);
    expect(nodes.some((n) => n.index === "heartbeat_runs_pkey")).toBe(false);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
});
