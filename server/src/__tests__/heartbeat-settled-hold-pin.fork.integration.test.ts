import { randomUUID } from "node:crypto";
import { sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, createDb, issueRecoveryActions, issues, preparedStatementStats } from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// test-budget:allow-standalone-db: the cutoff is an instance-wide setting and the pin count belongs to the client.
it("sends eight settled-hold reads and pins only company plus request without a cutoff", async () => {
  const database = await startEmbeddedPostgresTestDatabase("settled-hold-pin-");
  const db = createDb(database.connectionString, { prepare: true, maxConnections: 1 });
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    const requestId = randomUUID(), holdId = randomUUID();
    const worktree = { PAPERCLIP_IN_WORKTREE: "true", PAPERCLIP_INSTANCE_ID: "test-holds" };
    await instanceSettingsService(db, { runtimeEnv: worktree }).updateExperimental({ enableWorktreeRunExecution: true });
    await db.insert(companies).values({ id: companyId, name: "Holds", issuePrefix: "HLD" });
    // The hold is settled but on-demand wakes are off, so all eight calls can read the same saved wake.
    await db.insert(agents).values({ id: agentId, companyId, name: "Owner", adapterType: "process",
      runtimeConfig: { heartbeat: { wakeOnDemand: false } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Held", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(issueRecoveryActions).values({ id: holdId, companyId, sourceIssueId: issueId,
      kind: "active_run_watchdog", status: "resolved", cause: "test", fingerprint: "test", nextAction: "none",
      evidence: { runId: randomUUID() } });
    await db.insert(agentWakeupRequests).values({ id: requestId, companyId, agentId, status: "deferred_issue_execution",
      source: "automation", reason: "issue_execution_deferred", requestedByActorType: "system",
      payload: { issueId, executionWait: { reason: "execution_recovery", recoveryActionId: holdId } } });

    const reads: string[] = [];
    db.$client.options.debug = (_, text) => {
      if (text.includes("retry_decision") && text.includes('inner join "issue_recovery_actions"')) reads.push(text);
    };
    const marked: string[] = [];
    for (const cutoff of [false, true]) {
      const service = heartbeatService(db, { runtimeEnv: cutoff ? worktree : {} });
      for (const scope of [{}, { companyId }, { requestId }, { companyId, requestId }]) {
        const before = reads.length;
        await service.resumeDeferredExecutionReceipts({ ...scope, onError: error => { throw error; } });
        expect(reads).toHaveLength(before + 1);
        if (reads[before]!.includes("paperclip:prepare-pin:")) {
          marked.push(`${Object.keys(scope).join("+")} cutoff=${cutoff}`);
        }
      }
    }
    expect(new Set(reads).size).toBe(8);
    expect(marked).toEqual(["companyId+requestId cutoff=false"]);
    expect(preparedStatementStats(db)?.pinned).toBe(1);
    const plans = await db.execute<{ statement: string }>(sql`select statement from pg_prepared_statements
      where statement like 'select /* paperclip:prepare-pin:heartbeat.settled-hold-wakes */ %'`);
    expect(plans.map(row => row.statement)).toEqual([reads[3]]);
  } finally {
    await db.$client.end({ timeout: 1 });
    await database.cleanup();
  }
}, 120_000);
