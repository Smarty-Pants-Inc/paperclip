// test-budget:allow-standalone-db: the adoption limit is global; no other hold may occupy a slot.
import { randomUUID } from "node:crypto";
import { asc } from "drizzle-orm";
import { expect, it } from "vitest";
import {
  agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issueRecoveryActions,
  issues, startEmbeddedPostgresTestDatabase,
} from "@paperclipai/db";
import { adoptSystemRecovery } from "../services/system-recovery.js";
import { adoptHistoricalWorkspaceRecoveries } from "../services/workspace-recovery-backfill.js";
import { LEGACY_WORKSPACE_RECOVERY_SCHEMA } from "../services/workspace-restore-recovery-state.js";

it.each(["direct", "backfill"] as const)("%s adoption skips closed and settled holds but takes outstanding work", async path => {
  const postgres = await startEmbeddedPostgresTestDatabase("review-adoption-");
  const db = createDb(postgres.connectionString);
  try {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Review", issuePrefix: "REV" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reviewer" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Review", status: "blocked" });

    // Either excluded group could fill the entire first page. Only the last action still needs a save.
    const size = path === "backfill" ? 50 : 2;
    const ids = Array.from({ length: 2 * size + 1 }, () => randomUUID()).sort();
    const sources = ids.map(actionId => ({ companyId, issueId, actionId, runId: randomUUID() }));
    await db.insert(heartbeatRuns).values(sources.map(({ runId }) => ({ id: runId, companyId, issueId, agentId, status: "cancelled" })));
    await db.insert(issueRecoveryActions).values(sources.map(({ actionId, runId }, index) => {
      const closed = index < size;
      const settled = !closed && index < 2 * size;
      const receipt = { runId, outcome: "nothing_to_recover", blockKept: true };
      return {
        id: actionId, companyId, sourceIssueId: issueId, kind: "active_run_watchdog", ownerType: "system",
        cause: "native_continuation_requires_reconciliation", fingerprint: `native-workspace:${runId}`,
        status: "resolved", resolvedAt: new Date(), outcome: closed ? "restored" : "blocked", nextAction: "Check the workspace",
        evidence: {
          runId, workspaceRestoreRecovery: { schema: LEGACY_WORKSPACE_RECOVERY_SCHEMA, leaseIds: [] },
          automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked" },
          ...(settled ? (index % 2 ? { supersededReview: receipt } : { supersededReviewSettlement: receipt }) : {}),
        },
      };
    }));
    const actions = () => db.select().from(issueRecoveryActions).orderBy(asc(issueRecoveryActions.id));
    const before = await actions();
    if (path === "direct") {
      for (const source of sources) await adoptSystemRecovery(db, source);
    } else {
      expect.soft(await adoptHistoricalWorkspaceRecoveries(db), "selected before the page limit").toBe(1);
    }
    const after = await actions();
    const adopted = after.filter(row => row.evidence.systemRecovery);
    expect({
      closed: adopted.filter(row => row.outcome === "restored").length,
      settled: adopted.filter(row => row.evidence.supersededReview || row.evidence.supersededReviewSettlement).length,
      outstanding: Boolean(after.at(-1)!.evidence.systemRecovery),
    }).toEqual({ closed: 0, settled: 0, outstanding: true });
    expect(after.at(-1)!.evidence.systemRecovery).toMatchObject({ sourceRunId: sources.at(-1)!.runId });
    expect(after.slice(0, -1)).toEqual(before.slice(0, -1));
  } finally {
    await db.$client.end();
    await postgres.cleanup();
  }
}, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
