import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { currentProcessSpaceHash } from "../services/controller-process-identity.js";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;

describePostgres("lifting a block behind a queued wake", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startRecoveryPostgres("assigned-work-live-lock-");
    db = createDb(temporary.connectionString);
  }, 240_000);
  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  it.each(["queued first", "running first", "queued only", "stalled", "gone first", "gone last"])(
    "keeps the execution lock only for a live running owner (%s)", async scenario => {
      const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
      const prefix = `L${companyId.slice(0, 7)}`;
      await db.insert(companies).values({ id: companyId, name: "Sweep fixture", issuePrefix: prefix });
      await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "paperclip_runner", status: "idle" });
      const earlier = new Date(Date.now() - 10 * 60_000);
      await db.insert(issues).values({ id: issueId, companyId, title: "Waiting on a dependency", issueNumber: 1,
        identifier: `${prefix}-1`, status: "blocked", assigneeAgentId: agentId, blockedTransitionAt: earlier });
      const common = { companyId, agentId, invocationSource: "automation", contextSnapshot: { issueId, taskId: issueId } };
      const queued = { ...common, id: randomUUID(), status: "queued", createdAt: new Date() };
      const bootId = randomUUID();
      const running = { ...common, id: randomUUID(), status: "running", createdAt: earlier, startedAt: earlier,
        ...(scenario.startsWith("gone") ? { runtimeMode: "legacy", controllerBootId: bootId, controllerLeaseExpiresAt: earlier,
          controllerProcess: { bootId, pid: 2_000_000_051, hostHash: currentProcessSpaceHash(), processStartedAt: earlier.toISOString() } }
          : { runtimeMode: "native", nativeIssueId: issueId }) };
      // Keep the wake newer by time in both physical orders. The sweep's live-run scan is unordered.
      await db.insert(heartbeatRuns).values(scenario === "queued only" ? [queued]
        : scenario === "running first" || scenario === "gone first" ? [running, queued] : [queued, running]);
      if (scenario !== "queued only") {
        await db.update(issues).set({ executionRunId: running.id, executionLockedAt: earlier }).where(eq(issues.id, issueId));
      }
      if (scenario === "stalled") await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: running.id,
        phase: "observed", recoveryState: "awaiting_evidence", leaseExpiresAt: earlier, updatedAt: earlier });

      const heartbeat = heartbeatService(db);
      try {
        const check = await heartbeat.checkAssignedWorkInvariant({ companyId, issueId });
        expect(check).toMatchObject({ outcome: "repaired", verdict: { reason: "blocked_with_live_run" } });
        const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
        const live = scenario === "queued first" || scenario === "running first";
        expect(issue).toMatchObject(live
          ? { status: "in_progress", executionRunId: running.id, executionLockedAt: earlier }
          : { status: "todo", executionRunId: null, executionLockedAt: null });
        expect(await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, companyId)))
          .toHaveLength(scenario === "queued only" ? 1 : 2);
      } finally {
        await heartbeat.drainActiveRunExecutions();
      }
    }, 60_000,
  );
});
