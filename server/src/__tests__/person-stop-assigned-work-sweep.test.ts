import { randomUUID } from "node:crypto";
import { and, eq, sql as sqlTag } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, agentTaskSessions, agentWakeupRequests, approvals, companies, createDb, heartbeatRuns, issueApprovals,
  issueRecoveryActions, issueRelations, issues, issueThreadInteractions, nativeRunFinalizations,
} from "@paperclipai/db";
import { heartbeatService } from "../services/heartbeat.js";
import { recoveryPostgresSupport, startRecoveryPostgres } from "./helpers/recovery-postgres.js";

const describePostgres = recoveryPostgresSupport.supported ? describe : describe.skip;
if (!recoveryPostgresSupport.supported) console.warn(`Skipping person-stop sweep tests: ${recoveryPostgresSupport.reason}`);

const HOUR = 60 * 60_000;

/**
 * The assigned-work invariant on real rows. Each stranded shape below was
 * measured on staging on 2026-11-12; the existing stranded sweep leaves each
 * of them with nothing pending, and the invariant sweep gives each exactly one
 * ordinary continuation wake.
 */
describePostgres("a person's Stop and the assigned-work sweep", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>>;
  let db: ReturnType<typeof createDb>;

  beforeAll(async () => {
    temporary = await startRecoveryPostgres("person-stop-sweep-");
    db = createDb(temporary.connectionString);
  }, 240_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seedCompany() {
    const companyId = randomUUID(), agentId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Invariant fixture", issuePrefix: `I${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Builder", adapterType: "codex_local", status: "idle", adapterConfig: {} });
    let number = 0;
    async function issue(values: Partial<typeof issues.$inferInsert> = {}) {
      const id = randomUUID();
      number += 1;
      await db.insert(issues).values({ id, companyId, title: `Task ${number}`, status: "in_progress", assigneeAgentId: agentId,
        issueNumber: number, identifier: `I${companyId.slice(0, 7)}-${number}`, updatedAt: new Date(Date.now() - 3 * HOUR),
        createdAt: new Date(Date.now() - 5 * HOUR), ...values });
      return id;
    }
    async function run(issueId: string, values: Partial<typeof heartbeatRuns.$inferInsert> = {}) {
      const [row] = await db.insert(heartbeatRuns).values({ companyId, agentId, invocationSource: "on_demand", status: "interrupted",
        errorCode: "server_shutdown_interrupted", startedAt: new Date(Date.now() - 4 * HOUR), finishedAt: new Date(Date.now() - 3 * HOUR),
        livenessState: "needs_followup", contextSnapshot: { issueId, taskId: issueId }, createdAt: new Date(Date.now() - 4 * HOUR),
        ...values }).returning();
      return row;
    }
    return { companyId, agentId, issue, run };
  }

  /** The real wake queue (no stand-in): what the sweep admits is read back as runs on the task. */
  async function sweep(f: Awaited<ReturnType<typeof seedCompany>>, issueId: string) {
    const heartbeat = heartbeatService(db);
    try {
      const check = await heartbeat.checkAssignedWorkInvariant({ companyId: f.companyId, issueId });
      const runs = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, f.companyId),
        sqlTag`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueId}`));
      return { check, runs };
    } finally {
      await heartbeat.drainActiveRunExecutions();
    }
  }

  it.each([
    ["a turn-only Stop whose run then failed", { personStop: { requestedAt: new Date().toISOString() } }],
    ["a person's cancel of the run", { cancelledByActorType: "user", cancelledByUserId: "operator" }],
    ["a Stop of the run before its turn started (the person's own request)", { startupCancellation: { requestedAt: new Date().toISOString(), requestedBy: { type: "board", userId: "operator" } } }],
  ])("a person's Stop is not undone by the sweep: %s", async (_name, resultJson) => {
    const f = await seedCompany();
    const issueId = await f.issue({ responsibleUserId: "owner-user" });
    await f.run(issueId, { status: "failed", errorCode: "native_restart_recovery_blocked", resultJson });
    const { check, runs } = await sweep(f, issueId);
    expect(check).toMatchObject({ outcome: "ok", verdict: { clause: "waiting", reason: "user_stop" } });
    expect(runs).toHaveLength(1);
  }, 120_000);

  it.each([
    ["nobody having stopped it", undefined],
    ["a SYSTEM startup cancellation (not a person's Stop)", { startupCancellation: { requestedAt: new Date().toISOString() } }],
  ])("the same stranded task, with %s, is still continued", async (_name, resultJson) => {
    const f = await seedCompany();
    const issueId = await f.issue({ responsibleUserId: "owner-user" });
    await f.run(issueId, { status: "failed", errorCode: "native_restart_recovery_blocked", ...(resultJson ? { resultJson } : {}) });
    const { check, runs } = await sweep(f, issueId);
    expect(check).toMatchObject({ outcome: "repaired" });
    expect(runs).toHaveLength(2);
  }, 120_000);
});
