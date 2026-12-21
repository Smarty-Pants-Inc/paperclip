// Fork suite. A retry whose start is refused because its box's earlier Runner was never retired must
// record its typed refusal promptly when the refused start settles. It must not stay running to the
// 60 s execution-control deadline and then be failed as abandoned with a board hold. While a fresh
// continuation or replacement is scheduled the hold stays with the system; with none it goes to a person.
// Real PostgreSQL and the real heartbeat run path; only the provider boundary is a stub.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog, agents, authUsers, companies, companyMemberships, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, environmentLeases,
  environments, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { attentionService } from "../services/attention.js";
import { reconcileAbandonedExecutionControl } from "../services/execution-control-reconciliation.js";
import { ensureFreshContinuation } from "../services/fresh-continuation-fallback.js";
import { ASSIGNED_WORK_CONTINUED_ACTION } from "../services/recovery/continuation-ledger.js";
import { heartbeatService } from "../services/heartbeat.js";
import { NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE, NativePredecessorRetirementUnprovenError }
  from "../services/native-runtime/predecessor-retirement.js";

const RUN_REFERENCE_SCHEMA = remoteWorkspaceRunReferenceSchema.shape.schema.value;
const TYPED_CAUSE = NATIVE_PREDECESSOR_RETIREMENT_UNPROVEN_CODE;

describe("a retry refused because its box's earlier Runner was never retired", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let home: string;
  beforeAll(async () => {
    home = await mkdtemp(join(tmpdir(), "retirement-refusal-"));
    temporary = await startEmbeddedPostgresTestDatabase("retirement-refusal-");
    db = createDb(temporary.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    await db.transaction(async tx => {
      await tx.execute(sql`select set_config('client_min_messages', 'warning', true)`);
      await tx.execute(sql`truncate companies cascade`);
    });
  });
  afterAll(async () => {
    if (db) await db.$client.end({ timeout: 5 });
    await temporary?.cleanup();
    await rm(home, { recursive: true, force: true });
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID();
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Retirement", issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7)}`, defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, status: "active", membershipRole: "owner" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", cwd: home } });
    const [issue] = await db.insert(issues).values({ companyId, title: "Finish the task", status: "in_progress", workMode: "standard",
      assigneeAgentId: agentId, createdByUserId: owner, responsibleUserId: owner }).returning();
    return { companyId, agentId, owner, issueId: issue!.id };
  }

  it("writes its typed refusal when it settles instead of running to the deadline and taking a board hold", async () => {
    const { companyId, agentId, owner, issueId } = await seed();
    const predecessorRunId = randomUUID(), providerLeaseId = `box-${predecessorRunId.slice(0, 8)}`;
    const [environment] = await db.insert(environments).values({ name: "Reused box", driver: "sandbox" }).returning();
    await db.insert(heartbeatRuns).values({ id: predecessorRunId, companyId, agentId, issueId, nativeIssueId: issueId,
      status: "failed", runtimeMode: "native", errorCode: "adapter_failed", invocationSource: "assignment",
      triggerDetail: "system", contextSnapshot: { issueId }, responsibleUserId: owner,
      resultJson: { failureCause: TYPED_CAUSE, predecessorRetirementFallback: { version: 1, providerWorkStarted: false,
        predecessorRunId: null, replacedProviderLeaseIds: [providerLeaseId] } },
      createdAt: new Date(Date.now() - 120_000), startedAt: new Date(Date.now() - 119_000),
      finishedAt: new Date(Date.now() - 60_000) });
    let runId: string | undefined;
    const heartbeat = heartbeatService(db, {
      // The real native executor reaches the refusal boundary; the Runner behind it is a stub.
      beforeNativeRuntimeSelection: async id => {
        runId = id;
        const leaseId = randomUUID(), workspaceId = randomUUID(), remoteCwd = "/work";
        await db.update(heartbeatRuns).set({ runtimeMode: "native", runtimeModeResolvedAt: new Date(), nativeIssueId: issueId,
          retryOfRunId: predecessorRunId,
          runnerProfileJson: { remoteWorkspace: { schema: RUN_REFERENCE_SCHEMA, state: "prepared", workspaceId, leaseId,
            providerLeaseId, remoteCwd, epoch: 7, snapshotId: randomUUID() } } }).where(eq(heartbeatRuns.id, id));
        await db.insert(environmentLeases).values({ id: leaseId, environmentId: environment!.id, companyId, issueId,
          heartbeatRunId: id, provider: "daytona", providerLeaseId, status: "active", leasePolicy: "reuse_by_environment",
          metadata: { driver: "sandbox", remoteCwd } });
      },
      nativeSessionBackendFactory: () => {
        const refuse = async () => {
          // The earlier attempt's spent native claim still holds the coordinator when this refusal settles.
          await db.update(nativeRunFinalizations).set({ leaseOwner: "spent-owner",
            leaseExpiresAt: new Date(Date.now() + 60_000) })
            .where(and(eq(nativeRunFinalizations.runId, runId!), eq(nativeRunFinalizations.companyId, companyId)));
          await db.insert(nativeRunFinalizations).values({ runId: runId!, companyId, issueId, phase: "observed", attempt: 1,
            leaseOwner: "spent-owner", leaseExpiresAt: new Date(Date.now() + 60_000) }).onConflictDoNothing();
          throw new NativePredecessorRetirementUnprovenError(predecessorRunId, providerLeaseId,
            new Error("runner_port_holder_owner_not_settled"));
        };
        return { descriptor: refuse, openSession: refuse };
      },
    });
    const wake = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId } });
    expect(wake).not.toBeNull();
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    expect(runId).toBe(wake!.id);
    const readRun = async () => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId!)))[0]!;
    const boardHolds = () => db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, companyId), eq(issueRecoveryActions.sourceIssueId, issueId),
      eq(issueRecoveryActions.ownerType, "board")));
    const cards = async () => (await attentionService(db).list(companyId, { userId: owner, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === issueId);

    // The refused start records its typed failure when it settles, not at the 60 s deadline.
    const settled = await readRun();
    expect.soft(settled).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
    expect.soft(settled.resultJson).toMatchObject({ failureCause: TYPED_CAUSE });
    expect.soft(settled.executionControlDeadlineAt).toBeNull();
    expect.soft(settled.error).toContain("runner_port_holder_owner_not_settled");
    expect.soft(await boardHolds()).toEqual([]);
    expect.soft(await cards()).toEqual([]);

    // When the control deadline it would have reached passes, the typed failure stays and no board hold is taken.
    const deadline = settled.executionControlDeadlineAt ?? new Date(Date.now() + 60_000);
    await reconcileAbandonedExecutionControl(db, new Date(deadline.getTime() + 1_000));
    const reconciled = await readRun();
    expect(reconciled).toMatchObject({ status: "failed", errorCode: "adapter_failed" });
    expect(reconciled.resultJson).toMatchObject({ failureCause: TYPED_CAUSE });
    expect(await boardHolds()).toEqual([]);
    expect(await cards()).toEqual([]);
  }, 60_000);

  async function abandonedRefusal(input: { scheduled: "successor" | "continuation" | "none" }) {
    const { companyId, agentId, owner, issueId } = await seed();
    const runId = randomUUID(), now = Date.now();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeIssueId: issueId, status: "running",
      runtimeMode: "native", invocationSource: "assignment", triggerDetail: "system",
      contextSnapshot: { issueId }, responsibleUserId: owner, createdAt: new Date(now - 120_000), startedAt: new Date(now - 120_000),
      executionControlDeadlineAt: new Date(now - 1_000),
      resultJson: { failureCause: TYPED_CAUSE } });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", attempt: 1,
      failureCode: TYPED_CAUSE, controlDeadlineAt: new Date(now - 1_000) });
    if (input.scheduled === "successor") {
      await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, nativeIssueId: issueId, status: "queued",
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId }, retryOfRunId: runId,
        responsibleUserId: owner, createdAt: new Date(now - 500) });
    } else if (input.scheduled === "continuation") {
      await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, kind: "active_run_watchdog",
        status: "resolved", outcome: "restored", ownerType: "system", returnOwnerAgentId: agentId,
        cause: "fresh_continuation", fingerprint: `fresh-continuation:${runId}`, attemptCount: 1,
        nextAction: "Continue in a fresh run.",
        evidence: { runId, originalFailureCode: TYPED_CAUSE,
          freshContinuation: { schema: "paperclip.fresh-continuation.v1", sourceRunId: runId, trigger: "recovery_refused",
            failureCode: TYPED_CAUSE, delivery: "recorded", recordedAt: new Date(now).toISOString() },
          continuationDelivery: "pending" } });
    } else {
      // The per-hour fresh-continuation cap is spent: six non-progressing continuations in the last hour.
      await db.insert(activityLog).values(Array.from({ length: 6 }, () => ({ companyId, actorType: "system",
        actorId: "fresh-continuation", action: ASSIGNED_WORK_CONTINUED_ACTION, entityType: "issue", entityId: issueId,
        details: { outcome: "queued" }, createdAt: new Date(now - 5 * 60_000) })));
    }
    return { companyId, issueId, runId, owner, agentId };
  }

  it.each(["successor", "continuation"] as const)("keeps the hold with the system while a %s is scheduled", async scheduled => {
    const f = await abandonedRefusal({ scheduled });
    await reconcileAbandonedExecutionControl(db, new Date());
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    expect(run).toMatchObject({ status: "failed", errorCode: "execution_finalization_deadline_exceeded" });
    const holds = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.ownerType, "board")));
    expect(holds).toEqual([]);
    const cards = (await attentionService(db).list(f.companyId, { userId: f.owner, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === f.issueId);
    expect(cards).toEqual([]);
  });

  it("hands the hold to a person visibly when the fresh-continuation cap leaves no continuation scheduled", async () => {
    const f = await abandonedRefusal({ scheduled: "none" });
    await reconcileAbandonedExecutionControl(db, new Date());
    const boardHolds = await db.select().from(issueRecoveryActions).where(and(
      eq(issueRecoveryActions.companyId, f.companyId), eq(issueRecoveryActions.sourceIssueId, f.issueId),
      eq(issueRecoveryActions.ownerType, "board")));
    expect(boardHolds).toHaveLength(1);
    expect(boardHolds[0]).toMatchObject({ cause: "execution_finalization_deadline_exceeded", status: "active" });
    const cards = (await attentionService(db).list(f.companyId, { userId: f.owner, view: "company" })).items
      .filter(item => item.sourceKind === "recovery_action" && item.relatedIssue?.id === f.issueId);
    expect(cards.map(card => card.subject.id)).toEqual([boardHolds[0]!.id]);
    // With the per-hour cap spent, a fresh continuation refuses to start another run.
    const cappedRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: cappedRunId, companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      nativeIssueId: f.issueId, status: "failed", runtimeMode: "native", invocationSource: "assignment",
      triggerDetail: "system", contextSnapshot: { issueId: f.issueId }, responsibleUserId: f.owner,
      errorCode: "adapter_failed", resultJson: { failureCause: TYPED_CAUSE },
      createdAt: new Date(Date.now() - 30_000), startedAt: new Date(Date.now() - 29_000), finishedAt: new Date(Date.now() - 1_000) });
    expect(await ensureFreshContinuation(db, { companyId: f.companyId, runId: cappedRunId, trigger: "recovery_refused" }))
      .toMatchObject({ kind: "backoff" });
  });
});
