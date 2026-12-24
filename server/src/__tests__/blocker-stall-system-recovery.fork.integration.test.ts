import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  authUsers,
  companies,
  companyMemberships,
  createDb,
  environmentLeases,
  heartbeatRuns,
  issueRecoveryActions,
  issues,
  nativeRunFinalizations,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { heartbeatService } from "../services/heartbeat.js";
import { issueRecoveryActionService } from "../services/issue-recovery-actions.js";
import { preserveNativeFailedWorkspace } from "../services/native-runtime/native-failed-workspace-recovery.js";
import { reconcileSafeNativeReplacements } from "../services/native-runtime/native-safe-replacement.js";
import { wakeWaitersOfStalledIssues, type BlockerStallWakeup } from "../services/recovery/blocker-stall-wakeups.js";
import { updateSystemRecovery } from "../services/system-recovery.js";
import { failSystemRecovery, readSystemRecovery, SystemRecoveryFailure } from "../services/system-recovery-state.js";

describe("blocker stall sweep and a child under automatic system recovery (fork)", () => {
  const PERSON = "blocker-stall-owner";
  let db!: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | null = null;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("blocker-stall-system-recovery-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: PERSON, name: "Person", email: "person@blocker-stall.example.invalid",
      createdAt: new Date(), updatedAt: new Date() });
  }, 60_000);

  afterAll(async () => {
    if (db) await heartbeatService(db).drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  let seq = 0;
  async function company() {
    seq += 1;
    const companyId = randomUUID(), workerId = randomUUID(), leadId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `Stall recovery ${seq}`, issuePrefix: `SR${seq}`,
      requireBoardApprovalForNewAgents: false, defaultDecisionOwnerUserId: PERSON });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON,
      status: "active", membershipRole: "owner" });
    await db.insert(agents).values([
      { id: leadId, companyId, name: "Lead", role: "engineer", status: "idle", adapterType: "process",
        adapterConfig: { command: "true" }, runtimeConfig: {}, permissions: {} },
      { id: workerId, companyId, name: "Worker", role: "engineer", status: "idle", adapterType: "codex_local",
        adapterConfig: {}, runtimeConfig: {}, permissions: {}, reportsTo: leadId },
    ]);
    return { companyId, workerId, leadId };
  }

  async function parentWithChild(companyId: string, leadId: string, workerId: string,
    child: Partial<typeof issues.$inferInsert> = {}) {
    const [parent] = await db.insert(issues).values({ companyId, title: "Ship the quarter", status: "blocked",
      assigneeAgentId: leadId, createdByUserId: PERSON, originKind: "manual" }).returning();
    const [task] = await db.insert(issues).values({ companyId, title: "Write the summary", status: "in_progress",
      assigneeAgentId: workerId, parentId: parent!.id, createdByUserId: PERSON, originKind: "manual", ...child }).returning();
    return { parent: parent!, child: task! };
  }

  async function parentWakes(companyId: string, leadId: string) {
    return db.select({ id: agentWakeupRequests.id, payload: agentWakeupRequests.payload }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, leadId),
      eq(agentWakeupRequests.reason, "issue_blocker_stalled")));
  }

  async function sweep(companyId: string) {
    return wakeWaitersOfStalledIssues(db, heartbeatService(db).wakeup as unknown as BlockerStallWakeup, { companyId });
  }

  const actionsOf = (issueId: string) => db.select().from(issueRecoveryActions)
    .where(eq(issueRecoveryActions.sourceIssueId, issueId));

  it("does not wake the parent while an automatic system recovery is pending, even after its action escalates", async () => {
    const { companyId, workerId, leadId } = await company();
    const { parent, child } = await parentWithChild(companyId, leadId, workerId, { status: "blocked" });
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, nativeIssueId: child.id,
      runtimeMode: "native", status: "failed", finishedAt: new Date(), contextSnapshot: { issueId: child.id },
      runnerProfileJson: { recoveryEventInventoryVersion: 1,
        nativeExecutionInput: { provider: { kind: "codex" }, workspace: { cwd: tmpdir() } } } });
    await db.insert(nativeRunFinalizations).values({ companyId, runId, issueId: child.id, phase: "terminal_failure",
      attempt: 1, failureCode: "native_provider_terminal_failed",
      failureDetail: { originalFailureCode: "notification_transport_failed" } });

    await reconcileSafeNativeReplacements(db);
    const [pending] = await actionsOf(child.id);
    expect(pending).toMatchObject({ status: "active", ownerType: "system", kind: "active_run_watchdog",
      cause: "provider_failure_meaning_unverified" });
    expect(pending!.nextAction).toContain("Inspect the original provider failure and reconcile its action history");
    expect(await sweep(companyId)).toMatchObject({ woken: 0, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toEqual([]);

    // Repeated recovery passes reach the action's attempt bound and escalate it
    // without giving it to a person; the system still owns the recovery.
    const service = issueRecoveryActionService(db);
    const refresh = { companyId, sourceIssueId: child.id, kind: "active_run_watchdog" as const,
      ownerType: "board" as const, cause: "provider_failure_meaning_unverified",
      fingerprint: `native-replacement:${runId}`, evidence: { runId }, nextAction: "Automatic recovery is still pending.",
      maxAttempts: 3, preserveExistingOwner: true, supersedeOnIdentityChange: true };
    await service.upsertSourceScoped(refresh);
    await service.upsertSourceScoped(refresh);
    const [escalated] = await actionsOf(child.id);
    expect(escalated).toMatchObject({ status: "escalated", ownerType: "system", cause: "provider_failure_meaning_unverified" });

    expect(await sweep(companyId)).toMatchObject({ woken: 0, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toEqual([]);
  }, 60_000);

  it("does not wake the parent while automatic workspace recovery is pending, and wakes it once when that recovery exhausts", async () => {
    const { companyId, workerId, leadId } = await company();
    const { parent, child } = await parentWithChild(companyId, leadId, workerId, { status: "blocked" });
    const runId = randomUUID(), leaseId = randomUUID(), providerLeaseId = randomUUID();
    const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, status: "failed",
      runtimeMode: "native", nativeIssueId: child.id, nativePhase: "terminal_failure",
      errorCode: "native_session_interrupted", error: "runner_local_connect_failed: runnerd exited unexpectedly",
      createdAt: new Date(Date.now() - 120_000), finishedAt: new Date(Date.now() - 60_000),
      contextSnapshot: { issueId: child.id }, resultJson: null,
      runnerProfileJson: { nativeWorkspaceSync: { schema: "paperclip.native-workspace-sync/v3", state: "prepared",
        descriptorSha256: "a".repeat(64), baselineSha256: "b".repeat(64), finalHostSha256: null, workspaceId: randomUUID(),
        leaseId, providerLeaseId, remoteCwd: "/work", resourceDisposition: "destroy" } } }).returning();
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: child.id, phase: "terminal_failure",
      failureCode: "native_session_interrupted" });
    await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId: child.id, heartbeatRunId: runId,
      provider: "daytona", providerLeaseId, status: "active", leasePolicy: "ephemeral",
      metadata: { driver: "sandbox", pluginId: randomUUID(), sandboxProviderPlugin: true, remoteCwd: "/work" } });

    expect(await preserveNativeFailedWorkspace(db, run!)).toBeTruthy();
    const [pending] = await actionsOf(child.id);
    expect(pending).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "system" });
    expect(readSystemRecovery(pending!.evidence)).toMatchObject({ state: "scheduled" });
    expect(await db.select({ action: activityLog.action }).from(activityLog).where(and(
      eq(activityLog.companyId, companyId), eq(activityLog.entityId, child.id),
      eq(activityLog.action, "issue.workspace_recovery_required")))).toHaveLength(1);

    expect(await sweep(companyId)).toMatchObject({ woken: 0, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toEqual([]);

    const first = readSystemRecovery(pending!.evidence)!;
    const spent = failSystemRecovery(first, new SystemRecoveryFailure("source_unavailable", "use_alternative_strategy"));
    expect(await updateSystemRecovery(db, { companyId, issueId: child.id, runId, actionId: pending!.id }, first, spent)).toBe(true);
    const [exhausted] = await actionsOf(child.id);
    expect(exhausted).toMatchObject({ status: "resolved", outcome: "blocked", ownerType: "board" });

    expect(await sweep(companyId)).toMatchObject({ woken: 1, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toHaveLength(1);
    expect(await sweep(companyId)).toMatchObject({ woken: 0, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toHaveLength(1);
  }, 60_000);

  it.each([
    ["a board-owned hold", { ownerType: "board" as const }],
    ["a person-owned hold", { ownerType: "user" as const, ownerUserId: PERSON }],
  ])("wakes the parent once for %s", async (_label, owner) => {
    const { companyId, workerId, leadId } = await company();
    const { child } = await parentWithChild(companyId, leadId, workerId, { status: "blocked" });
    await issueRecoveryActionService(db).upsertSourceScoped({ companyId, sourceIssueId: child.id,
      kind: "active_run_watchdog", ...owner, cause: "manual_hold", fingerprint: randomUUID(),
      evidence: { runId: randomUUID() }, nextAction: "A person must act on the child." });

    expect(await sweep(companyId)).toMatchObject({ woken: 1, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toHaveLength(1);
    expect(await sweep(companyId)).toMatchObject({ woken: 0, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toHaveLength(1);
  }, 60_000);

  it("still treats a child with no open recovery and no live run as stalled", async () => {
    const { companyId, workerId, leadId } = await company();
    const { child } = await parentWithChild(companyId, leadId, workerId, { status: "blocked" });
    await db.insert(issueRecoveryActions).values({ companyId, sourceIssueId: child.id, kind: "active_run_watchdog",
      status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_session_retry_exhausted",
      fingerprint: randomUUID(), evidence: { runId: randomUUID() }, nextAction: "Press Retry.",
      resolvedAt: new Date() });

    expect(await sweep(companyId)).toMatchObject({ woken: 1, failed: 0 });
    expect(await parentWakes(companyId, leadId)).toHaveLength(1);
  }, 60_000);
});
