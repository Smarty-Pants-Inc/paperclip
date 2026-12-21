import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { authUsers, companyMemberships, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createAttentionServiceHarness, describeAttentionEmbeddedPostgres } from "./helpers/attention-service-harness.js";
import { createPostgresWakeQueueAdapter } from "../modules/wake-queue/adapters/postgres.js";
import { createReleaseIssueExecution } from "../modules/wake-queue/application/use-cases.js";
import { settleUnrecoverableExecutions } from "../services/execution-recovery-resolution.js";
import { attentionService } from "../services/attention.js";
import { requestedRunCancellation } from "../services/run-cancellation.js";

type StopCase = {
  actor: "user" | "agent" | "system";
  dispatched: boolean;
  beforeProviderTurn: boolean;
  acknowledged?: boolean;
};

describeAttentionEmbeddedPostgres("a person's acknowledged run-only Stop before a provider turn", () => {
  const h = createAttentionServiceHarness();

  async function seed(options: StopCase) {
    const { db } = h;
    const { companyId, workerId } = await h.seedCompany(`S${randomUUID().slice(0, 5).toUpperCase()}`);
    const presser = randomUUID(), manager = randomUUID();
    for (const [id, name] of [[presser, "Presser"], [manager, "Manager"]] as const) {
      await db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    }
    const issueId = await h.insertIssue({ companyId, identifier: `STP-${randomUUID().slice(0, 6)}`, title: "Stopped task",
      status: "in_progress", assigneeAgentId: workerId, responsibleUserId: presser });
    const runId = randomUUID(), intentAuditId = randomUUID(), acknowledgementAuditId = randomUUID();
    const startedAt = new Date(Date.now() - 10_000), finishedAt = new Date();
    const actor = options.actor;
    const cancelledBy = actor === "user" ? { cancelledByActorType: "user", cancelledByUserId: presser }
      : actor === "agent" ? { cancelledByActorType: "agent", cancelledByAgentId: manager } : {};
    const cancellation = actor === "user" ? requestedRunCancellation(cancelledBy, "Cancelled by a user")
      : actor === "agent" ? requestedRunCancellation(cancelledBy, "Cancelled by a manager")
      : { source: "control_plane" as const, expected: true, initiator: { type: "system" as const }, reason: "Cancelled", recordedAt: finishedAt.toISOString() };
    const acknowledged = options.acknowledged !== false;
    const resultJson = {
      ...cancelledBy,
      cancellation,
      startupCancellation: { requestedAt: startedAt.toISOString(), errorCode: "cancelled", beforeNativeSelection: false },
      executionCancellation: { state: "requested", requestedAt: startedAt.toISOString() },
      nativeCancellation: {
        schema: "paperclip.native-cancellation.v1", intentId: `native-cancellation:${randomUUID()}`, intentAuditId,
        companyId, runId, issueId, scope: "run", reasonCode: "cancellation_run_only", effects: ["release_run_resources"],
        dispatchState: acknowledged ? "acknowledged" : "pending",
        dispatched: options.dispatched,
        ...(options.beforeProviderTurn ? { beforeProviderTurn: true } : {}),
        decisionId: null, recordedAt: startedAt.toISOString(),
        ...(acknowledged ? { acknowledgementAuditId, acknowledgedAt: finishedAt.toISOString() } : {}),
      },
    };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: workerId, issueId, nativeIssueId: issueId,
      runtimeMode: "native", status: "cancelled", errorCode: "cancelled", error: "Cancelled by operator",
      startedAt, finishedAt, responsibleUserId: presser, runnerInstanceId: randomUUID(),
      contextSnapshot: { issueId }, resultJson });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "terminal_failure",
      failureCode: "native_retry_cancelled", attempt: 1 });
    await db.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    return { companyId, workerId, presser, manager, issueId, runId };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function release(f: Fixture) {
    const releaseIssue = createReleaseIssueExecution({
      issueLock: createPostgresWakeQueueAdapter(h.db, {
        resolveResponsibleUserId: async () => f.presser,
        getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }),
        resolveSessionBeforeForWakeup: async () => null,
      }),
      recovery: { escalateStrandedAssignedIssue: async () => {}, escalateStrandedRecoveryIssueInPlace: async () => {} },
    });
    await releaseIssue({ companyId: f.companyId, runId: f.runId, now: new Date(), suppressImmediateRecovery: true });
  }

  async function snapshot(f: Fixture) {
    const { db } = h;
    const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId));
    const holds = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId));
    const cards = (await attentionService(db).list(f.companyId, { userId: f.presser, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    const managerCards = (await attentionService(db).list(f.companyId, { userId: f.manager, view: "mine" })).items
      .filter(item => item.subject.id === f.issueId);
    return {
      runStatus: run?.status,
      status: issue?.status,
      holds: holds.map(row => ({ status: row.status, outcome: row.outcome, ownerType: row.ownerType, cause: row.cause,
        stoppedOnRequestByUserId: (row.evidence as Record<string, unknown> | null)?.stoppedOnRequestByUserId ?? null })),
      cards: cards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
      managerCards: managerCards.map(item => ({ sourceKind: item.sourceKind, audience: item.audience })),
    };
  }

  async function runCase(options: StopCase) {
    const f = await seed(options);
    await release(f);
    const released = await snapshot(f);
    await settleUnrecoverableExecutions(h.db, new Date());
    const settled = await snapshot(f);
    return { fixture: f, released, settled };
  }

  const unblocked = { runStatus: "cancelled", status: "in_progress", holds: [], cards: [], managerCards: [] };

  it("leaves the task alone, as a dispatched Stop does, when a person's acknowledged run-only Stop dispatched nothing and ran no provider turn", async () => {
    const beforeTurn = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: true });
    const dispatched = await runCase({ actor: "user", dispatched: true, beforeProviderTurn: false });
    expect(dispatched.released).toEqual(unblocked);
    expect(dispatched.settled).toEqual(unblocked);
    expect(beforeTurn.released).toEqual(dispatched.released);
    expect(beforeTurn.settled).toEqual(dispatched.settled);
  }, 60_000);

  it("keeps the release and recovery handling of a person's unacknowledged Stop, carding the presser", async () => {
    const unacknowledged = await runCase({ actor: "user", dispatched: false, beforeProviderTurn: true, acknowledged: false });
    expect(unacknowledged.released).toMatchObject({
      runStatus: "cancelled", status: "blocked",
      holds: [{ status: "active", outcome: null, ownerType: "system", cause: "native_continuation_requires_reconciliation" }],
      cards: [],
    });
    expect(unacknowledged.settled.status).toBe("blocked");
    expect(unacknowledged.settled.holds).toMatchObject([
      { status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation" },
    ]);
    expect(unacknowledged.settled.cards).toHaveLength(1);
    expect(unacknowledged.settled.cards[0]!.audience).toMatchObject({ kind: "user", userId: unacknowledged.fixture.presser });
  }, 60_000);

  it.each(["agent", "system"] as const)("leaves a %s Stop's release and recovery handling unchanged", async actor => {
    const stopped = await runCase({ actor, dispatched: false, beforeProviderTurn: true });
    expect(stopped.released).toMatchObject({
      runStatus: "cancelled", status: "blocked",
      holds: [{ status: "active", outcome: null, ownerType: "system", cause: "native_continuation_requires_reconciliation" }],
      cards: [],
    });
    expect(stopped.settled.status).toBe("blocked");
    expect(stopped.settled.holds).toMatchObject([
      { status: "resolved", outcome: "blocked", ownerType: "board", cause: "native_continuation_requires_reconciliation" },
    ]);
    expect(stopped.settled.cards).toHaveLength(1);
    expect(stopped.settled.cards[0]!.audience).toMatchObject({ kind: "user", userId: stopped.fixture.presser });
  }, 60_000);
});
