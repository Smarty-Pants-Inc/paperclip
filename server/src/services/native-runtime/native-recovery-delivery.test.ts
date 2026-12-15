import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, companyMemberships, completionContracts, createDb, heartbeatRuns, issueRecoveryActions, issueTreeHolds, issues,
  nativeRunFinalizations, statusDecisions, type Db } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { attentionService } from "../attention.js";
import { NativeRunCoordinatorStore } from "./native-run-coordinator-store.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";

/**
 * A status decision that keeps the task open with a recovery for its agent (the configured review stage refused the
 * transition, or the required quality review is incomplete) must reach that agent: one continuation of the run that
 * carries the recovery's next action, or, when the turn was stopped or the continuation is spent, a person with the
 * action to take. The recovery must not be a note that the same finalization resolves with nobody told.
 */
const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_RECOVERY_DELIVERY_TEST_DATABASE_URL");
const support = external ? { supported: true } : await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a native status decision's recovery for its agent", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined;
  let db: Db;
  beforeAll(async () => {
    if (!external) database = await startEmbeddedPostgresTestDatabase("native-recovery-delivery-");
    db = createDb(external ?? database!.connectionString);
  }, 60_000);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  const PERSON = "person-1";
  const STAGE_REFUSED = "execution_stage_transition_rejected", QUALITY_INCOMPLETE = "required_quality_review_incomplete";
  type Kind = typeof STAGE_REFUSED | typeof QUALITY_INCOMPLETE;
  const issue = async (issueId: string) => (await db.select().from(issues).where(eq(issues.id, issueId)))[0]!;
  const decisionOf = async (runId: string) => {
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    return (await db.select().from(statusDecisions).where(eq(statusDecisions.id, coordinator!.decisionId!)))[0]!;
  };
  const runOf = async (runId: string) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]!;
  const continuationsOf = (f: Fixture, runId: string) => db.select().from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, f.companyId), eq(heartbeatRuns.retryOfRunId, runId)));

  async function fixture(kind: Kind) {
    const companyId = randomUUID(), workerId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Recovery delivery fixture", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: workerId, companyId, name: "Worker", adapterType: "paperclip_runner" });
    await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: PERSON, status: "active", membershipRole: "member" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Build the site", status: "in_progress", assigneeAgentId: workerId,
      createdByUserId: PERSON, responsibleUserId: PERSON,
      ...(kind === STAGE_REFUSED ? {
        // A live review cycle on a stage the policy no longer has: the policy refuses Done.
        executionPolicy: { mode: "normal", commentRequired: true, stages: [{ id: randomUUID(), type: "review", approvalsNeeded: 1,
          participants: [{ id: randomUUID(), type: "user", userId: PERSON }] }] },
        executionState: { status: "changes_requested", currentStageId: randomUUID(), currentStageIndex: 0, currentStageType: "review",
          currentParticipant: { type: "user", userId: PERSON }, returnAssignee: { type: "agent", agentId: workerId },
          completedStageIds: [], lastDecisionId: randomUUID(), lastDecisionOutcome: "changes_requested" },
      } : {
        executionPolicy: { mode: "normal", commentRequired: true, stages: [],
          requiredQualityReview: { version: 1, deliverables: [{ key: "copy", label: "Site copy" }] } },
      }) });
    const [contract] = await db.insert(completionContracts).values({ companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "low", completionAuthority: "agent_claim_policy",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "1", objective: "Build the site", criteria: [{ id: "objective", requirement: "Build the site" }] },
      canonicalSha256: `recovery-delivery-${issueId}`, createdByActorType: "system", createdByActorId: "test" }).returning();
    return { companyId, workerId, issueId, contract: contract! };
  }
  type Fixture = Awaited<ReturnType<typeof fixture>>;

  /** One worker turn that reports done with task evidence; the finalizer settles it. An existing run (a continuation the
   * server queued) is started in place. */
  async function doneTurn(f: Fixture, turn: { runId?: string; beforeComplete?: (runId: string) => Promise<void> } = {}) {
    const runId = turn.runId ?? randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
    const native = { nativeIssueId: f.issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, status: "running", runtimeMode: "native" };
    if (turn.runId) await db.update(heartbeatRuns).set(native).where(eq(heartbeatRuns.id, runId));
    else await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.workerId, ...native,
      contextSnapshot: { issueId: f.issueId } });
    await db.update(issues).set({ status: "in_progress", executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, f.issueId));
    await turn.beforeComplete?.(runId);
    const port = new NativeRunCoordinatorStore(db, { companyId: f.companyId, issueId: f.issueId, runId, agentId: f.workerId,
      normalizedSessionId: sessionId, runnerSourceInstanceId: runnerId, completionContractId: f.contract.id,
      completionContractSha256: f.contract.canonicalSha256, completionContractRevision: "1", completionContractCriterionIds: ["objective"] });
    await port.completeRun({ turnId: `turn-${runId}`, result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: "Built the site.", completionClaim: { contractRevision: "1", objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [`task:${f.issueId}`] }], remainingWork: [] },
      evidence: [{ ref: `task:${f.issueId}` }], verification: [], attentionRequests: [], artifacts: [] } as never,
      terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "done" } });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    return runId;
  }

  const nextAction = { [STAGE_REFUSED]: "Correct the review stages or participants", [QUALITY_INCOMPLETE]: "Request or resume the task's required quality review" };

  it.each([STAGE_REFUSED, QUALITY_INCOMPLETE] as const)("continues the worker once with the %s next action", async kind => {
    const f = await fixture(kind);
    const runId = await doneTurn(f);
    expect({ status: (await issue(f.issueId)).status, reasonCode: (await decisionOf(runId)).reasonCode })
      .toEqual({ status: "in_progress", reasonCode: kind });

    const [continuation, ...extra] = await continuationsOf(f, runId);
    expect(extra).toEqual([]);
    expect(continuation).toMatchObject({ agentId: f.workerId, status: "scheduled_retry", scheduledRetryAttempt: 1,
      contextSnapshot: expect.objectContaining({ issueId: f.issueId, retryOfRunId: runId,
        livenessContinuationInstruction: expect.stringContaining(nextAction[kind]) }) });
    // Nothing is left behind as an open note that only a finalization retry would read.
    expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, f.issueId)))
      .filter(action => action.status === "active")).toEqual([]);
    // Settling the same run again adds no second continuation.
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: false });
    expect(await continuationsOf(f, runId)).toHaveLength(1);
    // The dispatcher's own gate admits it to the queued run pool when it is due.
    const promoted = await createRunDispatch(db).promoteScheduledRetry({
      runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });
    expect(promoted.outcome).toBe("promoted");
    expect((await runOf(continuation!.id)).status).toBe("queued");
  });

  it("hands the task to a person when the continuation ends the same way", async () => {
    const f = await fixture(QUALITY_INCOMPLETE);
    const runId = await doneTurn(f);
    const [continuation] = await continuationsOf(f, runId);
    await createRunDispatch(db).promoteScheduledRetry({ runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });

    const again = await doneTurn(f, { runId: continuation!.id });

    expect(await continuationsOf(f, again)).toEqual([]);
    expect((await decisionOf(again)).reasonCode).toBe(QUALITY_INCOMPLETE);
    expect(await issue(f.issueId)).toMatchObject({ status: "blocked",
      unblockDescriptor: { owner: "board", action: expect.stringContaining(nextAction[QUALITY_INCOMPLETE]) } });
    const mine = await attentionService(db).list(f.companyId, { userId: PERSON, view: "mine" });
    expect(mine.items).toEqual(expect.arrayContaining([expect.objectContaining({ subject: expect.objectContaining({ id: f.issueId }) })]));
  });

  it("starts no continuation after a person's Stop, which ends the turn and not the task", async () => {
    const f = await fixture(QUALITY_INCOMPLETE);
    const runId = await doneTurn(f, { beforeComplete: async id => {
      await db.update(heartbeatRuns).set({ resultJson: { personStop: { requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, id));
    } });
    expect(await continuationsOf(f, runId)).toEqual([]);
    expect({ status: (await issue(f.issueId)).status, reasonCode: (await decisionOf(runId)).reasonCode })
      .toEqual({ status: "in_progress", reasonCode: QUALITY_INCOMPLETE });
  });

  it("does not start the continuation while the task is paused", async () => {
    const f = await fixture(STAGE_REFUSED);
    const runId = await doneTurn(f);
    const [continuation] = await continuationsOf(f, runId);
    await db.insert(issueTreeHolds).values({ companyId: f.companyId, rootIssueId: f.issueId, mode: "pause" });
    const promoted = await createRunDispatch(db).promoteScheduledRetry({
      runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });
    expect(promoted.outcome).not.toBe("promoted");
    expect((await runOf(continuation!.id)).status).not.toBe("queued");
  });

  it("does not start the continuation when another run of the task already started", async () => {
    const f = await fixture(STAGE_REFUSED);
    const runId = await doneTurn(f);
    const [continuation] = await continuationsOf(f, runId);
    // A person's comment woke the worker first; that run holds the task.
    const other = randomUUID();
    await db.insert(heartbeatRuns).values({ id: other, companyId: f.companyId, agentId: f.workerId, status: "running",
      contextSnapshot: { issueId: f.issueId } });
    await db.update(issues).set({ executionRunId: other }).where(eq(issues.id, f.issueId));
    const promoted = await createRunDispatch(db).promoteScheduledRetry({
      runId: continuation!.id, companyId: f.companyId, now: continuation!.scheduledRetryAt! });
    expect(promoted.outcome).not.toBe("promoted");
  });
});
