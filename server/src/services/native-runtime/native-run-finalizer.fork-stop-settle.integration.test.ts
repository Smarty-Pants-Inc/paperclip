// test-budget:allow-standalone-db: Exercise real recovery transactions without modifying the upstream retry suite.
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq, sql } from "drizzle-orm";
import {
  activityLog,
  agents,
  agentWakeupRequests,
  issueComments,
  companies,
  completionContracts,
  createDb,
  heartbeatRuns,
  issueRecoveryActions,
  issueRelations,
  issues,
  statusDecisions,
  nativeRunFinalizations,
  nativeRunResults,
  workspaceOperations,
} from "@paperclipai/db";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN,
  CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { seedInterruptedTurn } from "../../__tests__/helpers/stalled-turn-replay.js";
import { attentionService } from "../attention.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { reconcileNativeFinalizations } from "./native-finalization-reconciler.js";
import { admitPersonStop } from "./native-person-stop-delivery.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "./native-run-finalizer.js";
import { NATIVE_RUN_FAILED_RETRY_CAUSE } from "./status-arbiter.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { issueService } from "../issues.js";

describe("Native finalization after Stop or a dependency change", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID();
  const agentId = randomUUID();
  const userId = "board-user";
  let seq = 0;

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("paperclip-native-stop-settle-");
    db = createDb(temporary.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Exhausted finalization", issuePrefix: "NEF" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Finalizing agent", adapterType: "codex_local", status: "running" });
  }, 30_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function seedAcceptedRun(options: { brokenResult?: boolean; stopped?: boolean; yielded?: boolean; failedRetryStalled?: boolean;
    board?: { answer: string; blocked: boolean; interrupt?: "fallback" | "agent" }; task?: { summary: string; final?: string } } = {}) {
    seq += 1;
    const issueId = randomUUID(), contractId = randomUUID(), runId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: `Finalize saved result ${seq}`, status: "in_progress",
      assigneeAgentId: agentId, workMode: "standard" });
    await db.insert(completionContracts).values({
      id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "phase6-v1", risk: options.task ? "low" : "standard",
      completionAuthority: options.task ? "agent_claim_policy" : "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "phase6-v1", objective: "Finalize the saved result",
        criteria: [{ id: "objective", requirement: "The saved result is applied" }] },
      canonicalSha256: `exhausted-contract-${seq}`, createdByActorType: "system", createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      runtimeModeReason: "persisted_before_kill_switch", nativeIssueId: issueId, nativeSessionId: runId,
      runnerInstanceId: contractId, completionContractId: contractId,
      completionContractSha256: `exhausted-contract-${seq}`, contextSnapshot: { issueId },
    });
    const port = new PaperclipControlPlanePort(db, {
      companyId, issueId, runId, agentId, sessionId: runId, completionContractId: contractId,
      completionContractSha256: `exhausted-contract-${seq}`, sourceInstanceId: contractId,
      controlPlaneSourceInstanceId: `exhausted-control-${seq}`,
    });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN,
      identity: { companyId, issueId, runId, agentId, sessionId: runId }, sourceInstanceId: contractId });
    if (options.board) {
      const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
        authorUserId: userId, body: "Is the report ready?" }).returning();
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, runId, source: "automation",
        reason: "issue_commented", requestedByActorType: "user", requestedByActorId: userId, status: "claimed",
        payload: { issueId, commentId: question!.id } }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id, startedAt: sql`now()` }).where(eq(heartbeatRuns.id, runId));
      await issueService(db).checkout(issueId, agentId, ["in_progress"], runId);
      if (options.board.blocked) {
        const [blocker] = await db.insert(issues).values({ companyId, title: "Input", status: "todo", assigneeAgentId: agentId }).returning();
        await new PaperclipRunnerToolAuthority(db, { companyId, issueId, agentId, runId }).execute({
          tool: "set_dependencies", callId: randomUUID(), arguments: { idempotencyKey: randomUUID(), blockedByTaskIds: [blocker!.id] },
        });
        expect((await issueService(db).getDependencyReadiness(issueId)).unresolvedBlockerIssueIds).toEqual([blocker!.id]);
      }
    }
    if (options.failedRetryStalled) {
      // The run that the committer itself dispatched after a failed turn.
      const wake = { companyId, agentId, source: "automation" as const, triggerDetail: "system" as const, reason: "issue_status_changed", requestedByActorType: "system" as const };
      const [intent] = await db.insert(agentWakeupRequests).values({ ...wake, status: "completed", requestedByActorId: "native-status-committer",
        payload: { issueId, retryCause: NATIVE_RUN_FAILED_RETRY_CAUSE } }).returning();
      const [receipt] = await db.insert(agentWakeupRequests).values({ ...wake, runId, status: "claimed",
        requestedByActorId: `native-status-wake-dispatch:${intent!.id}`, payload: { issueId } }).returning();
      await db.update(heartbeatRuns).set({ wakeupRequestId: receipt!.id, startedAt: sql`now()`,
        contextSnapshot: { issueId, nativeStatusWakeIntentId: intent!.id } }).where(eq(heartbeatRuns.id, runId));
      await seedInterruptedTurn(db, { companyId, runId, agentId });
    }
    const fallback = options.board?.interrupt ? await seedInterruptedTurn(db, { companyId, runId, agentId }) : null;
    const taskResult = options.task && { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: options.task.summary,
      completionClaim: { contractRevision: "phase6-v1", objectiveSatisfied: true, remainingWork: [],
        criteria: [{ criterionId: "objective", status: "satisfied" as const, evidenceRefs: [] }] }, evidence: [], verification: [] };
    if (taskResult) {
      const event = { schema: "paperclip.prp.event.v1", schemaVersion: 1, runId, normalizedSessionId: runId,
        turnId: runId, priority: 0, emittedAt: new Date().toISOString(), sourceSeq: 1 } as const;
      await port.appendEvent({ ...event, sourceKind: "runner", sourceInstanceId: contractId, sourceEventId: `${runId}:message`,
        eventType: "item.completed", payload: { kind: "agentMessage", channel: options.task?.final ? "final" : "progress",
          text: options.task?.final ?? "Checking the ledger." } });
      // The real control-plane receipt is part of validating the accepted answer's digest.
      await port.appendEvent({ ...event, sourceKind: "control_plane", sourceInstanceId: `exhausted-control-${seq}`,
        sourceEventId: `${runId}:accepted`, eventType: "run.result.accepted", payload: { result: taskResult } });
    }
    await port.completeRun({
      ...(taskResult ? { turnId: runId } : {}),
      result: options.board?.interrupt === "fallback" ? fallback!("phase6-v1", "objective")
        : options.board ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
        summary: options.board.answer, continuation: { kind: "response_wake", summary: "Wait for reply", idempotencyKey: `answer-${seq}` },
      } : options.yielded ? { ...CONTROL_PLANE_CONFORMANCE_RESULT, reportedWorkDisposition: "yielded",
        completionClaim: { contractRevision: "phase6-v1", objectiveSatisfied: false, criteria: [],
          remainingWork: [{ description: "Finish the task", blocksCompletion: true }] },
        continuation: { kind: "same_agent", summary: "Continue the task", idempotencyKey: `continue-${seq}` },
      } : taskResult ?? CONTROL_PLANE_CONFORMANCE_RESULT,
      terminal: options.yielded || options.board ? { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, reportedWorkDisposition: "yielded" }
        : CONTROL_PLANE_CONFORMANCE_TERMINAL,
      callerResultId: `exhausted-result-${seq}`,
    });
    if (options.stopped) {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      await expect(admitPersonStop(db, run!, { pressedAt: new Date().toISOString(), userId, requestId: null }))
        .resolves.toMatchObject({ kind: "finalization" });
    }
    if (options.brokenResult || options.failedRetryStalled) await setResultTerminal(runId, options.brokenResult ? "unknown" : "failed");
    await db.insert(workspaceOperations).values({ companyId, heartbeatRunId: runId, issueId,
      phase: "workspace_finalize", status: "succeeded" });
    return { issueId, runId };
  }

  it("returns only the second writer's waiting words when Stop lands during finalization", async () => {
    const { issueId, runId } = await seedAcceptedRun({ board: { answer: "Here is the report.", blocked: false } });
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [row] = await db.execute<{ first: string; second: string }>(sql`select
      clock_timestamp()::text as first, (clock_timestamp() + interval '400 milliseconds')::text as second`);
    const send = async (authorUserId: string, seconds: number) => {
      const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user",
        authorUserId, body: "Check the figures.", createdAt: new Date(Date.parse(row!.first) + seconds * 1000) }).returning();
      return comment!.id;
    };
    const stopped = await send("blake", -1), other = await send("casey", -1), later = await send("blake", 1);
    const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
      reason: "issue_execution_deferred", requestedByActorType: "user", requestedByActorId: "blake",
      status: "deferred_issue_execution", payload: { issueId, commentId: later,
        _paperclipWakeContext: { wakeCommentIds: [stopped, other, later] } } }).returning();
    const press = (userId: string, pressedAt: string, requestId: string) =>
      admitPersonStop(db, run!, { userId, pressedAt, requestId });
    const id = randomUUID();
    await expect(press(userId, row!.first, randomUUID())).resolves.toMatchObject({ kind: "finalization" });
    await expect(press("blake", row!.second, id)).resolves.toMatchObject({ kind: "finalization" });
    await expect(press("blake", new Date(Date.parse(row!.second) + 2000).toISOString(), id)).resolves.toMatchObject({ kind: "no_op" });
    const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [waiting] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wake!.id));
    expect.soft(saved!.resultJson?.personStop).toMatchObject({ returned: [stopped] });
    expect(waiting).toMatchObject({ status: "deferred_issue_execution",
      payload: { _paperclipWakeContext: { wakeCommentIds: [other, later] } } });
  });

  async function setResultTerminal(runId: string, runTerminalState: string) {
    const stored = await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, runId)).then(rows => rows[0]!);
    await db.update(nativeRunResults).set({ resultJson: { ...(stored.resultJson as Record<string, unknown>),
      terminal: { ...CONTROL_PLANE_CONFORMANCE_TERMINAL, runTerminalState } } }).where(eq(nativeRunResults.id, stored.id));
  }

  /** Three failed finalizations of a deterministic cause: no automatic delay applies. */
  async function exhaustFinalization(runId: string) {
    for (let attempt = 0; attempt < 3; attempt += 1) {
      await db.update(nativeRunFinalizations).set({ nextAttemptAt: new Date(0) }).where(eq(nativeRunFinalizations.runId, runId));
      await reconcileNativeFinalizations(db, [runId]);
    }
  }

  const coordinator = (runId: string) => db.select().from(nativeRunFinalizations)
    .where(eq(nativeRunFinalizations.runId, runId)).then(rows => rows[0]!);
  const issueRow = (issueId: string) => db.select().from(issues).where(eq(issues.id, issueId)).then(rows => rows[0]!);
  const runCount = (issueId: string) => db.select({ count: sql<number>`count(*)::int` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.nativeIssueId, issueId))).then(rows => rows[0]!.count);

  it.each([
    ["fallback", false, "live_continuation_registered"], ["fallback", true, "live_continuation_registered"],
    ["agent", false, "board_response_waiting"], ["agent", true, "board_response_wait_superseded"],
  ] as const)("reconciles a stalled Board turn: %s response wake, newer input: %s", async (interrupt, newer, reason) => {
    const { runId, issueId } = await seedAcceptedRun({ board: { interrupt, blocked: false,
      answer: "Is the report complete?" } });
    if (newer) await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: "Check April too." });
    await reconcileNativeFinalizations(db, [runId]);
    const decisions = await db.select({ reason: statusDecisions.reasonCode, json: statusDecisions.decisionJson }).from(statusDecisions)
      .where(and(eq(statusDecisions.companyId, companyId), eq(statusDecisions.issueId, issueId), eq(statusDecisions.runId, runId)));
    expect(decisions.map(decision => decision.reason)).toEqual([reason]);
    // The request that the run answers was read again under the commit's locks, also when the stall's decision took the wait's place.
    expect(decisions[0]!.json).toMatchObject({ boardResponseWaitOrigin: { runId } });
    if (!newer) expect(decisions[0]!.json).toMatchObject({ boardResponseWait: { runId } });
  });

  it("a stalled retry of a failed turn holds its own task for the board", async () => {
    const { runId, issueId } = await seedAcceptedRun({ failedRetryStalled: true });
    await reconcileNativeFinalizations(db, [runId]);
    expect(await issueRow(issueId)).toMatchObject({ status: "blocked", unblockDescriptor: { owner: "board",
      action: expect.stringContaining("The run was already the automatic retry of a failed turn") } });
  });

  // The decision is made, and before it is committed somebody else takes the task or another run takes its execution.
  it.each(["the task goes to another agent", "another run takes the task over"] as const)(
    "a stalled retry of a failed turn doesn't hold the task when %s before the commit", async change => {
      const { runId, issueId } = await seedAcceptedRun({ failedRetryStalled: true });
      const other = randomUUID(), successor = randomUUID();
      await db.insert(agents).values({ id: other, companyId, name: "Builder", adapterType: "codex_local", status: "active" });
      await db.insert(heartbeatRuns).values({ id: successor, companyId, agentId, status: "queued", contextSnapshot: { issueId } });
      const set = change === "the task goes to another agent" ? `assignee_agent_id = '${other}'` : `execution_run_id = '${successor}'`;
      await db.execute(sql.raw(`create or replace function moves_on() returns trigger as $$ begin update issues set ${set} where id = '${issueId}'; return new; end $$ language plpgsql`));
      await db.execute(sql.raw(`create trigger moves_on after update on native_run_finalizations for each row when (new.run_id = '${runId}' and new.phase = 'arbitrating') execute function moves_on()`));
      try { await reconcileNativeFinalizations(db, [runId]); } finally { await db.execute(sql`drop trigger moves_on on native_run_finalizations`); }
      expect((await issueRow(issueId)).status).toBe("in_progress");
      expect(await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
    });

  it.each([false, true])("delivers the Board answer exactly once after set_dependencies (blocked: %s)", async blocked => {
    const answer = "The report is ready. Would you like a copy?";
    const { issueId, runId } = await seedAcceptedRun({ board: { answer, blocked } });
    for (let pass = 0; pass < 2; pass++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      await expect(coordinator(runId)).resolves.toMatchObject({ phase: "committed" });
      const replies = await db.select({ body: issueComments.body }).from(issueComments).where(and(
        eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId), eq(issueComments.authorAgentId, agentId)));
      expect(replies).toEqual([{ body: answer }]);
    }
    await expect(db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId)))
      .resolves.toMatchObject([{ reasonCode: "board_response_waiting", decisionJson: { boardResponseWait: { runId } } }]);
  });

  it.each(["company", "person", "cancelled task", "handed on"])("a successful save after Stop: %s", async who => {
    const { issueId, runId } = await seedAcceptedRun();
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "company_emergency_stop", finishedAt: new Date(),
      ...(who === "person" ? { resultJson: sql`${heartbeatRuns.resultJson} || '{"personStop":{"requestedAt":"earlier"}}'::jsonb` } : {}),
    }).where(eq(heartbeatRuns.id, runId));
    if (who === "cancelled task") await db.update(issues).set({ status: "cancelled" }).where(eq(issues.id, issueId));
    if (who === "handed on") await db.update(issues).set({ assigneeAgentId: null, assigneeUserId: userId }).where(eq(issues.id, issueId));
    for (const projectRunStatus of [false, true]) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus });
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(run?.status).toBe(who === "company" ? "succeeded" : "cancelled");
    }
    if (who === "cancelled task") expect((await issueRow(issueId)).status).toBe("cancelled");
    if (who === "handed on") expect((await issueRow(issueId)).assigneeUserId).toBe(userId);
    expect(await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId))).toHaveLength(1);
  });

  const summary = "The March ledger balances.";
  const final = "The books balance. I saved the totals in March.";
  async function stoppedTask(finalMessage?: string, deferReply = true) {
    const { issueId, runId } = await seedAcceptedRun({ task: { summary, final: finalMessage } });
    await db.update(heartbeatRuns).set({ status: "cancelled", errorCode: "company_emergency_stop", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ status: "blocked" }).where(eq(issues.id, issueId));
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true,
      skipNativeResponsePresentation: deferReply });
    const end = await coordinator(runId);
    expect(end.phase).toBe("committed");
    expect(await issueRow(issueId)).toMatchObject({ status: "done", lastStatusDecisionId: end.decisionId });
    const run = () => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)).then(rows => rows[0]!);
    expect(await run()).toMatchObject({ status: "succeeded", resultJson: { recoveredExecutionFailure: { errorCode: "company_emergency_stop" } } });
    const replies = () => db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
      eq(issueComments.authorAgentId, agentId), eq(issueComments.createdByRunId, runId)));
    const recover = () => recoverCommittedNativeChatResponse(db, { companyId, issueId, runId });
    return { issueId, runId, run, replies, recover };
  }

  it.each([undefined, final])("shows the saved task answer once after Emergency STOP (separate final: %s)", async message => {
    const f = await stoppedTask(message, false);
    const posted = await f.replies();
    expect(posted).toMatchObject([{ body: message ?? summary, authorType: "agent", deletedAt: null }]);
    expect((await f.run()).resultJson?.presentationDecision).toMatchObject({ commentId: posted[0]!.id,
      chosenSource: message ? "final_agent_message" : "semantic_result_summary", commentAction: "create" });
    expect(await f.recover()).toBe(false);
    expect(await f.replies()).toEqual(posted);
  });

  it("publishes one saved task summary when two repairs meet after the status commit", async () => {
    const f = await stoppedTask();
    expect(await f.replies()).toEqual([]);
    // Neither another turn's reply nor an adapter field on the interrupted run is this accepted answer.
    await db.update(heartbeatRuns).set({
      resultJson: sql`${heartbeatRuns.resultJson} || '{"finalResponse":{"final":true,"text":"Not the accepted answer."}}'::jsonb`,
    }).where(eq(heartbeatRuns.id, f.runId));
    const prior = randomUUID();
    await db.insert(heartbeatRuns).values({ id: prior, companyId, agentId, nativeIssueId: f.issueId, runtimeMode: "native",
      status: "succeeded", createdAt: new Date(0), finishedAt: new Date(1) });
    await db.insert(issueComments).values({ companyId, issueId: f.issueId, authorType: "agent", authorAgentId: agentId,
      body: "February balanced too.", createdByRunId: prior });
    expect((await Promise.all([f.recover(), f.recover()])).sort()).toEqual([false, true]);
    expect(await f.replies()).toMatchObject([{ body: summary, deletedAt: null }]);
    expect(await db.select().from(issueComments).where(eq(issueComments.createdByRunId, prior)))
      .toMatchObject([{ body: "February balanced too.", deletedAt: null }]);
  });

  it.each([false, true])("does not repeat a saved task answer without a presentation receipt (deleted: %s)", async deleted => {
    const f = await stoppedTask();
    const svc = issueService(db);
    const original = await svc.addComment(f.issueId, summary, { agentId, runId: f.runId });
    if (deleted) await svc.tombstoneComment(original.id, { actorType: "user", userId });
    expect(await f.recover()).toBe(false);
    expect(await f.replies()).toMatchObject([{ id: original.id, body: deleted ? "" : summary,
      deletedAt: deleted ? expect.any(Date) : null }]);
  });

  it.each([undefined, final])("keeps a saved answer behind a newer cancelled attempt (separate final: %s)", async message => {
    const f = await stoppedTask(message);
    await db.insert(heartbeatRuns).values({ companyId, agentId, status: "cancelled",
      contextSnapshot: { issueId: f.issueId }, finishedAt: new Date() });
    expect(await f.recover()).toBe(false);
    expect(await f.replies()).toEqual([]);
  });

  it.each([
    ["deleted content", { contentDeletedAt: new Date() }],
    ["deleted copies", { answerCopiesDeletedAt: new Date() }],
    ["refused presentation", { presentationDecision: { commentAction: "none" } }],
    ["failed publication", { responsePublication: { state: "failed", lastReason: "publication_refused" } }],
    ["person Stop", { personStop: { requestedAt: new Date() } }],
  ] as const)("does not post the saved task answer after %s", async (_reason, marks) => {
    const f = await stoppedTask();
    await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify(marks)}::jsonb` })
      .where(eq(heartbeatRuns.id, f.runId));
    expect(await f.recover()).toBe(false);
    expect(await f.replies()).toEqual([]);
  });

  it.each(["rejected", "changed"])("does not post a %s result even though the task is done", async fault => {
    const f = await stoppedTask();
    await db.update(nativeRunResults).set(fault === "rejected" ? { schemaStatus: "rejected" } : {
      resultJson: sql`jsonb_set(${nativeRunResults.resultJson}, '{result,summary}', '"Changed after acceptance"'::jsonb)`,
    }).where(eq(nativeRunResults.runId, f.runId));
    expect(await f.recover()).toBe(false);
    expect(await f.replies()).toEqual([]);
  });

  it("logs the status change when an unstopped task moves to review", async () => {
    const { issueId, runId } = await seedAcceptedRun({ brokenResult: true });
    await exhaustFinalization(runId);
    await expect(db.select().from(activityLog).where(and(eq(activityLog.runId, runId), eq(activityLog.entityId, issueId))))
      .resolves.toContainEqual(expect.objectContaining({ action: "issue.updated",
        details: expect.objectContaining({ fromStatus: "in_progress", toStatus: "in_review" }) }));
  });

  it("settles the escalated finalization card when a stopped run commits", async () => {
    const { issueId, runId } = await seedAcceptedRun({ stopped: true });
    const finalize = (fail = false) => finalizeNativeRun({ db, runId, projectRunStatus: true,
      workspaceFinalizeStatus: "succeeded", failpoint: fail ? "status_projection" : undefined });
    for (let attempt = 0; attempt < 2; attempt++) {
      await finalize(true);
      await expect(coordinator(runId)).resolves.toMatchObject({ phase: "retryable_failure",
        failureCode: "side_effect_planning_failed" });
    }
    // The watchdog can spend its own last attempt before the finalizer retries.
    const [hold] = await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId));
    expect(hold).toMatchObject({ status: "active", attemptCount: 2, wakePolicy: { kind: "resume_native_run", runId } });
    const escalated = await issueRecoveryActionService(db).upsertSourceScoped({
      companyId, sourceIssueId: issueId, kind: "active_run_watchdog", preserveExistingOwner: true,
      cause: hold!.cause, fingerprint: hold!.fingerprint, nextAction: hold!.nextAction,
    });
    expect(escalated).toMatchObject({ id: hold!.id, status: "escalated", ownerType: "board", wakePolicy: null });
    const hasCard = async () => (await attentionService(db).list(companyId, { userId })).items
      .some(item => item.sourceKind === "recovery_action" && item.subject.id === hold!.id);
    expect(await hasCard()).toBe(true);

    await finalize();
    await expect(coordinator(runId)).resolves.toMatchObject({ phase: "committed" });
    await expect(db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId))).resolves.toMatchObject([
      { nativePhase: "committed", resultJson: { personStop: { userId } } },
    ]);
    expect.soft(await hasCard()).toBe(false);
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold!.id)))
      .resolves.toMatchObject([{ status: "resolved", outcome: "restored" }]);
  });

  it.each(["in_progress", "todo"] as const)("commits without starting blocked work from %s", async (status) => {
    const { issueId, runId } = await seedAcceptedRun({ stopped: status === "in_progress", yielded: status === "todo" });
    if (status === "todo") await db.update(issues).set({ status }).where(eq(issues.id, issueId));
    const [blocker] = await db.insert(issues).values({ companyId, title: "Awaiting input", status: "todo" }).returning();
    await db.insert(issueRelations).values({ companyId, issueId: blocker!.id, relatedIssueId: issueId, type: "blocks" });
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    const result = await coordinator(runId);
    expect(result).toMatchObject({ phase: "committed", failureCode: null });
    await expect(db.select().from(statusDecisions).where(eq(statusDecisions.id, result.decisionId!)))
      .resolves.toMatchObject([{ decisionJson: { toStatus: status, ...(status === "todo" ? { statusAction: "preserve" } : {}) } }]);
    await expect(issueRow(issueId)).resolves.toMatchObject({ status });
    await expect(runCount(issueId)).resolves.toBe(1);
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .resolves.toHaveLength(0);
  });

  it("ends a stopped turn without delayed backoffs or moving the task to review on exhaustion", async () => {
    const { issueId, runId } = await seedAcceptedRun({ stopped: true });
    for (let attempt = 0; attempt < 3; attempt++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true,
        failpoint: "status_projection" });
    }
    const result = await coordinator(runId);
    expect.soft(result).toMatchObject({ phase: "terminal_failure", failureCode: "native_finalization_retry_exhausted",
      nextAttemptAt: null, recoveryHistory: [] });
    await expect(issueRow(issueId)).resolves.toMatchObject({ status: "in_progress" });
    await expect(db.select().from(activityLog).where(and(eq(activityLog.runId, runId), eq(activityLog.entityId, issueId))))
      .resolves.toContainEqual(expect.objectContaining({ action: "issue.status_decision_recorded",
        details: expect.objectContaining({ fromStatus: "in_progress", toStatus: "in_progress" }) }));
  });

  it("does not put a stopped task in review when the result is invalid", async () => {
    const { issueId, runId } = await seedAcceptedRun({ stopped: true, brokenResult: true });
    await exhaustFinalization(runId);
    await expect(coordinator(runId)).resolves.toMatchObject({ phase: "terminal_failure" });
    await expect(issueRow(issueId)).resolves.toMatchObject({ status: "in_progress" });
  });

  it("keeps a transient failure with the agent during automatic backoff", async () => {
    const { issueId, runId } = await seedAcceptedRun();
    for (let attempt = 0; attempt < 3; attempt++) {
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true,
        failpoint: "status_projection" });
    }
    await expect(coordinator(runId)).resolves.toMatchObject({ phase: "retryable_failure", nextAttemptAt: expect.any(Date) });
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .resolves.toMatchObject([{ status: "active", ownerType: "agent", wakePolicy: { kind: "resume_native_run", runId } }]);
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    await expect(coordinator(runId)).resolves.toMatchObject({ phase: "committed" });
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
      .resolves.toMatchObject([{ status: "resolved", outcome: "restored" }]);
  });

  it.each(["other run", "other cause"])("does not settle an escalated watchdog for a different identity: %s", async (other) => {
    const { issueId, runId } = await seedAcceptedRun({ stopped: true });
    const cause = other === "other cause" ? "native_continuation_requires_reconciliation" : "side_effect_planning_failed";
    const actions = issueRecoveryActionService(db);
    const input = { companyId, sourceIssueId: issueId, kind: "active_run_watchdog" as const, cause,
      evidence: { runId: other === "other run" ? randomUUID() : runId, coordinatorAttempt: 1, originalFailureCode: cause },
      fingerprint: `different-${seq}`, maxAttempts: 2, nextAction: "Review this incident" };
    await actions.upsertSourceScoped(input);
    const hold = await actions.upsertSourceScoped(input);
    expect(hold.status).toBe("escalated");
    await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
    await expect(coordinator(runId)).resolves.toMatchObject({ phase: "committed" });
    await expect(db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.id, hold.id)))
      .resolves.toMatchObject([{ status: "escalated", ownerType: "board" }]);
  });
});
