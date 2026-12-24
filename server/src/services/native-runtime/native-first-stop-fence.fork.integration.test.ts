import { randomUUID } from "node:crypto";
import { mkdir, readFile, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, isNull, sql } from "drizzle-orm";
import { expect } from "vitest";
import { renderPaperclipWakePrompt } from "@paperclipai/adapter-utils/server-utils";
import { agentWakeupRequests, approvals, authUsers, companyMemberships, completionContracts, environmentLeases, heartbeatRuns, issueAccessGrants, issueRecoveryActions, issues, issueThreadInteractions,
  nativeRunFinalizations, nativeRunResults, statusDecisions, workAssessments } from "@paperclipai/db";
import { heartbeatService } from "../heartbeat.js";
import { issueService } from "../issues.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { issueApprovalService } from "../issue-approvals.js";
import { RemoteRunnerRecoveryError } from "./remote-runner-recovery-diagnostics.js";
import { INTERACTION_DELIVERY_DENIED } from "../agent-interaction-delivery.js";
import { savedStallNoticeDenied } from "./stall-notice-access.fork.js";
import { canonicalNativeRuntimeContextDigest, createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { buildNativeCompletionContract } from "./completion-contracts.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "./native-session-executor.js";
import { materializeAsset } from "./runtime-context.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";

const CAP = "pi_tool_call_limit_reached";

// Exercise the last turn reservation, AFTER session publication. The companion
// blocked-notification test proves this intermediate state with the board Stop.
describeEmbeddedPostgres("first-turn admission during a warm Codex launch", () => {
  const environment = nativeRestartFixture();
  realProcessIt.each(["ordinary", "Stop", "permitted", "trigger revoked", "co-blocker revoked",
    "cap quiet", "cap source Stop", "cap source Stop pending", "cap source Stop, second try", "cap source Stop on the first try", "cap question", "cap block", "cap done", "cap approval", "cap child",
    "resume refused", "cap refused approval", "cap refused account", "cap refused block", "cap exited approval"])("checks authority after opening: %s", async scenario => {
    const cap = scenario.startsWith("cap ");
    const refusal = scenario.includes("refused"), exited = scenario === "cap exited approval";
    const stopped = scenario === "Stop" || (cap && scenario !== "cap quiet") || refusal, denied = scenario.endsWith("revoked");
    const notice = scenario === "permitted" || denied;
    const fixture = await environment.seedRun(`FIRST-${randomUUID()}`);
    const { db, issueId, runId, native } = fixture;
    const { companyId, agentId, runtimeRoot } = environment.current;
    const person = randomUUID(), trigger = randomUUID(), other = randomUUID();
    const summaries = [{ id: trigger, title: "Private trigger title" }, { id: other, title: "Private second title" }];
    const context = { issueId, wakeReason: "issue_blocker_stalled", dependencyBlockedInteraction: true,
      blockerStall: { stalledIssueId: trigger }, unresolvedBlockerSummaries: summaries, unresolvedBlockerIssueIds: [trigger, other] };
    const revokedId = scenario === "trigger revoked" ? trigger : other;
    const grantId = randomUUID();
    if (notice) {
      await db.insert(authUsers).values({ id: person, name: "Owner", email: `${person}@example.invalid`, createdAt: new Date(), updatedAt: new Date() });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: person, membershipRole: "owner", status: "active" });
      await db.update(issues).set({ status: "blocked", responsibleUserId: person }).where(eq(issues.id, issueId));
      for (const summary of summaries) {
        await db.insert(issues).values({ ...summary, companyId, visibility: "private", status: "blocked", responsibleUserId: person });
        await db.insert(issueAccessGrants).values({ id: summary.id === revokedId ? grantId : randomUUID(), issueId: summary.id,
          subjectType: "agent", subjectId: agentId, source: "explicit" });
      }
    }
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    // The cap has already been verified and committed. This exercises the
    // shared Runner reservation after setup, not the Pi driver's warning.
    const source = randomUUID(), firstTry = randomUUID(), secondTry = scenario.endsWith(" try");
    if (cap) {
      const resultId = randomUUID(), assessmentId = randomUUID(), decisionId = randomUUID(), contractId = contract!.id;
      // seedRun created the successor first; keep the source earlier for the
      // same latest-run selection Retry uses on a real scheduled turnover.
      const earlier = sql`(select created_at - interval '5 seconds' from heartbeat_runs where id = ${runId})`;
      await db.insert(heartbeatRuns).values({ id: source, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
        status: "succeeded", createdAt: earlier, finishedAt: earlier, completionContractId: contractId,
        completionContractSha256: contract!.canonicalSha256 });
      await db.insert(nativeRunResults).values({ id: resultId, companyId, issueId, runId: source, completionContractId: contractId,
        serverFingerprint: resultId, schemaStatus: "accepted", resultJson: {}, canonicalSha256: resultId });
      await db.insert(workAssessments).values({ id: assessmentId, companyId, issueId, runId: source, contractId, resultId,
        triggerKind: "native_result", triggerActorCompanyId: companyId, priorIssueStatus: "in_progress", priorStatusVersion: issue!.statusVersion,
        policyVersion: "fixture", assessmentJson: { blocker: { unblockAction: "Continue the work." } }, inputDigest: assessmentId });
      await db.insert(statusDecisions).values({ id: decisionId, companyId, issueId, runId: source, assessmentId, decisionVersion: 1,
        policyVersion: "fixture", fromStatus: "in_progress", toStatus: "in_progress", reasonCode: CAP,
        decisionJson: {}, decisionDigest: decisionId, applicationState: "applied" });
      await db.insert(nativeRunFinalizations).values({ runId: source, companyId, issueId, phase: "committed", resultId, assessmentId, decisionId });
      await db.update(heartbeatRuns).set({ retryOfRunId: source, scheduledRetryReason: CAP, contextSnapshot: { issueId,
        livenessContinuationSourceRunId: source, livenessContinuationReason: CAP } }).where(eq(heartbeatRuns.id, runId));
      // The second try of a continuation whose first start failed: its own retry reason, and a link to that first attempt.
      if (secondTry) {
        await db.insert(heartbeatRuns).values({ id: firstTry, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native", status: "failed",
          createdAt: sql`(select created_at - interval '2 seconds' from heartbeat_runs where id = ${runId})`, finishedAt: new Date(),
          retryOfRunId: source, scheduledRetryReason: CAP });
        await db.update(heartbeatRuns).set({ retryOfRunId: firstTry, scheduledRetryReason: "interrupted_preparation", contextSnapshot: { issueId,
          livenessContinuationSourceRunId: source, livenessContinuationReason: CAP, capStartRetryOfRunId: firstTry } }).where(eq(heartbeatRuns.id, runId));
      }
      await db.update(issues).set({ checkoutRunId: runId }).where(eq(issues.id, issueId));
    }
    const root = join(runtimeRoot, runId), home = join(runtimeRoot, `home-${runId}`);
    await mkdir(root);
    await mkdir(home);
    const runtimeContext = nativeRuntimeContextFixture();
    runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444,
      content: Buffer.from("Complete only the controlled fixture task.\n") }]);
    runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
    const lifecyclePolicy = { mode: "warm" as const, idleTimeoutMs: 60_000 };
    const execution = buildNativeExecutionInput({ companyId, agentId, runId, provider: "codex",
      issue: { id: issueId, identifier: issue!.identifier!, title: issue!.title, description: null, workMode: "standard" },
      taskPrompt: notice ? renderPaperclipWakePrompt({ ...context, reason: context.wakeReason }) : "Respond to the notice.", workspace: { id: runId, cwd: root, repoUrl: null, repoRef: null, branchName: null },
      normalizedSessionId: native.normalizedSessionId, runtimeContext, lifecyclePolicy,
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: buildNativeCompletionContract(issue!, { revision: contract!.revision }) } });
    const [admitted] = await db.update(heartbeatRuns).set({ runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution },
      ...(notice ? { contextSnapshot: context, responsibleUserId: person } : {}),
      usageJson: { budgetDispatch: { handedOffAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId)).returning();
    expect(await savedStallNoticeDenied(db, admitted!)).toBe(false);
    const report = join(root, "result.json"), calls = join(root, "calls.log");
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    const env = { CODEX_HOME: home, PATH: process.env.PATH };
    const runner = createRunnerdCodexTransport({ ...environment.transportOptions(fixture, join(runtimeRoot, `session-${runId}`)),
      codexArgs: ["--state-file", join(root, "state.json"), "--terminal-result-file", report, "--call-log", calls, "--request-log", join(root, "requests.log"), "--durable-turn-ids"],
      runtimeContext, runnerRuntimeContext: runtimeContext, sourceCodexHome: home, environment: env, closeGraceMs: 1_000 });
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
      environment: env, codexTransportFactory: () => runner.transport });
    let openings = 0;
    try {
      const outcome = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        turnTimeoutMs: 15_000, getFreshSessionHandoff: async () => {
          openings++;
          if (denied) {
            const revoked = await db.update(issueAccessGrants).set({ revokedAt: new Date() }).where(and(
              eq(issueAccessGrants.id, grantId), eq(issueAccessGrants.issueId, revokedId), isNull(issueAccessGrants.revokedAt))).returning();
            expect(revoked).toHaveLength(1);
            expect(await savedStallNoticeDenied(db, admitted!)).toBe(true);
          }
          if (scenario.endsWith(" approval")) {
            const [approval] = await db.insert(approvals).values({ companyId, type: "request_board_approval", status: "pending",
              requestedByAgentId: agentId, payload: { title: "Continue?" } }).returning();
            await issueApprovalService(db).link(issueId, approval!.id, { agentId });
          }
          if (scenario === "cap child") await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "automation",
            triggerDetail: "system", reason: "issue_children_completed", status: "claimed", claimedAt: new Date(),
            requestedByActorType: "system", requestedByActorId: "native-status-committer", payload: { issueId,
              _paperclipWakeContext: { issueId, wakeReason: "issue_children_completed", nativeChildCompletionDecisionId: randomUUID() } } });
          if (scenario === "cap question") await db.insert(issueThreadInteractions).values({ companyId, issueId, sourceRunId: source,
            createdByAgentId: agentId, kind: "ask_user_questions", status: "pending", effectiveResolverPolicy: "human_only",
            title: "Choose format", payload: { version: 1, questions: [{ id: "format", prompt: "Which format?",
              selectionMode: "single", required: true, options: [{ id: "text", label: "Text" }] }] } });
          if (scenario.endsWith(" block")) await issueService(db).updateForCompany(issueId, companyId,
            { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for approval." } });
          if (scenario === "cap done") await issueService(db).updateForCompany(issueId, companyId, { status: "done" });
          // Inject the recorded plug-in rejection or proven exit at the last
          // pre-turn boundary. The executor owns actual failure settlement.
          if (refusal) {
            const reason = scenario.endsWith(" account") ? "account_binding_mismatch" : "session_state_unavailable";
            await db.insert(environmentLeases).values({ companyId, issueId, heartbeatRunId: runId, providerLeaseId: "attempt-task",
              metadata: { driver: "plugin", runnerTaskDispatched: false, runnerTaskExecutionStopped: true,
                runnerTaskAdmissionRejection: { taskId: "attempt-task", reason, resumeFrom: "prior-task" } } });
            throw new Error(`runner_task_admission_rejected: ${reason}`);
          }
          if (exited) throw new RemoteRunnerRecoveryError({ stage: "process_verification", reason: "process_not_running", providerTurnIssued: false });
          if (scenario.startsWith("cap source Stop")) await db.update(heartbeatRuns).set({ resultJson: scenario.endsWith("pending")
            ? { personStop: { userId: person, requestedAt: new Date().toISOString(), pending: [randomUUID()] } }
            : { personStopHeld: { userId: person, pressedAt: new Date().toISOString() } },
          }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, scenario.endsWith("first try") ? firstTry : source)));
          if (scenario === "Stop") await db.update(heartbeatRuns).set({ resultJson: { cancelledByActorType: "user",
            executionCancellation: { state: "requested", requestedAt: new Date().toISOString() } } }).where(eq(heartbeatRuns.id, runId));
          return null;
        } });
      if (refusal || exited) await expect(outcome).rejects.toThrow();
      else if (cap && stopped) await expect.soft(outcome).rejects.toThrow("native_cancellation_pending_recovery");
      else if (stopped) await expect(outcome).rejects.toThrow("native_cancellation_pending_recovery");
      else if (denied) await expect.soft(outcome).rejects.toThrow("The saved notification is no longer permitted");
      else await expect(outcome).resolves.toMatchObject({ exitCode: 0 });
      expect(openings).toBe(1);
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect.soft(run!.resultJson?.firstTurnDispatchCommitted === true).toBe(!stopped && !denied);
      const methods = (await readFile(calls, "utf8")).split("\n");
      expect.soft(methods.filter(method => method === "turn/start")).toHaveLength(stopped || denied ? 0 : 1);
      const requests = await readFile(join(root, "requests.log"), "utf8");
      for (const { title } of summaries) expect.soft(requests.includes(title)).toBe(notice && !denied);
      if (refusal || exited) {
        const successors = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.retryOfRunId, runId));
        if (refusal) expect(run!.errorCode).toBe("runner_task_admission_rejected");
        if (exited) {
          const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
          expect.soft(owner).toMatchObject({ phase: "terminal_failure", nextAttemptAt: null });
          expect.soft(run!.error).toBe("runner_remote_process_identity_unavailable");
        }
        if (!cap) expect(successors).toMatchObject([{ scheduledRetryReason: "native_resume_refused_continuation" }]);
        else {
          expect.soft(successors).toHaveLength(0);
          expect((await db.select().from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId)))
            .filter(hold => ["active", "escalated"].includes(hold.status)).map(hold => hold.cause)).toEqual([]);
          const [task] = await db.select().from(issues).where(eq(issues.id, issueId));
          expect(task).toMatchObject({ status: "blocked", executionRunId: null, checkoutRunId: null,
            unblockDescriptor: { owner: "board", action: scenario.endsWith(" block") ? "Wait for approval." : "Continue the work." } });
        }
      }
      if (cap && stopped) {
        const [current] = await db.select().from(issues).where(eq(issues.id, issueId));
        if (scenario.startsWith("cap source Stop")) {
          expect(current).toMatchObject({ status: "in_progress", unblockDescriptor: null });
          expect(run!.resultJson?.startupCancellation).toMatchObject({ errorCode: "pi_tool_call_limit_start_refused" });
          await heartbeatService(db).cancelRun(runId, "Recovered durable native run cancellation", {
            nativeStopRecovery: { exitedBeforeDispatch: false },
          });
          const [ended] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
          expect(ended).toMatchObject({ status: "cancelled", errorCode: "pi_tool_call_limit_start_refused" });
          expect.soft(ended!.resultJson?.nativeCancellation).toMatchObject({ dispatchState: "acknowledged", dispatched: false });
          expect.soft(await db.select({ cause: issueRecoveryActions.cause }).from(issueRecoveryActions).where(eq(issueRecoveryActions.sourceIssueId, issueId))).toEqual([]);
          expect(await db.select().from(issues).where(eq(issues.id, issueId)))
            .toMatchObject([{ status: "in_progress", unblockDescriptor: null, executionRunId: null, checkoutRunId: null }]);
        }
        if (scenario === "cap done") expect(current!.status).toBe("done");
        if (scenario === "cap block") expect(current!.unblockDescriptor?.action).toBe("Wait for approval.");
        if (["cap question", "cap approval", "cap child"].includes(scenario)) {
          // A report's own run goes on with the task, so it waits for nobody. A question and an approval are a person's.
          const handedOver = scenario === "cap child", status = handedOver ? "in_progress" : "blocked";
          expect(current).toMatchObject({ status, executionRunId: runId, checkoutRunId: runId,
            unblockDescriptor: handedOver ? null : { owner: "board", action: "Continue the work." } });
          await heartbeatService(db).cancelRun(runId, "Recovered durable native run cancellation", {
            nativeStopRecovery: { exitedBeforeDispatch: false },
          });
          const [released] = await db.select().from(issues).where(eq(issues.id, issueId));
          expect(released).toMatchObject({ status, executionRunId: null, checkoutRunId: null });
          if (!handedOver) expect(await taskInterruptionPresentation(db, released!)).toMatchObject({ canRetry: true });
        }
      }
      if (denied) {
        expect.soft(run!.errorCode).toBe(INTERACTION_DELIVERY_DENIED);
        const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(owner).toMatchObject({ phase: "terminal_failure", failureCode: INTERACTION_DELIVERY_DENIED, nextAttemptAt: null,
          failureDetail: { nextAction: expect.stringContaining("Check access") } });
        for (const { title } of summaries) expect(JSON.stringify(owner!.failureDetail)).not.toContain(title);
      }
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  });
});
