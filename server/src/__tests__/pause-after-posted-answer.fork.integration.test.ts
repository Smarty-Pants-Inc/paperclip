// test-budget:allow-standalone-db: a routed Stop and a manual Pause share a task with a late presentation writer.
import { randomUUID } from "node:crypto";
import { and, eq, ne, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { agents, agentWakeupRequests, authUsers, companies, companyMemberships, createDb, environmentLeases, environments, heartbeatRunEvents,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { deferManualPauseForAcceptedResult } from "../services/pause-turn-before-cancel.js";
import { AGENT_LIFECYCLE_STOP_REASON } from "../services/governance-pause-stop.js";
import { configureAgentLifecycle, createAgentLifecycle } from "../services/agent-lifecycle.js";
import { createLifecycleDriver } from "../services/agent-lifecycle-driver.js";
import { heartbeatService } from "../services/heartbeat.js";
import { closeProcessRunAdmission, resetProcessRunAdmissionForTests } from "../services/heartbeat/run-admission.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { readCompletedAssistantMessageCandidate, resolveHeartbeatRunResponse } from "../services/heartbeat-run-summary.js";
import { issueService } from "../services/issues.js";
import { remoteTerminationReceipt } from "../services/remote-execution-termination.js";
import { notifyNativeCancellation } from "../services/native-runtime/native-cancellation-delivery.js";
import { admitPersonStop } from "../services/native-runtime/native-person-stop-delivery.js";
import { requeueNativePreDispatchInput } from "../services/native-runtime/native-predispatch-input.js";

let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true");
  vi.stubEnv("PAPERCLIP_SERVER_ROLE", "controller");
  temporary = await startEmbeddedPostgresTestDatabase("pause-posted-answer-");
  db = createDb(temporary.connectionString);
  closeProcessRunAdmission(); // Inspect the first successor without starting another provider.
}, 90_000);
afterAll(async () => {
  resetProcessRunAdmissionForTests();
  vi.unstubAllEnvs();
  await db?.$client.end({ timeout: 5 });
  await temporary?.cleanup();
});

it.each(["before release", "after release", "after Resume", "status note only"] as const)(
  "Resume does not ask again for a posted answer, but still sends an unanswered question: %s", async order => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const member = randomUUID(), owner = randomUUID(), opening = randomUUID(), turnId = randomUUID();
    const startedAt = new Date(Date.now() - 60_000);
    const scope = { companyId, agentId, runId }, nativeSessionId = randomUUID();
    const mine = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.id, runId));
    const read = async () => (await db.select().from(heartbeatRuns).where(mine))[0]!;
    await db.insert(companies).values({ id: companyId, name: "Questions", issuePrefix: `P${companyId.slice(0, 6)}` });
    for (const user of [owner, member]) {
      await db.insert(authUsers).values({ id: user, name: user, email: `${user}@example.test`, createdAt: startedAt, updatedAt: startedAt });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: user, status: "active",
        membershipRole: user === owner ? "owner" : "member" });
    }
    await db.insert(agents).values({ id: agentId, companyId, name: "Helper", status: "running", lifecycleState: "ready",
      adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc" }, runtimeConfig: { heartbeat: { wakeOnDemand: true } } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: member });
    const sentAt = new Date(startedAt.getTime() - 1000);
    await db.insert(issueComments).values({ id: opening, companyId, issueId, authorType: "user", authorUserId: member,
      body: "Which folder?", createdAt: sentAt, updatedAt: sentAt });
    const context = { issueId, taskId: issueId, commentId: opening, wakeCommentId: opening, wakeCommentIds: [opening], wakeReason: "issue_commented" };
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, issueId, nativeSessionId, nativeIssueId: issueId, scopeKind: "issue",
      status: "running", startedAt, runtimeMode: "native", runtimeModeResolvedAt: startedAt, invocationSource: "automation", responsibleUserId: member,
      runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } }, contextSnapshot: context, nextEventSeq: 3 });
    const [wake] = await db.insert(agentWakeupRequests).values({ ...scope, source: "automation", triggerDetail: "system",
      reason: "issue_commented", requestedByActorType: "user", requestedByActorId: member, status: "claimed",
      payload: { issueId, commentId: opening, mutation: "comment", _paperclipWakeContext: context } }).returning();
    await db.update(heartbeatRuns).set({ wakeupRequestId: wake!.id }).where(mine);
    await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, controllerBootId: randomUUID(), controllerGeneration: 1,
      leaseExpiresAt: new Date(Date.now() + 120_000), leaseOwner: "other-controller", phase: "observed" });
    await db.insert(heartbeatRunEvents).values({ ...scope, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId } } });
    const posted = await issueService(db).addComment(issueId, "Result:\n\nBlue.", { agentId, runId });
    const final = { runId, turnId, normalizedSessionId: nativeSessionId, itemId: "reply", sourceEventId: randomUUID(),
      payload: { kind: "agentMessage", channel: "final", text: "Result:\nBlue." } };
    const answered = order !== "status note only";
    if (answered) await db.insert(heartbeatRunEvents).values({ ...scope, seq: 2, eventType: "item.completed",
      sourceEventId: final.sourceEventId, payload: { prpEvent: final } });
    const present = async () => {
      const { decision } = resolveHeartbeatRunResponse({ nativeFinalAnswer: true, resultJson: (await read()).resultJson,
        existingComment: posted, runComments: [posted], finalAgentMessage: answered ? readCompletedAssistantMessageCandidate({ seq: 2, prpEvent: final }) : null });
      expect(decision).toMatchObject({ chosenSource: "existing_issue_comment", commentId: posted.id, commentAction: "reuse" });
      await recordRunPresentationDecision(db, { companyId, issueId, runId, decision });
    };
    const service = heartbeatService(db), lifecycle = createAgentLifecycle(db);
    // Its owner has left this Stop open for longer than a Pause waits for one, so the Pause cancels the run.
    const stop = await admitPersonStop(db, await read(), { userId: owner, pressedAt: new Date().toISOString(), requestId: null });
    expect(stop).toMatchObject({ kind: "turn", state: "pending" });
    if (order === "before release") await present();
    await lifecycle.pauseAgent(agentId);
    expect(await deferManualPauseForAcceptedResult(db, runId, AGENT_LIFECYCLE_STOP_REASON)).toBe(true);
    await db.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson},
      '{pauseTurnRequest,requestedAt}', to_jsonb(clock_timestamp() - interval '31 seconds'))` }).where(mine);
    // The other controller takes the actual cancellation intent while the turn Stop is still pending.
    const [environment] = await db.insert(environments).values({ name: `env-${runId}`, driver: "sandbox" }).returning();
    const lease = { id: randomUUID(), heartbeatRunId: runId, companyId, provider: "sandbox-test", providerLeaseId: randomUUID() };
    await db.insert(environmentLeases).values({ ...lease, environmentId: environment!.id, issueId,
      leasePolicy: "reuse_by_environment", status: "active" });
    const cancelling = service.cancelActiveForAgent(agentId);
    await vi.waitFor(async () => expect((await read()).resultJson?.nativeCancellation).toMatchObject({ dispatchState: "pending" }), { timeout: 10_000 });
    await db.transaction(async tx => {
      await tx.update(environmentLeases).set({ status: "released", releasedAt: new Date(), cleanupStatus: "success",
        metadata: { remoteExecutionTermination: remoteTerminationReceipt(lease, { providerLeaseId: lease.providerLeaseId, state: "stopped" }) } })
        .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, lease.id)));
      await notifyNativeCancellation(tx, runId);
      await tx.update(heartbeatRuns).set({ resultJson: sql`jsonb_set(${heartbeatRuns.resultJson}, '{nativeCancellation}',
        ${heartbeatRuns.resultJson}->'nativeCancellation' || ${JSON.stringify({ dispatchState: "acknowledged", dispatched: true,
          acknowledgementAuditId: randomUUID() })}::jsonb)` }).where(mine);
    });
    expect(await cancelling).toMatchObject({ runsSelected: 1, unsettled: [] });
    const stopped = await read();
    expect(stopped).toMatchObject({ status: "cancelled", resultJson: { personStop: { userId: owner } } });
    if (order !== "before release") expect(stopped.resultJson?.presentationDecision).toBeUndefined();
    await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", leaseOwner: null, leaseExpiresAt: null })
      .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId)));
    if (order === "after release" || !answered) {
      await present();
      await requeueNativePreDispatchInput(db, { companyId, id: runId });
    }
    const worker = configureAgentLifecycle(db, createLifecycleDriver(db, {} as never));
    const state = async () => (await db.select({ value: agents.lifecycleState }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId))))[0]?.value;
    try {
      await worker.process(agentId);
      expect(await state()).toBe("paused");
      await lifecycle.resumeAgent(agentId);
      await worker.process(agentId);
      expect(await state()).toBe("ready");
      await service.resumeDeferredExecutionReceipts({ companyId });
      if (order === "after Resume") await present();
      const successors = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
        eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId), ne(heartbeatRuns.id, runId)));
      expect(successors.map(run => run.contextSnapshot?.wakeCommentIds)).toEqual(answered ? [] : [[opening]]);
    } finally { await worker.stop(); }
  }, 60_000);
