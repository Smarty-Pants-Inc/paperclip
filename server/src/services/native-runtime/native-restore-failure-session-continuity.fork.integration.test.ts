import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, authUsers, companies, companyMemberships, companySecrets, createDb,
  heartbeatRuns, issues, nativeRunFinalizations } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { issueRecoveryActionService } from "../issue-recovery-actions.js";
import { aiConnectionService } from "../ai-connections.js";
import { secretService } from "../secrets.js";
import { RemoteWorkspaceRestoreError } from "../remote-workspace-transport.js";

const RESTORE_FAILED = "remote_workspace_restore_failed";

// Fork: a native run that failed remote_workspace_restore_failed at sandbox_restore before any provider turn ran
// nothing in the task's conversation. When its fresh-session request came from the system recovery marker, the failure
// write keeps the task's saved pointer so the next run resumes the kept conversation. When the fresh request came from a
// person's new conversation, Reset Sessions, an account change or a fresh assignment, the failure write empties the
// pointer as on base, and the real bounded retry scheduler starts one fresh conversation.
describe("a restore failure before any provider turn and the task's saved session", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID(), owner = randomUUID();
  let shared: { connectionId: string; grantId: string };
  let sessionMetadata: Record<string, unknown>;
  const noProviderWork = () => heartbeatService(db, { nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); } });

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("native-restore-failure-session-");
    db = createDb(temporary.connectionString);
    await db.insert(authUsers).values({ id: owner, name: "Owner", email: `${owner}@example.test`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companies).values({ id: companyId, name: "Restore failure", issuePrefix: "RSF", defaultResponsibleUserId: owner });
    await db.insert(companyMemberships).values({ companyId, principalId: owner, principalType: "user", status: "active",
      membershipRole: "owner" });
    shared = await aiConnectionService(db).save(companyId, owner, { provider: "openai", method: "api_key", ownership: "shared",
      name: "Company key", apiKey: "fixture-shared", agentIds: [], allAgents: true }, "fixture-shared");
    await db.insert(agents).values({ id: agentId, companyId, name: "Chat agent", role: "engineer", status: "active",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { aiConnection: { provider: "openai", method: "api_key", mode: "shared", ...shared } }, permissions: {} });
    const bootstrapIssueId = randomUUID();
    await db.insert(issues).values({ id: bootstrapIssueId, companyId, title: "First task", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: bootstrapIssueId,
      sessionParamsJson: { sessionId: randomUUID() } });
    const heartbeat = noProviderWork();
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId: bootstrapIssueId }, contextSnapshot: { issueId: bootstrapIssueId, taskId: bootstrapIssueId } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [prepared] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.taskKey, bootstrapIssueId)));
    expect(prepared?.sessionParamsJson, "the configuration metadata of a prepared session").toBeTruthy();
    expect(prepared?.sessionParamsJson?.paperclipAiCredentialIdentity, "the AI account identity").toBeTruthy();
    sessionMetadata = prepared!.sessionParamsJson!;
  }, 90_000);

  afterAll(async () => {
    if (db) {
      await heartbeatService(db).drainActiveRunExecutions();
      await db.$client.end();
    }
    await temporary?.cleanup();
  });

  /** The task's last turn ran in `sessionId`; its pointer still names that kept conversation. */
  async function keptTask() {
    const issueId = randomUUID(), priorRunId = randomUUID(), sessionId = randomUUID();
    const now = Date.now();
    await db.insert(issues).values({ id: issueId, companyId, title: "Kept conversation", status: "in_progress", priority: "medium",
      assigneeAgentId: agentId, responsibleUserId: owner });
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, status: "succeeded", runtimeMode: "native",
      nativeIssueId: issueId, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId },
      responsibleUserId: owner, sessionIdAfter: sessionId, createdAt: new Date(now - 300_000),
      startedAt: new Date(now - 299_000), finishedAt: new Date(now - 240_000) });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId,
      sessionParamsJson: { ...sessionMetadata, sessionId }, sessionDisplayId: sessionId, lastRunId: priorRunId });
    return { issueId, priorRunId, sessionId };
  }

  function restoreFailureService(input: {
    issueId: string;
    afterTurn?: { setNativeSession: boolean };
  }) {
    let failed = false;
    return heartbeatService(db, {
      nativeSessionBackendFactory: () => { throw new Error("no provider work in this test"); },
      beforeNativeRuntimeSelection: async runId => {
        if (failed) return;
        failed = true;
        await db.update(heartbeatRuns).set({ runtimeMode: "native", runtimeModeResolvedAt: new Date(),
          nativeIssueId: input.issueId }).where(eq(heartbeatRuns.id, runId));
        if (input.afterTurn) {
          const newSessionId = randomUUID();
          if (input.afterTurn.setNativeSession) {
            await db.update(heartbeatRuns).set({ nativeSessionId: newSessionId,
              runnerProfileJson: { sessionCheckpoint: { identity: { runId, sessionId: newSessionId },
                providerSessionId: newSessionId } } }).where(eq(heartbeatRuns.id, runId));
          }
          await appendHeartbeatRunEvent(db, { companyId, runId, agentId, eventType: "turn.accepted",
            payload: { prpEvent: { turnId: randomUUID() } } });
          // The native turn projection names this run as the stub source (runner-goals.ts).
          await db.update(agentTaskSessions).set({ goalSourceId: `native:${runId}` })
            .where(and(eq(agentTaskSessions.companyId, companyId), eq(agentTaskSessions.agentId, agentId),
              eq(agentTaskSessions.taskKey, input.issueId)));
        }
        await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId: input.issueId,
          phase: "terminal_failure", failureCode: RESTORE_FAILED });
        throw new RemoteWorkspaceRestoreError("sandbox_restore", true,
          new Error("remote_workspace_operation_failed: operation=upload transport=provider_error"));
      },
    });
  }

  async function pointerFor(issueId: string) {
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
      eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.taskKey, issueId)));
    return pointer ?? null;
  }

  async function failedRunFor(issueId: string, priorRunId?: string) {
    const rows = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.agentId, agentId), eq(heartbeatRuns.issueId, issueId)));
    return rows.find(row => row.id !== priorRunId)!;
  }

  /** The real bounded retry scheduler, due-time promotion and dispatch, as the failure path drives them. */
  async function runScheduledRetry(issueId: string, failedId: string) {
    await db.update(issues).set({ status: "in_progress", unblockDescriptor: null, blockedTransitionAt: null })
      .where(eq(issues.id, issueId));
    await issueRecoveryActionService(db).resolveActiveForIssue({ companyId, sourceIssueId: issueId,
      status: "resolved", outcome: "restored" });
    const heartbeat = noProviderWork();
    const scheduled = await heartbeat.scheduleBoundedRetry(failedId);
    expect(scheduled).toMatchObject({ outcome: "scheduled" });
    const [retryRow] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.retryOfRunId, failedId)));
    expect(retryRow, "one scheduled retry row").toBeTruthy();
    await heartbeat.promoteDueScheduledRetries(new Date(Date.now() + 3_600_000));
    let retry = retryRow!;
    for (let pass = 0; pass < 3 && retry.status !== "failed" && retry.status !== "succeeded"; pass += 1) {
      await heartbeat.resumeQueuedRuns();
      await heartbeat.drainActiveRunExecutions();
      const [current] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, retryRow!.id));
      retry = current!;
    }
    expect(retry, `scheduled retry status/error ${retry.status}/${retry.errorCode ?? "none"}`)
      .toMatchObject({ status: "failed", errorCode: "adapter_failed" });
    return retry;
  }

  async function expectFreshReason(runId: string) {
    await expect.poll(async () => {
      const [row] = await db.select({ profile: heartbeatRuns.runnerProfileJson }).from(heartbeatRuns)
        .where(eq(heartbeatRuns.id, runId));
      return ((row?.profile as { sessionContinuity?: { reason?: string } } | null)
        ?.sessionContinuity?.reason) ?? null;
    }, { timeout: 5_000 }).not.toBeNull();
  }

  it("keeps the pointer across the system recovery marker and the real retry resumes the kept conversation", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const heartbeat = restoreFailureService({ issueId });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, forceFreshSession: true, wakeReason: "issue_recovery_action_restored",
        source: "issue.recovery_action_resolution" } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    expect(failed.error).toContain("step=sandbox_restore");
    const afterFailure = await pointerFor(issueId);
    expect(afterFailure).toMatchObject({ sessionDisplayId: sessionId, lastRunId: priorRunId,
      sessionParamsJson: expect.objectContaining({ sessionId }) });
    const retry = await runScheduledRetry(issueId, failed.id);
    const pointer = await pointerFor(issueId);
    expect({ display: pointer?.sessionDisplayId, sessionId: (pointer?.sessionParamsJson as { sessionId?: string } | null)?.sessionId,
      retrySessionIdBefore: retry.sessionIdBefore, retryForceFresh: retry.contextSnapshot?.forceFreshSession ?? false })
      .toEqual({ display: sessionId, sessionId, retrySessionIdBefore: sessionId, retryForceFresh: false });
  }, 90_000);

  // Control: a restore failure after a provider turn ran is not the pre-turn case and keeps base behavior: the
  // run's own opened native session is saved instead of the old one.
  it("still saves the run's own session when the restore failure came after a provider turn", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const heartbeat = restoreFailureService({ issueId, afterTurn: { setNativeSession: true } });
    await db.update(agents).set({ adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, forceFreshSession: true } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    const newSessionId = failed.nativeSessionId;
    const pointer = await pointerFor(issueId);
    expect({ display: pointer?.sessionDisplayId, sessionId: (pointer?.sessionParamsJson as { sessionId?: string } | null)?.sessionId,
      lastRunId: pointer?.lastRunId }).toEqual({ display: newSessionId, sessionId: newSessionId, lastRunId: failed.id });
    expect(newSessionId).not.toBe(sessionId);
  }, 60_000);

  // Control: a person's explicit new conversation still starts fresh even while the kept pointer is preserved.
  it("still starts fresh when a person explicitly asks for a new conversation", async () => {
    const { issueId, sessionId } = await keptTask();
    const heartbeat = noProviderWork();
    const fresh = await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual",
      payload: { issueId }, contextSnapshot: { issueId, taskId: issueId, forceFreshSession: true } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fresh!.id));
    expect(run!.contextSnapshot?.forceFreshSession).toBe(true);
    expect(run!.sessionIdBefore).toBeNull();
    expect(run!.sessionIdBefore).not.toBe(sessionId);
  }, 60_000);

  it("a person's new conversation that fails at restore starts fresh on the real automatic retry", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const heartbeat = restoreFailureService({ issueId });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      requestedByActorType: "user", requestedByActorId: owner, contextSnapshot: { issueId, taskId: issueId,
        forceFreshSession: true } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).toBeNull();
    const retry = await runScheduledRetry(issueId, failed.id);
    expect(retry.sessionIdBefore).toBeNull();
    expect(retry.contextSnapshot?.forceFreshSession).toBe(true);
    expect(retry.contextSnapshot?.wakeReason).toBe("transient_failure_retry");
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).not.toBe(sessionId);
  }, 90_000);

  it("Reset Sessions between the failed run and the real automatic retry starts fresh", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const heartbeat = restoreFailureService({ issueId });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId, forceFreshSession: true } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    await heartbeat.resetRuntimeSession(agentId, { taskKey: issueId });
    expect(await pointerFor(issueId)).toBeNull();
    const retry = await runScheduledRetry(issueId, failed.id);
    expect(retry.sessionIdBefore).toBeNull();
    await expectFreshReason(retry.id);
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).not.toBe(sessionId);
  }, 90_000);

  it("a fresh assignment that fails at restore starts fresh on the real automatic retry", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const heartbeat = restoreFailureService({ issueId });
    await heartbeat.wakeup(agentId, { source: "assignment", triggerDetail: "system", reason: "issue_assigned",
      payload: { issueId }, requestedByActorType: "system", contextSnapshot: { issueId, taskId: issueId,
        wakeReason: "issue_assigned" } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).toBeNull();
    const retry = await runScheduledRetry(issueId, failed.id);
    expect(retry.sessionIdBefore).toBeNull();
    await expectFreshReason(retry.id);
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).not.toBe(sessionId);
  }, 90_000);

  it("an account change that fails at restore starts fresh on the real automatic retry", async () => {
    const { issueId, priorRunId, sessionId } = await keptTask();
    const [secret] = await db.select({ id: companySecrets.id }).from(companySecrets).where(and(
      eq(companySecrets.companyId, companyId), eq(companySecrets.name, `ai-${shared.grantId}`)));
    await secretService(db).rotate(secret!.id, { value: "fixture-replaced" }, { userId: owner });
    const heartbeat = restoreFailureService({ issueId });
    await heartbeat.wakeup(agentId, { source: "on_demand", triggerDetail: "manual", reason: "manual", payload: { issueId },
      contextSnapshot: { issueId, taskId: issueId } });
    await heartbeat.resumeQueuedRuns();
    await heartbeat.drainActiveRunExecutions();
    const failed = await failedRunFor(issueId, priorRunId);
    expect(failed).toMatchObject({ status: "failed", errorCode: RESTORE_FAILED });
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).toBeNull();
    const retry = await runScheduledRetry(issueId, failed.id);
    expect(retry.sessionIdBefore).toBeNull();
    await expectFreshReason(retry.id);
    expect((await pointerFor(issueId))?.sessionDisplayId ?? null).not.toBe(sessionId);
  }, 90_000);
});
