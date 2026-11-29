import { createRequire } from "node:module";
import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { eq, sql } from "drizzle-orm";
import { drizzle } from "drizzle-orm/postgres-js";
import { agents, agentTaskSessions, companies, completionContracts, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults, issueRecoveryActions, type Db } from "@paperclipai/db";
import { CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT,
  CONTROL_PLANE_CONFORMANCE_TERMINAL } from "../../vendor/paperclip-runner/testing.js";
import type { PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { redactRegisteredSecretValues } from "../run-secret-redaction.js";
import { nativeSha256 } from "./canonical.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { PaperclipControlPlanePort, type PaperclipControlPlaneBinding } from "./paperclip-control-plane-port.js";
import { nativeTaskSessionPublicationHandled, publishNativeTaskSessionInTransaction, NATIVE_TASK_SESSION_PUBLICATION_KEY,
  type NativeTaskSessionPublicationContext } from "./native-task-session-publication.js";

import { publishContinuousNativeReply } from "./native-continuous-reply.js";
import { prepareHeartbeatSession, type HeartbeatSessionPreparationInput } from "../heartbeat/session-preparation.js";
import { getAdapterSessionCodec } from "../heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../heartbeat/workspaces.js";

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_NATIVE_PUBLICATION_TEST_DATABASE_URL");
describe("accepted native task session publication", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let db: Db;
  let measured: Db;
  let client: Db["$client"];
  const statements: string[] = [];
  beforeAll(async () => {
    if (!external) temporary = await startRecoveryPostgres("native-publication-");
    const url = external ?? temporary!.connectionString;
    db = createDb(url, { maxConnections: 2 });
    // Test-only wire observer. Production still uses the existing Db/pools.
    const postgres = createRequire(import.meta.resolve("@paperclipai/db"))("postgres") as
      (url: string, options: object) => Db["$client"];
    client = postgres(url, { max: 1, prepare: false, connection: { application_name: "native-publication-observer" },
      debug: (_id: number, query: string) => { statements.push(query); } });
    measured = drizzle(client) as unknown as Db;
  });
  afterAll(async () => {
    await client?.end({ timeout: 1 });
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
  });

  async function fixture(source: "runner" | "control" = "runner", accepted = true) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID();
    const sessionId = randomUUID(), contractId = randomUUID(), runner = randomUUID(), control = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Native pointer", issuePrefix: `P${companyId.slice(0, 7)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Native pointer", adapterType: "codex_local", status: "running" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Native pointer", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Conformance", criteria: [{ id: "objective", requirement: "Complete" }] },
      canonicalSha256: "publication-contract", createdByActorType: "system", createdByActorId: "test" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runner, completionContractId: contractId,
      completionContractSha256: "publication-contract", startedAt: new Date(Date.now() - 2_000), runnerProfileJson: {} });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    const owner = { companyId, issueId, runId, authorityRunId: runId, bootId: "publication-boot", generation: 1, leaseOwner: "publication-owner" };
    await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed",
      controllerBootId: owner.bootId, controllerGeneration: owner.generation, leaseOwner: owner.leaseOwner,
      leaseExpiresAt: new Date(Date.now() + 60_000) });
    const binding: PaperclipControlPlaneBinding = { companyId, agentId, issueId, runId, sessionId,
      completionContractId: contractId, completionContractSha256: "publication-contract", sourceInstanceId: runner,
      controlPlaneSourceInstanceId: control };
    const context: NativeTaskSessionPublicationContext = { taskKey: issueId, adapterType: "codex_local",
      sessionParamsJson: { cwd: "/working", paperclipSessionConfigFingerprint: "prepared-once", opaque: "private-prepared-param" } };
    const snapshot: PersistedNativeSession = { backendKind: "mock", sessionId, identity: { companyId, agentId, issueId, runId, sessionId },
      providerSessionId: "provider-thread", activeTurnId: null, pendingRuntimeRequests: [], goal: null,
      semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL };
    const port = new PaperclipControlPlanePort(measured, binding, { taskSessionPublication: context, taskSessionPublicationOwner: owner });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: snapshot.identity, sourceInstanceId: runner });
    if (accepted) await new PaperclipControlPlanePort(db, binding).completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "publication-turn" });
    await db.insert(agentTaskSessions).values({ companyId, agentId, adapterType: context.adapterType, taskKey: issueId,
      goalSourceId: `${source === "runner" ? runner : control}:${runId}`, goalSourceCursor: 4 });
    const read = async () => {
      const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [session] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, issueId));
      return { run, session };
    };
    return { binding, owner, context, snapshot, port, read };
  }

  it.each(["runner", "control"] as const)("publishes from the exact accepted %s epoch in one checkpoint transaction", async source => {
    const f = await fixture(source); statements.length = 0;
    await f.port.checkpointSession(f.snapshot);
    const queries = [...statements], { run, session } = await f.read();
    expect(session).toMatchObject({ sessionParamsJson: { ...f.context.sessionParamsJson, sessionId: f.binding.sessionId },
      sessionDisplayId: "provider-thread", lastRunId: f.binding.runId });
    expect(nativeTaskSessionPublicationHandled(run.runnerProfileJson, { ...f.binding, ...f.context })).toBe(true);
    expect(queries.filter(query => /^begin\b/i.test(query.trim()))).toHaveLength(1);
    expect(queries.filter(query => /^commit\b/i.test(query.trim()))).toHaveLength(1);
    expect(queries.filter(query => /native_run_results/i.test(query))).toHaveLength(1);
    expect(queries.filter(query => /^select .*from "agent_task_sessions"/i.test(query.trim()))).toHaveLength(1);
    expect(queries.filter(query => /^update "agent_task_sessions"/i.test(query.trim()))).toHaveLength(1);
    expect(queries).toHaveLength(7);
    expect(JSON.stringify(run.runnerProfileJson)).not.toContain("private-prepared-param");
    expect(JSON.stringify({ [NATIVE_TASK_SESSION_PUBLICATION_KEY]: run.runnerProfileJson![NATIVE_TASK_SESSION_PUBLICATION_KEY] }).length).toBeLessThan(4_096);
    expect(redactRegisteredSecretValues(run.runnerProfileJson, [])).not.toHaveProperty(NATIVE_TASK_SESSION_PUBLICATION_KEY);
    expect(nativeTaskSessionPublicationHandled(run.runnerProfileJson, { ...f.binding, ...f.context, companyId: randomUUID() })).toBe(false);
    expect(nativeTaskSessionPublicationHandled(run.runnerProfileJson, { ...f.binding, ...f.context, agentId: randomUUID() })).toBe(false);
    const malformed = structuredClone(run.runnerProfileJson!);
    (malformed[NATIVE_TASK_SESSION_PUBLICATION_KEY] as Record<string, unknown>).resultId = "not-an-id";
    expect(nativeTaskSessionPublicationHandled(malformed, { ...f.binding, ...f.context })).toBe(false);
  });

  it("does not recreate a reset pointer or query task state on repeated terminal maintenance", async () => {
    const f = await fixture(); await f.port.checkpointSession(f.snapshot);
    await db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.binding.issueId)); statements.length = 0;
    await f.port.checkpointSession(f.snapshot);
    const repeated = [...statements];
    expect((await f.read()).session).toBeUndefined();
    expect(repeated.filter(query => /agent_task_sessions|native_run_results/i.test(query))).toHaveLength(0);
    expect(repeated.filter(query => /^begin\b/i.test(query.trim()))).toHaveLength(1);
    expect(repeated.filter(query => /^update /i.test(query.trim()))).toHaveLength(1);
  });

  it("publishes a fresh authorized retry after a different provider session owned the goal epoch", async () => {
    const f = await fixture();
    const priorRunId = randomUUID(), priorSessionId = randomUUID(), priorRunnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId: f.binding.companyId,
      agentId: f.binding.agentId, nativeIssueId: f.binding.issueId, nativeSessionId: priorSessionId,
      runnerInstanceId: priorRunnerId, runtimeMode: "native", status: "failed",
      createdAt: new Date(Date.now() - 10_000), finishedAt: new Date(Date.now() - 5_000) });
    await db.update(agentTaskSessions).set({ lastRunId: priorRunId,
      sessionParamsJson: { sessionId: priorSessionId }, sessionDisplayId: "prior-provider-thread",
      goalSourceId: `${priorRunnerId}:${priorRunId}`, goalSourceCursor: 1_000,
    }).where(eq(agentTaskSessions.taskKey, f.binding.issueId));

    await applyRunnerGoalPrpEvent(db, { ...f.binding, adapterType: f.context.adapterType }, {
      eventType: "session.goal.snapshot", sourceInstanceId: f.binding.sourceInstanceId,
      sourceRunId: f.binding.runId, sourceSeq: 1, payload: { goal: null, workingNow: false },
    });
    await f.port.checkpointSession(f.snapshot);
    const { run, session } = await f.read();
    expect(session).toMatchObject({ lastRunId: f.binding.runId,
      sessionParamsJson: { ...f.context.sessionParamsJson, sessionId: f.binding.sessionId },
      sessionDisplayId: "provider-thread", goalSourceId: `${f.binding.sourceInstanceId}:${f.binding.runId}` });
    expect(run.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
  });

  it.each(["authorized", "missing_epoch", "not_prepared", "newer_pointer", "newer_epoch", "unsettled_epoch", "late_epoch", "newer_execution", "reassigned", "live_predecessor", "late_predecessor", "foreign_predecessor", "foreign_agent_predecessor", "replaced_stub", "same_session"] as const)("configuration-reset baseline: %s", async kind => {
    const f = await fixture();
    const priorRunId = randomUUID(), priorSessionId = kind === "same_session" ? f.binding.sessionId : randomUUID(), priorRunnerId = randomUUID();
    const startedAt = (await f.read()).run.startedAt!;
    const priorIssueId = kind === "foreign_predecessor" ? randomUUID() : f.binding.issueId;
    const priorAgentId = kind === "foreign_agent_predecessor" ? randomUUID() : f.binding.agentId;
    if (priorIssueId !== f.binding.issueId) await db.insert(issues).values({ id: priorIssueId, companyId: f.binding.companyId, title: "Other task" });
    if (priorAgentId !== f.binding.agentId) await db.insert(agents).values({ id: priorAgentId, companyId: f.binding.companyId,
      name: "Other owner", adapterType: f.context.adapterType, status: "running" });
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId: f.binding.companyId,
      agentId: priorAgentId, nativeIssueId: priorIssueId, nativeSessionId: priorSessionId,
      runnerInstanceId: priorRunnerId, runtimeMode: "native", status: "succeeded",
      createdAt: new Date(startedAt.getTime() - 10_000), finishedAt: new Date(startedAt.getTime() - 5_000) });
    const epochRunId = kind === "unsettled_epoch" || kind === "late_epoch" ? randomUUID() : priorRunId;
    if (epochRunId !== priorRunId) await db.insert(heartbeatRuns).values({ id: epochRunId, companyId: f.binding.companyId,
      agentId: f.binding.agentId, nativeIssueId: f.binding.issueId, nativeSessionId: randomUUID(), runtimeMode: "native",
      status: kind === "unsettled_epoch" ? "running" : "succeeded", finishedAt: kind === "late_epoch" ? new Date() : null });
    const goalSourceId = kind === "missing_epoch" ? null : `${priorRunnerId}:${epochRunId}`;
    const oldGoal = { status: "complete", objective: "Completed predecessor goal" };
    await db.update(agentTaskSessions).set({ lastRunId: priorRunId,
      sessionParamsJson: { sessionId: priorSessionId, fingerprint: "old-workspace" },
      sessionDisplayId: "prior-provider-thread", goalSourceId, goalSourceCursor: 1_000,
      goalJson: oldGoal, goalStatus: "complete", goalRevision: 1,
    }).where(eq(agentTaskSessions.taskKey, f.binding.issueId));
    const before = (await f.read()).session;
    const context = { ...f.context, ...(kind === "not_prepared" ? {} : { configFreshnessReset: {
      rowId: before.id, sessionId: priorSessionId, lastRunId: priorRunId, goalSourceId,
    } }) };
    if (kind === "newer_pointer") {
      const newerRunId = randomUUID();
      await db.insert(heartbeatRuns).values({ id: newerRunId, companyId: f.binding.companyId, agentId: f.binding.agentId,
        nativeIssueId: f.binding.issueId, runtimeMode: "native", status: "succeeded", finishedAt: new Date() });
      await db.update(agentTaskSessions).set({ lastRunId: newerRunId }).where(eq(agentTaskSessions.id, before.id));
    }
    if (kind === "newer_epoch") await db.update(agentTaskSessions).set({ goalSourceId: `${randomUUID()}:${randomUUID()}` }).where(eq(agentTaskSessions.id, before.id));
    if (kind === "newer_execution") await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.binding.issueId));
    if (kind === "reassigned") await db.update(issues).set({ assigneeAgentId: null }).where(eq(issues.id, f.binding.issueId));
    if (kind === "live_predecessor") await db.update(heartbeatRuns).set({ status: "running" }).where(eq(heartbeatRuns.id, priorRunId));
    if (kind === "late_predecessor") await db.update(heartbeatRuns).set({ finishedAt: new Date() }).where(eq(heartbeatRuns.id, priorRunId));
    if (kind === "replaced_stub") {
      await db.delete(agentTaskSessions).where(eq(agentTaskSessions.id, before.id));
      await db.insert(agentTaskSessions).values({ companyId: f.binding.companyId, agentId: f.binding.agentId,
        adapterType: f.context.adapterType, taskKey: f.binding.issueId, lastRunId: priorRunId, goalSourceId });
    }
    const port = new PaperclipControlPlanePort(measured, f.binding, { taskSessionPublication: context, taskSessionPublicationOwner: f.owner });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: f.snapshot.identity, sourceInstanceId: f.binding.sourceInstanceId });
    const protectedSession = (await f.read()).session;
    await port.checkpointSession(f.snapshot);
    const { run, session } = await f.read();
    const published = kind === "authorized" || kind === "missing_epoch";
    expect(run.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: published ? "published" : "suppressed_newer" });
    if (published) {
      expect(session).toMatchObject({ lastRunId: f.binding.runId,
        sessionParamsJson: { ...f.context.sessionParamsJson, sessionId: f.binding.sessionId },
        sessionDisplayId: "provider-thread", goalSourceId: `${f.binding.sourceInstanceId}:${f.binding.runId}`,
        goalSourceCursor: null, goalRevision: 1, goalJson: oldGoal });
    } else expect(session).toEqual(protectedSession);
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, priorRunId)))[0].nativeSessionId).toBe(priorSessionId);
  });

  // Never-OK regression from BUGS36-FIX-VERDICT.md, B36-B: publication must
  // not move an unfinished goal into a new session's ordinary projection epoch.
  it.each([
    ["prepared", "active"], ["prepared", "paused"], ["prepared", "absent"], ["prepared", "complete"],
    ["ordinary", "active"], ["ordinary", "paused"], ["ordinary", "absent"], ["ordinary", "complete"],
  ] as const)("goal custody after accepted fresh publication: %s / %s", async (kind, status) => {
    const f = await fixture();
    const priorRunId = randomUUID(), priorSessionId = randomUUID(), priorRunnerId = randomUUID();
    const startedAt = (await f.read()).run.startedAt!;
    const [prior] = await db.insert(heartbeatRuns).values({ id: priorRunId, companyId: f.binding.companyId,
      agentId: f.binding.agentId, nativeIssueId: f.binding.issueId, nativeSessionId: priorSessionId,
      runnerInstanceId: priorRunnerId, runtimeMode: "native", status: "succeeded",
      createdAt: new Date(startedAt.getTime() - 10_000), finishedAt: new Date(startedAt.getTime() - 5_000),
      runnerProfileJson: { retainedTrace: "old goal remains in its own session" } }).returning();
    const oldGoal = status === "absent" ? null : { objective: "Retained predecessor goal", status,
      tokenBudget: null, tokensUsed: 0, elapsedSeconds: 0, iterations: 0, lastReason: null,
      createdAt: null, updatedAt: null, completedAt: null, workingNow: false };
    const [before] = await db.update(agentTaskSessions).set({ lastRunId: priorRunId,
      sessionParamsJson: { sessionId: priorSessionId, fingerprint: "old-workspace" },
      sessionDisplayId: "prior-provider-thread", goalSourceId: `${priorRunnerId}:${priorRunId}`,
      goalSourceCursor: 1_000, goalJson: oldGoal, goalStatus: status === "absent" ? null : status,
      goalDesiredState: status === "active" ? "active" : status === "paused" ? "paused" : null,
      goalRevision: 1,
    }).where(eq(agentTaskSessions.taskKey, f.binding.issueId)).returning();
    const context: NativeTaskSessionPublicationContext = { ...f.context,
      ...(kind === "prepared" ? { configFreshnessReset: { rowId: before.id, sessionId: priorSessionId,
        lastRunId: priorRunId, goalSourceId: before.goalSourceId } } : {}) };
    const port = new PaperclipControlPlanePort(db, f.binding,
      { taskSessionPublication: context, taskSessionPublicationOwner: f.owner });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: f.snapshot.identity,
      sourceInstanceId: f.binding.sourceInstanceId });
    await port.checkpointSession(f.snapshot);
    const published = await f.read();
    const mayReplace = kind === "prepared" && (status === "absent" || status === "complete");
    // Finish the accepted fresh run, then deliver the next ordinary run's
    // empty provider snapshot through the real stock PostgreSQL projector.
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, f.binding.runId));
    const nextRunId = randomUUID(), nextRunnerId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: nextRunId, companyId: f.binding.companyId,
      agentId: f.binding.agentId, nativeIssueId: f.binding.issueId, nativeSessionId: f.binding.sessionId,
      runnerInstanceId: nextRunnerId, runtimeMode: "native", status: "running", startedAt: new Date() });
    await db.update(issues).set({ executionRunId: nextRunId }).where(eq(issues.id, f.binding.issueId));
    await applyRunnerGoalPrpEvent(db, { ...f.binding, adapterType: f.context.adapterType }, {
      eventType: "session.goal.snapshot", sourceInstanceId: nextRunnerId, sourceRunId: nextRunId,
      sourceSeq: 1, payload: { goal: null, workingNow: false },
    });
    const after = (await f.read()).session;
    process.stdout.write(`GOAL-CUSTODY ${JSON.stringify({ kind, status,
      publication: (published.run.runnerProfileJson?.nativeTaskSessionPublication as { outcome: string }).outcome,
      baselineReplaced: after.lastRunId === f.binding.runId, goalBefore: before.goalStatus, goalAfter: after.goalStatus,
      revisionBefore: before.goalRevision, revisionAfter: after.goalRevision })}\n`);
    expect(after).toMatchObject({ goalJson: before.goalJson, goalStatus: before.goalStatus,
      goalRevision: before.goalRevision, goalDesiredState: before.goalDesiredState });
    expect(published.run.runnerProfileJson?.nativeTaskSessionPublication)
      .toMatchObject({ outcome: mayReplace ? "published" : "suppressed_newer" });
    if (mayReplace) expect(published.session).toMatchObject({ lastRunId: f.binding.runId,
      sessionParamsJson: { ...f.context.sessionParamsJson, sessionId: f.binding.sessionId },
      goalSourceId: `${f.binding.sourceInstanceId}:${f.binding.runId}`, goalSourceCursor: null });
    else expect(published.session).toEqual(before);
    if (status === "active" || status === "paused") expect(after).toEqual(before);
    else expect(after).toMatchObject({ goalSourceId: `${nextRunnerId}:${nextRunId}`, goalSourceCursor: 1 });
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, priorRunId)))[0]).toEqual(prior);
  });

  it("isolated recovery starts fresh; two ordinary comments continue its published session", async () => {
    const f = await fixture();
    const runtimeConfig = { provider: "pi_rpc", model: "fixture/model", sessionContinuity: "continuous" };
    const [agent] = await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: runtimeConfig })
      .where(eq(agents.id, f.binding.agentId)).returning();
    const { run } = await f.read();
    const input: HeartbeatSessionPreparationInput = { run, agent,
      task: { context: { wakeReason: "issue_commented" }, issueRef: { id: f.binding.issueId }, issueContext: null,
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(agent.adapterType) },
      config: { runtimeConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
        managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [],
        runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        configuredExecutionWorkspaceMode: "shared_workspace", projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null, executionPolicy: {} as never,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null,
        selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: async () => ({ id: agent.id, changedKeys: [], createdAt: run.createdAt }),
    };
    const original = await prepareHeartbeatSession(db, input);
    const priorRunId = randomUUID(), priorSessionId = randomUUID(), priorRunnerId = randomUUID();
    const [prior] = await db.insert(heartbeatRuns).values({ id: priorRunId, companyId: agent.companyId, agentId: agent.id,
      nativeIssueId: f.binding.issueId, nativeSessionId: priorSessionId, runtimeMode: "native", status: "succeeded",
      createdAt: new Date(run.startedAt!.getTime() - 2_000), finishedAt: new Date(run.startedAt!.getTime() - 1_000),
      runnerProfileJson: { retainedTrace: "unchanged" } }).returning();
    const [history] = await db.insert(issueComments).values({ companyId: agent.companyId, issueId: f.binding.issueId,
      authorAgentId: agent.id, body: "Earlier completed work remains available." }).returning();
    const [saved] = await db.update(agentTaskSessions).set({ adapterType: agent.adapterType, lastRunId: priorRunId,
      goalSourceId: `${priorRunnerId}:${priorRunId}`, sessionParamsJson: attachPaperclipSessionMetadataToSessionParams(
        { sessionId: priorSessionId }, original.configuredModel, original.sessionConfigMetadata),
    }).where(eq(agentTaskSessions.taskKey, f.binding.issueId)).returning();
    const actionId = randomUUID();
    await db.insert(issueRecoveryActions).values({ id: actionId, companyId: agent.companyId, sourceIssueId: f.binding.issueId,
      kind: "active_run_watchdog", status: "resolved", ownerType: "system", returnOwnerAgentId: agent.id,
      cause: "native_continuation_requires_reconciliation", fingerprint: actionId, nextAction: "Continue saved work",
      evidence: { freshContinuation: { isolation: "fresh_isolated_workspace", sourceRunId: priorRunId } } });
    const recoveryContext = { forceFreshSession: true, wakeReason: "issue_recovery_action_restored", freshContinuationIsolation: actionId };
    await db.update(heartbeatRuns).set({ contextSnapshot: recoveryContext }).where(eq(heartbeatRuns.id, run.id));
    const recovery = await prepareHeartbeatSession(db, { ...input,
      task: { ...input.task, context: recoveryContext },
      session: { ...input.session, taskSession: saved, taskSessionDecodedParams: { sessionId: priorSessionId } },
      workspace: { ...input.workspace, requestedExecutionWorkspaceMode: "isolated_workspace",
        effectiveExecutionWorkspaceMode: "isolated_workspace", freshIsolationOverrideApplied: true },
    });
    expect(recovery).toMatchObject({ resetTaskSession: true, taskResumeSessionId: null, previousSessionParams: null,
      sessionConfigFreshness: { changedCategories: ["workspaceConfig"] },
      configFreshnessReset: { rowId: saved.id, sessionId: priorSessionId, lastRunId: priorRunId, goalSourceId: saved.goalSourceId } });
    expect(recovery.sessionConfigMetadata.categoryFingerprints.workspaceConfig)
      .not.toBe(original.sessionConfigMetadata.categoryFingerprints.workspaceConfig);
    // Fresh isolation is a boundary even if the old fingerprint was already isolated.
    const alreadyIsolated = await prepareHeartbeatSession(db, { ...input,
      task: { ...input.task, context: recoveryContext },
      session: { ...input.session, taskSession: { ...saved, sessionParamsJson: attachPaperclipSessionMetadataToSessionParams(
        { sessionId: priorSessionId }, recovery.configuredModel, recovery.sessionConfigMetadata) },
        taskSessionDecodedParams: { sessionId: priorSessionId } },
      workspace: { ...input.workspace, requestedExecutionWorkspaceMode: "isolated_workspace",
        effectiveExecutionWorkspaceMode: "isolated_workspace", freshIsolationOverrideApplied: true },
    });
    expect(alreadyIsolated).toMatchObject({ resetTaskSession: true, taskResumeSessionId: null,
      sessionConfigFreshness: { changedCategories: [] } });
    const publication = { ...f.context, adapterType: agent.adapterType, configFreshnessReset: recovery.configFreshnessReset,
      sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({}, recovery.configuredModel, recovery.sessionConfigMetadata) };
    const recoveryPort = new PaperclipControlPlanePort(db, f.binding,
      { taskSessionPublication: publication, taskSessionPublicationOwner: f.owner });
    await recoveryPort.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: f.snapshot.identity,
      sourceInstanceId: f.binding.sourceInstanceId });
    await recoveryPort.checkpointSession(f.snapshot);
    expect((await f.read()).run.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, run.id));

    const turns: unknown[] = [{ runId: run.id, reset: recovery.resetTaskSession, resume: recovery.taskResumeSessionId }];
    for (let comment = 1; comment <= 2; comment++) {
      const runId = randomUUID(), runnerId = randomUUID();
      const [nextRun] = await db.insert(heartbeatRuns).values({ id: runId, companyId: agent.companyId, agentId: agent.id,
        nativeIssueId: f.binding.issueId, nativeSessionId: f.binding.sessionId, runtimeMode: "native", status: "running",
        runnerInstanceId: runnerId, startedAt: new Date(), completionContractId: f.binding.completionContractId,
        completionContractSha256: f.binding.completionContractSha256, runnerProfileJson: {} }).returning();
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.binding.issueId));
      const [current] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, saved.id));
      const prepared = await prepareHeartbeatSession(db, { ...input, run: nextRun,
        session: { ...input.session, taskSession: current, taskSessionDecodedParams: { sessionId: f.binding.sessionId } } });
      expect(prepared).toMatchObject({ resetTaskSession: false, taskResumeSessionId: f.binding.sessionId,
        previousSessionParams: { sessionId: f.binding.sessionId }, sessionConfigFreshness: { changedCategories: [] } });
      expect(current.sessionDisplayId).toBe(f.snapshot.providerSessionId);
      const binding = { ...f.binding, runId, sourceInstanceId: runnerId };
      const owner = { ...f.owner, runId, authorityRunId: runId };
      await db.insert(nativeRunFinalizations).values({ runId, companyId: agent.companyId, issueId: f.binding.issueId,
        phase: "observed", controllerBootId: owner.bootId, controllerGeneration: owner.generation,
        leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const port = new PaperclipControlPlanePort(db, binding, { taskSessionPublicationOwner: owner,
        taskSessionPublication: { ...publication, configFreshnessReset: undefined,
          sessionParamsJson: attachPaperclipSessionMetadataToSessionParams({}, prepared.configuredModel, prepared.sessionConfigMetadata) } });
      const snapshot = { ...f.snapshot, identity: { ...f.snapshot.identity, runId } };
      await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: snapshot.identity, sourceInstanceId: runnerId });
      // The ordinary goal-less turn advances its epoch through the existing PRP path.
      await applyRunnerGoalPrpEvent(db, { ...binding, adapterType: agent.adapterType }, {
        eventType: "session.goal.snapshot", sourceInstanceId: runnerId, sourceRunId: runId, sourceSeq: 1,
        payload: { goal: null, workingNow: false } });
      await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL,
        turnId: `ordinary-comment-${comment}` });
      await port.checkpointSession(snapshot);
      const [published] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.id, saved.id));
      const [finished] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(finished.runnerProfileJson?.nativeTaskSessionPublication).toMatchObject({ outcome: "published" });
      expect(published).toMatchObject({ lastRunId: runId, sessionDisplayId: f.snapshot.providerSessionId,
        sessionParamsJson: { sessionId: f.binding.sessionId }, goalJson: saved.goalJson });
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      turns.push({ runId, reset: prepared.resetTaskSession, resume: prepared.taskResumeSessionId,
        providerSessionId: published.sessionDisplayId });
    }
    expect((await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, priorRunId)))[0]).toEqual(prior);
    expect((await db.select().from(issueComments).where(eq(issueComments.id, history.id)))[0]).toEqual(history);
    process.stdout.write(`ISOLATED-RECOVERY-CONTINUITY ${JSON.stringify({ priorSessionId, freshSessionId: f.binding.sessionId, turns })}\n`);
  });

  it("persists a pre-acceptance terminal observation and publishes only at the existing accepted checkpoint", async () => {
    const f = await fixture("runner", false);
    // Driver event/startup checkpoints can expose a semantic terminal observation
    // before the runtime calls completeRun. That observation is not acceptance.
    await f.port.checkpointSession(f.snapshot);
    const observed = await f.read();
    expect(observed.run.runnerProfileJson?.sessionCheckpoint).toMatchObject({ semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT });
    expect(observed.run.runnerProfileJson).not.toHaveProperty(NATIVE_TASK_SESSION_PUBLICATION_KEY);
    expect(observed.session?.sessionParamsJson).toBeNull();
    expect(nativeTaskSessionPublicationHandled(observed.run.runnerProfileJson, { ...f.binding, ...f.context })).toBe(false);
    await f.port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "publication-turn" });
    expect((await f.read()).session?.sessionParamsJson).toBeNull();
    await f.port.checkpointSession(f.snapshot);
    const completed = await f.read();
    expect(completed.session?.lastRunId).toBe(f.binding.runId);
    expect(nativeTaskSessionPublicationHandled(completed.run.runnerProfileJson, { ...f.binding, ...f.context })).toBe(true);
  });

  it("does not hold the issue parent lock while a result replay waits for the status coordinator", async () => {
    const f = await fixture();
    let committed = 0;
    const port = new PaperclipControlPlanePort(db, f.binding, { nativeRecovery: { owner: f.owner,
      compatibility: { configDigest: nativeSha256("config"), processConfigDigest: null } },
      onResultCommitted: async () => { committed++; } });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: f.snapshot.identity, sourceInstanceId: f.binding.sourceInstanceId });
    let replay: Promise<unknown> | undefined;
    let statusLockError: unknown = null;
    try {
      await db.transaction(async tx => {
        // This is commitNativeStatusDecision's actual lock prefix. Hold its
        // coordinator first, then overlap an identical remote result replay.
        await tx.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, f.binding.runId)).for("update");
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        replay = port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
          terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "publication-turn" }).then(() => null, error => error);
        let waiting = false;
        for (let attempt = 0; attempt < 100; attempt++) {
          const [state] = await measured.execute(sql`select exists (
            select 1 from pg_stat_activity where ${backend.pid} = any(pg_blocking_pids(pid))) as waiting`);
          if (state.waiting) { waiting = true; break; }
          await new Promise(resolve => setTimeout(resolve, 10));
        }
        expect(waiting).toBe(true);
        // A bounded test-local timeout reports the inverse-order cycle without
        // relying on which transaction PostgreSQL chooses as deadlock victim.
        await tx.execute(sql`set local lock_timeout = '500ms'`);
        await tx.select().from(issues).where(eq(issues.id, f.binding.issueId)).for("update");
      });
    } catch (error) { statusLockError = error; }
    const replayError = await replay;
    expect(statusLockError).toBeNull();
    expect(replayError).toBeNull();
    expect(committed).toBe(0);
    expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.runId, f.binding.runId))).toHaveLength(1);
    await db.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, f.binding.runId));
    await expect(port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT,
      terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "publication-turn" })).rejects.toThrow("checkpoint_owner_lost");
  });

  it.each(["missing", "foreign_epoch", "newer_pointer", "newer_execution", "generation_reset", "stop"])("fences %s and records a handled suppression", async kind => {
    const f = await fixture();
    if (kind === "missing") await db.delete(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.binding.issueId));
    if (kind === "foreign_epoch") await db.update(agentTaskSessions).set({ goalSourceId: `${randomUUID()}:${f.binding.runId}` }).where(eq(agentTaskSessions.taskKey, f.binding.issueId));
    if (kind === "newer_pointer" || kind === "newer_execution") {
      const newer = randomUUID();
      await db.insert(heartbeatRuns).values({ id: newer, companyId: f.binding.companyId, agentId: f.binding.agentId,
        status: "running", issueId: f.binding.issueId, startedAt: new Date() });
      if (kind === "newer_pointer") await db.update(agentTaskSessions).set({ lastRunId: newer, sessionParamsJson: { sessionId: "newer" } }).where(eq(agentTaskSessions.taskKey, f.binding.issueId));
      else await db.update(issues).set({ executionRunId: newer }).where(eq(issues.id, f.binding.issueId));
    }
    if (kind === "generation_reset") await db.update(issues).set({ conversationAgentId: f.binding.agentId,
      conversationUserId: "publication-test-user", conversationState: "active", conversationSessionGeneration: 2 }).where(eq(issues.id, f.binding.issueId));
    if (kind === "stop") await db.update(heartbeatRuns).set({ status: "cancelled" }).where(eq(heartbeatRuns.id, f.binding.runId));
    await f.port.checkpointSession(f.snapshot);
    const { run, session } = await f.read();
    expect(nativeTaskSessionPublicationHandled(run.runnerProfileJson, { ...f.binding, ...f.context })).toBe(true);
    expect(session?.sessionParamsJson?.sessionId).not.toBe(f.binding.sessionId);
  });

  it("keeps unsupported task keys and missing remote recovery headers outside handled publication", async () => {
    const f = await fixture();
    const context = { ...f.context, taskKey: "custom-task" };
    const port = new PaperclipControlPlanePort(measured, f.binding, { taskSessionPublication: context, taskSessionPublicationOwner: f.owner });
    await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: f.snapshot.identity, sourceInstanceId: f.binding.sourceInstanceId });
    await port.checkpointSession(f.snapshot);
    const { run, session } = await f.read();
    expect(session?.sessionParamsJson).toBeNull();
    expect(nativeTaskSessionPublicationHandled(run.runnerProfileJson, { ...f.binding, ...context })).toBe(false);
    const remote = await fixture();
    const remotePort = new PaperclipControlPlanePort(measured, remote.binding, { taskSessionPublication: remote.context,
      taskSessionPublicationOwner: remote.owner, nativeRecovery: { owner: remote.owner,
        compatibility: { configDigest: nativeSha256("config"), processConfigDigest: null } } });
    await remotePort.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity: remote.snapshot.identity, sourceInstanceId: remote.binding.sourceInstanceId });
    await remotePort.checkpointSession(remote.snapshot);
    expect((await remote.read()).session?.sessionParamsJson).toBeNull();
    expect(nativeTaskSessionPublicationHandled((await remote.read()).run.runnerProfileJson, { ...remote.binding, ...remote.context })).toBe(false);
  });

  it("rejects stale owners and a different accepted result without partially publishing", async () => {
    const stale = await fixture();
    await db.update(nativeRunFinalizations).set({ controllerGeneration: 2 }).where(eq(nativeRunFinalizations.runId, stale.binding.runId));
    await expect(stale.port.checkpointSession(stale.snapshot)).rejects.toThrow("checkpoint_owner_lost");
    expect((await stale.read()).session?.sessionParamsJson).toBeNull();
    const wrong = await fixture();
    await expect(wrong.port.checkpointSession({ ...wrong.snapshot, semanticResult: { ...CONTROL_PLANE_CONFORMANCE_RESULT, summary: "different" } })).rejects.toThrow("publication_result_mismatch");
    expect((await wrong.read()).session?.sessionParamsJson).toBeNull();
    const foreign = await fixture();
    const foreignResult = await fixture();
    const [otherCoordinator] = await db.select({ resultId: nativeRunFinalizations.resultId }).from(nativeRunFinalizations)
      .where(eq(nativeRunFinalizations.runId, foreignResult.binding.runId));
    await expect(db.update(nativeRunFinalizations).set({ resultId: otherCoordinator.resultId })
      .where(eq(nativeRunFinalizations.runId, foreign.binding.runId)))
      .rejects.toMatchObject({ cause: { constraint_name: "native_run_finalizations_result_owner_fk" } });
    expect((await foreign.read()).session?.sessionParamsJson).toBeNull();
    await db.update(nativeRunFinalizations).set({ resultId: null }).where(eq(nativeRunFinalizations.runId, foreign.binding.runId));
    // The CP defers preacceptance snapshots, while the publication helper itself
    // still requires accepted-result authority if called directly.
    await expect(publishNativeTaskSessionInTransaction({} as never, { binding: foreign.binding,
      context: foreign.context, snapshot: foreign.snapshot, run: (await foreign.read()).run,
      issue: null, resultId: null })).rejects.toThrow("publication_result_missing");
  });

  it("adds no publication SQL for nonterminal or goal snapshots", async () => {
    const f = await fixture(); statements.length = 0;
    await f.port.checkpointSession({ ...f.snapshot, semanticResult: null, terminal: null });
    expect(statements.some(query => /agent_task_sessions|native_run_results|publication_issue/i.test(query))).toBe(false);
    statements.length = 0;
    await f.port.checkpointSession({ ...f.snapshot, goal: {} as NonNullable<PersistedNativeSession["goal"]> });
    expect(statements.some(query => /agent_task_sessions|native_run_results|publication_issue/i.test(query))).toBe(false);
    expect((await f.read()).session?.sessionParamsJson).toBeNull();
  });

  it.each(["completed_predecessor", "expired_accepted_lease"])("preserves legitimate %s maintenance", async kind => {
    const f = await fixture();
    if (kind === "completed_predecessor") {
      const prior = randomUUID();
      await db.insert(heartbeatRuns).values({ id: prior, companyId: f.binding.companyId, agentId: f.binding.agentId,
        issueId: f.binding.issueId, status: "succeeded", finishedAt: new Date(Date.now() - 5_000) });
      await db.update(agentTaskSessions).set({ lastRunId: prior, sessionParamsJson: { sessionId: "prior" } })
        .where(eq(agentTaskSessions.taskKey, f.binding.issueId));
    } else {
      await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() - 1_000) })
        .where(eq(nativeRunFinalizations.runId, f.binding.runId));
    }
    await f.port.checkpointSession(f.snapshot);
    expect((await f.read()).session?.lastRunId).toBe(f.binding.runId);
  });

  it.each(["task-session publication", "continuous-reply publication"] as const)(
    "does not block completeRun's issue KEY SHARE during %s", async publication => {
      const f = await fixture(); let release!: () => void; let locked!: () => void;
      if (publication === "continuous-reply publication") {
        await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } })
          .where(eq(agents.id, f.binding.agentId));
      }
      const ready = new Promise<void>(resolve => { locked = resolve; });
      const hold = new Promise<void>(resolve => { release = resolve; });
      const continuous = publication === "continuous-reply publication";
      const blocker = db.transaction(async tx => {
        await tx.execute(sql`set local lock_timeout = '1s'`);
        if (continuous) {
          // The event writer owns RUN before its ISSUE foreign-key check.
          await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.binding.runId)).for("no key update");
          locked(); await hold;
          await tx.select().from(issues).where(eq(issues.id, f.binding.issueId)).for("key share");
        } else {
          await tx.select().from(issues).where(eq(issues.id, f.binding.issueId)).for("key share"); locked(); await hold;
        }
      });
      void blocker.catch(() => undefined);
      let reply: ReturnType<typeof publishContinuousNativeReply> | undefined;
      try {
        await Promise.race([ready, blocker]);
        await measured.execute(sql`set lock_timeout = '5s'`);
        if (publication === "task-session publication") {
          await f.port.checkpointSession(f.snapshot);
          expect((await f.read()).session?.lastRunId).toBe(f.binding.runId);
        } else {
          reply = publishContinuousNativeReply({ db: measured, cursor: 1, recoverTerminal: true,
            execution: { binding: f.binding, provider: { kind: "pi_rpc" } },
            event: { eventType: "item.completed", runId: f.binding.runId, normalizedSessionId: f.binding.sessionId,
              sourceEventId: "lock-order-final", itemId: "lock-order-final", turnId: "lock-order-turn",
              payload: { kind: "agentMessage", channel: "final", providerPhase: "final", text: "Reply published without blocking the run writer." } },
          });
          void reply.catch(() => undefined);
          // Publication must own ISSUE and be waiting for RUN before the
          // writer checks ISSUE; reversing either order misses the deadlock.
          await expect.poll(async () => (await db.execute(sql`select 1 from pg_stat_activity
            where application_name = 'native-publication-observer' and wait_event_type = 'Lock'`)).length,
            { timeout: 3_000 }).toBe(1);
          // pg_stat_activity truncates the full run projection, so inspect the
          // wire observer rather than matching its truncated query text.
          expect(statements.at(-1)).toMatch(/from "heartbeat_runs".*for update/);
          release();
          await blocker;
          expect(await reply).toBe(true);
          expect(await db.select({ body: issueComments.body }).from(issueComments)
            .where(eq(issueComments.issueId, f.binding.issueId)))
            .toEqual([{ body: "Reply published without blocking the run writer." }]);
        }
      } finally {
        release();
        await Promise.allSettled([blocker, ...(reply ? [reply] : [])]);
        await measured.execute(sql`set lock_timeout = '0'`);
      }
    },
  );

  it("rechecks the owner clock and issue authority after an issue lock wait", async () => {
    const f = await fixture(); let release!: () => void; let locked!: () => void;
    await db.update(nativeRunFinalizations).set({ leaseExpiresAt: new Date(Date.now() + 500) }).where(eq(nativeRunFinalizations.runId, f.binding.runId));
    const ready = new Promise<void>(resolve => { locked = resolve; });
    const hold = new Promise<void>(resolve => { release = resolve; });
    const newer = randomUUID();
    await db.insert(heartbeatRuns).values({ id: newer, companyId: f.binding.companyId, agentId: f.binding.agentId,
      issueId: f.binding.issueId, status: "running", startedAt: new Date() });
    const blocker = db.transaction(async tx => {
      await tx.select().from(issues).where(eq(issues.id, f.binding.issueId)).for("no key update");
      await tx.update(issues).set({ executionRunId: newer }).where(eq(issues.id, f.binding.issueId));
      locked(); await hold;
    });
    await ready;
    const publication = f.port.checkpointSession(f.snapshot);
    const rejected = expect(publication).rejects.toThrow("checkpoint_owner_lost");
    try {
      let waiting = false;
      for (let attempt = 0; attempt < 100; attempt++) {
        const rows = await db.execute(sql`select 1 from pg_stat_activity where application_name = 'native-publication-observer'
          and wait_event_type = 'Lock' and query like '%publication_issue%'`);
        if (rows.length) { waiting = true; break; }
        await new Promise(resolve => setTimeout(resolve, 10));
      }
      expect(waiting).toBe(true);
      await new Promise(resolve => setTimeout(resolve, 600));
    } finally { release(); await blocker; }
    await rejected;
    expect((await f.read()).session?.sessionParamsJson).toBeNull();
  });

  it("rolls back the pointer if combined private metadata exceeds its existing bound", async () => {
    const f = await fixture();
    await db.update(heartbeatRuns).set({ runnerProfileJson: { nativeControllerRecovery: { padding: "x".repeat(4_096) } } }).where(eq(heartbeatRuns.id, f.binding.runId));
    await expect(f.port.checkpointSession(f.snapshot)).rejects.toThrow("publication_metadata_too_large");
    const { run, session } = await f.read();
    expect(session?.sessionParamsJson).toBeNull();
    expect(run.runnerProfileJson).not.toHaveProperty(NATIVE_TASK_SESSION_PUBLICATION_KEY);
  });
});
