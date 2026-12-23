// A config change is taken over once: the next unchanged turn compares with the changed run, not with the original again.
// The agent's own settings keep the conversation. The task's own agent settings still start one new session, not one per comment
// (its model and thinking level don't: Pi takes those over in the saved conversation).
// Exercise preparation, event projection, checkpoint publication and selection. No provider is started.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, completionContracts, createDb, heartbeatRuns, issueRelations, issues, nativeRunFinalizations, statusDecisions,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import {
  CONTROL_PLANE_CONFORMANCE_OPEN, CONTROL_PLANE_CONFORMANCE_RESULT, CONTROL_PLANE_CONFORMANCE_TERMINAL,
} from "../../vendor/paperclip-runner/testing.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams, readConfigFingerprintFromSessionParams } from "../heartbeat/workspaces.js";
import { applyRunnerGoalPrpEvent } from "../runner-goals.js";
import { finalizeNativeRun } from "./native-run-finalizer.js";
import { findNativeSessionResumeRun } from "./native-session-resume.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

describe("the task session after a blocked comment turn", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("blocked-fingerprint-", { localOnly: true });
    db = createDb(temporary.connectionString);
  });
  afterAll(async () => { await db?.$client.end(); await temporary?.cleanup(); });

  it.each([
    ["the kept session after a change of the agent's settings", false],
    ["the new session after a change of the task's own agent settings", true],
  ])("reuses %s when the next blocked comment turn computes the same fingerprint", async (_session, taskSettings) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), blockerId = randomUUID();
    const task = { companyId, agentId, issueId }, adapterType = "paperclip_runner";
    await db.insert(companies).values({ id: companyId, name: "Session", issuePrefix: `S${companyId.slice(0, 7)}` });
    const [agent] = await db.insert(agents).values({ companyId, id: agentId, name: "Worker", adapterType,
      adapterConfig: { provider: "pi_rpc" }, status: "running" }).returning();
    await db.insert(issues).values([{ companyId, id: issueId, title: "Continue", status: "blocked", assigneeAgentId: agentId },
      { companyId, id: blockerId, title: "Dependency", status: "todo", assigneeAgentId: agentId }]);
    await db.insert(issueRelations).values({ companyId, issueId: blockerId, relatedIssueId: issueId, type: "blocks" });
    const state = createHeartbeatRunState(db);
    const session = () => state.getTaskSession(companyId, agentId, adapterType, issueId);
    const contract = { completionContractId: randomUUID(), completionContractSha256: randomUUID() };
    await db.insert(completionContracts).values({ companyId, issueId, id: contract.completionContractId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "standalone-v1", risk: "standard",
      completionAuthority: "server_arbiter", incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: { revision: "standalone-v1", objective: "Continue", criteria: [{ id: "objective", requirement: "Continue" }] },
      canonicalSha256: contract.completionContractSha256, createdByActorType: "system", createdByActorId: "test" });
    const secretId = randomUUID(), bindingId = randomUUID(), oldVersion = randomUUID(), newVersion = randomUUID();

    async function turn(updated: boolean) {
      const runId = randomUUID(), runner = randomUUID(), context = { issueId, wakeReason: "issue_commented",
        wakeCommentId: randomUUID(), dependencyBlockedInteraction: true, unresolvedBlockerIssueIds: [blockerId],
        skillVersions: { report: updated ? newVersion : oldVersion } };
      const [run] = await db.insert(heartbeatRuns).values({ ...task, ...contract, id: runId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, startedAt: new Date(), runnerInstanceId: runner, runnerProfileJson: {}, contextSnapshot: context }).returning();
      await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
      const taskSession = await session();
      const skills = [{ key: "report", runtimeName: "report", versionId: context.skillVersions.report }];
      const prepared = await prepareHeartbeatSession(db, {
        run: run!, agent: agent!, task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null,
          workspaceProjectContext: null, wakeCommentId: context.wakeCommentId, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
        session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null, explicitResumeSessionParams: null,
          explicitResumeSessionDisplayId: null, sessionCodec: getAdapterSessionCodec(adapterType) },
        config: { runtimeConfig: { ...agent!.adapterConfig, paperclipRuntimeSkills: skills },
          agentIdentity: undefined, issueAssigneeOverrides: updated && taskSettings ? { adapterConfig: { timeoutSec: 3_600 } } : null, originalAiIssueOverrides: null, managedAiRuntime: undefined,
          aiBinding: undefined, requestedAiBinding: undefined, routineEnvContext: { env: null }, runtimeSkillEntries: skills,
          secretManifest: [{ configPath: "env.TEST", envKey: "TEST", secretId, bindingId, version: updated ? 2 : 1, outcome: "success" }] },
        workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
          projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
          requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
        environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
        getLatestAgentConfigRevision: state.getLatestAgentConfigRevision,
      });
      const sessionId = prepared.taskResumeSessionId ?? randomUUID();
      const resume = prepared.taskResumeSessionId ? await findNativeSessionResumeRun(db, { ...task, normalizedSessionId: sessionId, beforeCreatedAt: run!.createdAt }) : null;
      const current = attachPaperclipSessionMetadataToSessionParams({}, prepared.configuredModel, prepared.sessionConfigMetadata);
      await db.update(heartbeatRuns).set({ nativeSessionId: sessionId }).where(eq(heartbeatRuns.id, runId));
      const identity = { ...task, runId, sessionId };
      const owner = { ...task, runId, authorityRunId: runId, bootId: randomUUID(), generation: 1, leaseOwner: randomUUID() };
      await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed", controllerBootId: owner.bootId,
        controllerGeneration: 1, leaseOwner: owner.leaseOwner, leaseExpiresAt: new Date(Date.now() + 60_000) });
      const binding = { ...identity, ...contract, sourceInstanceId: runner, controlPlaneSourceInstanceId: randomUUID() };
      const observe = async (event: PrpEvent) => { await applyRunnerGoalPrpEvent(db, { ...task, adapterType }, {
        eventType: event.eventType, sourceRunId: runId, sourceInstanceId: runner, sourceSeq: event.sourceSeq, payload: event.payload }); };
      const port = new PaperclipControlPlanePort(db, binding, { taskSessionPublicationOwner: owner,
        taskSessionPublication: { adapterType, taskKey: issueId, sessionParamsJson: current }, onCommittedEvent: observe, onDuplicateEvent: observe });
      await port.openRun({ ...CONTROL_PLANE_CONFORMANCE_OPEN, identity, sourceInstanceId: runner });
      const append = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>) =>
        port.appendEvent({ schema: "paperclip.prp.event.v2", schemaVersion: 2, sourceEventId: `${runner}:${sourceSeq}`,
          sourceInstanceId: runner, sourceSeq, sourceKind: "runner", runId, normalizedSessionId: sessionId,
          turnId: "turn", eventType, priority: 0, emittedAt: new Date().toISOString(), payload });
      await append(1, "session.goal.snapshot", { goal: null });
      await append(2, "turn.started", {});
      await append(3, "turn.completed", { status: "completed" });
      await port.completeRun({ result: CONTROL_PLANE_CONFORMANCE_RESULT, terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL, turnId: "turn" });
      await port.checkpointSession({ backendKind: "mock", identity, sessionId, providerSessionId: `provider-${sessionId}`,
        activeTurnId: null, pendingRuntimeRequests: [], goal: null, semanticResult: CONTROL_PLANE_CONFORMANCE_RESULT,
        terminal: CONTROL_PLANE_CONFORMANCE_TERMINAL });
      await db.update(nativeRunFinalizations).set({ leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
      await finalizeNativeRun({ db, runId, workspaceFinalizeStatus: "succeeded", projectRunStatus: true });
      const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      expect(after!.status).toBe("succeeded");
      const [decision] = await db.select().from(statusDecisions).where(eq(statusDecisions.runId, runId));
      expect(decision).toMatchObject({ fromStatus: "blocked", toStatus: "blocked", reasonCode: "durable_dependency_blocker_bound" });
      return { runId, sessionId, resumeId: resume?.id, selected: prepared.taskSessionForRun?.lastRunId,
        freshness: prepared.sessionConfigFreshness, metadata: prepared.sessionConfigMetadata };
    }

    const original = await turn(false);
    const changed = await turn(true);
    const saved = readConfigFingerprintFromSessionParams((await session())?.sessionParamsJson);
    const same = await turn(true);
    const categories = ["adapterConfig", "secrets", "runtimeSkills", ...(taskSettings ? ["issueOverrides"] : [])];
    expect([...changed.freshness.changedCategories].sort()).toEqual(categories.sort());
    expect(changed.sessionId === original.sessionId).toBe(!taskSettings);
    expect(same.freshness.nextFingerprint).toBe(changed.freshness.nextFingerprint);
    // If publication refused the fresh turn's goal source, preparation compares against the original again.
    expect(same.selected).toBe(changed.runId);
    expect(same.resumeId).toBe(changed.runId);
    expect(same.sessionId).toBe(changed.sessionId);
    expect(saved?.fingerprint).toBe(changed.freshness.nextFingerprint);
    expect(saved?.categoryFingerprints).toEqual(changed.metadata.categoryFingerprints);
  });
});
