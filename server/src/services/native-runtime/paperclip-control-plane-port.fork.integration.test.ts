import { issueService } from "../issues.js";
import * as issueCommentWrites from "../issue-comment-writes.js";
import { resolveExternalTestDatabaseUrl } from "../../__tests__/helpers/external-test-database.js";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { and, asc, eq, sql } from "drizzle-orm";
import { randomUUID } from "node:crypto";
import { mkdtemp, rm } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { activityLog, agentTaskSessions, agentWakeupRequests, agents, assets, authUsers, companies, companyMemberships, completionContracts, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issueRelations, issueThreadInteractions, issueWorkProducts, issues, nativeRunFinalizations, nativeRunResults, statusDecisionEffects, statusDecisions, workAssessments } from "@paperclipai/db";
import { type PrpEvent } from "../../vendor/paperclip-runner/index.js";
import { CONTROL_PLANE_CONFORMANCE_OPEN } from "../../vendor/paperclip-runner/testing.js";
import { startRecoveryPostgres } from "../../__tests__/helpers/recovery-postgres.js";
import { PaperclipControlPlanePort } from "./paperclip-control-plane-port.js";

// Fork-only cases moved out of paperclip-control-plane-port.test.ts, which stays byte-equal to upstream
// paperclipai/paperclip. Setup and helpers are copied from that file.

const external = resolveExternalTestDatabaseUrl("PAPERCLIP_CONTROL_PLANE_TEST_DATABASE_URL");

describe("PaperclipControlPlanePort conformance", () => {
  let temporary: Awaited<ReturnType<typeof startRecoveryPostgres>> | null = null;
  let outputStorageRoot: string;
  let db: ReturnType<typeof createDb>;
  const contractId = "00000000-0000-4000-8000-000000000004";
  const contractSha = "phase6-conformance-contract";
  const taskIssueId = "00000000-0000-4000-8000-000000000008";
  const taskContractId = "00000000-0000-4000-8000-000000000009";
  const taskRunId = "00000000-0000-4000-8000-000000000010";
  const taskSessionId = "00000000-0000-4000-8000-000000000018";
  const taskWorkProductId = "00000000-0000-4000-8000-000000000017";
  const workspaceFailureIssueId = "00000000-0000-4000-8000-000000000011";
  const workspaceFailureContractId = "00000000-0000-4000-8000-000000000012";
  const workspaceFailureRunId = "00000000-0000-4000-8000-000000000013";
  const governanceIssueId = "00000000-0000-4000-8000-000000000014";
  const governanceContractId = "00000000-0000-4000-8000-000000000015";
  const governanceRunId = "00000000-0000-4000-8000-000000000016";
  const conformanceRunnerId = "00000000-0000-4000-8000-000000000005";
  const taskRunnerId = "00000000-0000-4000-8000-000000000019";
  const workspaceFailureRunnerId = "00000000-0000-4000-8000-000000000020";
  const governanceRunnerId = "00000000-0000-4000-8000-000000000021";

  beforeAll(async () => {
    outputStorageRoot = await mkdtemp(join(tmpdir(), "paperclip-native-port-output-"));
    if (external) db = createDb(external);
    else {
      temporary = await startRecoveryPostgres("paperclip-native-port-");
      db = createDb(temporary.connectionString);
    }
    const identity = CONTROL_PLANE_CONFORMANCE_OPEN.identity;
    await db.insert(companies).values({ id: identity.companyId, name: "Phase 6", issuePrefix: "P6C" });
    await db.insert(agents).values({
      id: identity.agentId,
      companyId: identity.companyId,
      name: "Native conformance",
      adapterType: "codex_local",
      status: "running",
    });
    await db.insert(issues).values({
      id: identity.issueId,
      companyId: identity.companyId,
      title: "Native conformance",
      status: "in_progress",
      assigneeAgentId: identity.agentId,
      workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: contractId,
      companyId: identity.companyId,
      issueId: identity.issueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "phase6-v1",
        objective: "Conformance",
        criteria: [{ id: "objective", requirement: "Complete conformance" }],
      },
      canonicalSha256: contractSha,
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: identity.runId,
      companyId: identity.companyId,
      agentId: identity.agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: identity.issueId,
      nativeSessionId: identity.sessionId,
      runnerInstanceId: conformanceRunnerId,
      completionContractId: contractId,
      completionContractSha256: contractSha,
      contextSnapshot: { issueId: identity.issueId },
    });
    await db.insert(issues).values({
      id: taskIssueId,
      companyId: identity.companyId,
      title: "Complete one native task",
      status: "in_progress",
      assigneeAgentId: identity.agentId,
      workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: taskContractId,
      companyId: identity.companyId,
      issueId: taskIssueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "phase6-v1",
        objective: "Complete one native task",
        criteria: [{ id: "objective", requirement: "Complete the task" }],
      },
      canonicalSha256: "phase6-task-contract",
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: taskRunId,
      companyId: identity.companyId,
      agentId: identity.agentId,
      status: "running",
      runtimeMode: "native",
      runtimeModeResolverVersion: "phase6-v1",
      runtimeModeReason: "eligible_opt_in",
      nativeIssueId: taskIssueId,
      nativeSessionId: taskSessionId,
      runnerInstanceId: taskRunnerId,
      completionContractId: taskContractId,
      completionContractSha256: "phase6-task-contract",
      contextSnapshot: { issueId: taskIssueId },
    });
    await db.insert(issueWorkProducts).values({
      id: taskWorkProductId,
      companyId: identity.companyId,
      issueId: taskIssueId,
      type: "artifact",
      provider: "paperclip",
      title: "Verified native task result",
      status: "ready_for_review",
      reviewState: "approved",
      createdByRunId: taskRunId,
    });
    await db.insert(issues).values({
      id: workspaceFailureIssueId,
      companyId: identity.companyId,
      title: "Preserve status after workspace failure",
      status: "in_progress",
      assigneeAgentId: identity.agentId,
      workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: workspaceFailureContractId,
      companyId: identity.companyId,
      issueId: workspaceFailureIssueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "phase6-v1",
        objective: "Preserve status after workspace failure",
        criteria: [{ id: "objective", requirement: "Preserve the result" }],
      },
      canonicalSha256: "phase6-workspace-failure-contract",
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: workspaceFailureRunId,
      companyId: identity.companyId,
      agentId: identity.agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: workspaceFailureIssueId,
      nativeSessionId: identity.sessionId,
      runnerInstanceId: workspaceFailureRunnerId,
      completionContractId: workspaceFailureContractId,
      completionContractSha256: "phase6-workspace-failure-contract",
      contextSnapshot: { issueId: workspaceFailureIssueId },
    });
    await db.insert(issues).values({
      id: governanceIssueId,
      companyId: identity.companyId,
      title: "Respect pending governance",
      status: "in_review",
      workMode: "standard",
    });
    await db.insert(completionContracts).values({
      id: governanceContractId,
      companyId: identity.companyId,
      issueId: governanceIssueId,
      revision: 1,
      schemaVersion: "paperclip.completion-contract.v1",
      policyVersion: "phase6-v1",
      risk: "standard",
      completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal",
      contractJson: {
        revision: "phase6-v1",
        objective: "Respect pending governance",
        criteria: [{ id: "objective", requirement: "Respect pending governance" }],
      },
      canonicalSha256: "phase6-governance-contract",
      createdByActorType: "system",
      createdByActorId: "test",
    });
    await db.insert(heartbeatRuns).values({
      id: governanceRunId,
      companyId: identity.companyId,
      agentId: identity.agentId,
      status: "running",
      runtimeMode: "native",
      nativeIssueId: governanceIssueId,
      nativeSessionId: identity.sessionId,
      runnerInstanceId: governanceRunnerId,
      completionContractId: governanceContractId,
      completionContractSha256: "phase6-governance-contract",
      contextSnapshot: { issueId: governanceIssueId },
    });
    await db.insert(issueThreadInteractions).values({
      companyId: identity.companyId,
      issueId: governanceIssueId,
      kind: "request_confirmation",
      status: "pending",
      payload: { version: 1, prompt: "Approve completion?" },
    });
  }, 30_000);

  afterAll(async () => {
    if (temporary) {
      await db.delete(activityLog);
      await db.update(heartbeatRuns).set({ wakeupRequestId: null });
      await db.delete(agentWakeupRequests);
      await db.delete(statusDecisionEffects);
      await db.delete(nativeRunFinalizations);
      await db.delete(statusDecisions);
      await db.delete(workAssessments);
      await db.delete(nativeRunResults);
      await db.delete(issueThreadInteractions);
      await db.delete(issueWorkProducts);
      await db.delete(issueRelations);
      await db.delete(heartbeatRunEvents);
      await db.delete(agentTaskSessions);
      await db.delete(heartbeatRuns);
      await db.delete(completionContracts);
      await db.delete(issues);
      await db.delete(assets);
      await db.delete(agents);
      await db.delete(companyMemberships);
      await db.delete(companies);
      await db.delete(authUsers);
      await temporary.cleanup();
    }
    await rm(outputStorageRoot, { recursive: true, force: true });
  });

  it.each(["no wake", "wake", "clamp"] as const)("marks a fresh start after a prior session once, but never a resume: %s", async mode => {
    const { companyId, agentId } = CONTROL_PLANE_CONFORMANCE_OPEN.identity;
    const issueId = randomUUID(), fixtureContractId = randomUUID();
    const workspaceContinuity = mode === "clamp"
      ? { mode: "fresh_isolated_workspace", sourceRunId: randomUUID(), contentOrigin: "configured_source" }
      : mode === "wake" ? { mode: "reuse_current_workspace", sourceRunId: null, contentOrigin: "existing_workspace" }
        : { mode: "unknown", sourceRunId: null, contentOrigin: "unknown" };
    const continuityContext = mode === "no wake" ? {} : { workspaceContinuity };
    const firstRunAt = new Date("2026-01-01T00:00:00.000Z");
    const wakeAt = new Date("2026-01-01T00:00:19.000Z");
    const previousReplyAt = mode === "clamp" ? wakeAt : new Date("2026-01-01T00:00:10.000Z");
    const markers = () => db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
      sql`${issueComments.presentation}->>'kind' = 'system_notice'`));
    await db.insert(issues).values({ id: issueId, companyId, title: "Fresh-session disclosure",
      assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: randomUUID(), conversationState: "active", });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.id, contractId));
    await db.insert(completionContracts).values({ ...contract!, id: fixtureContractId, issueId });
    let replayFirst: () => Promise<unknown> = async () => {};
    for (const [index, eventType] of (["session.started", "session.started", "session.resumed", "session.started"] as const).entries()) {
      const runId = randomUUID(), sessionId = randomUUID(), runnerId = randomUUID();
      const identity = { companyId, agentId, issueId, runId, sessionId };
      const runAt = new Date(firstRunAt.getTime() + index * 20_000);
      let wakeCommentId: string | undefined;
      if (index === 1 && mode !== "no wake") {
        const [wake] = await db.insert(issueComments).values({ companyId, issueId, body: "Start the next session",
          authorType: "user", authorUserId: "board", createdAt: wakeAt }).returning();
        wakeCommentId = wake!.id;
      }
      const [run] = await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        completionContractId: fixtureContractId, completionContractSha256: contractSha, createdAt: runAt,
        contextSnapshot: { issueId, conversationSessionGeneration: 0, ...continuityContext, ...(wakeCommentId ? { wakeCommentId } : {}) } }).returning();
      const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: fixtureContractId,
        completionContractSha256: contractSha, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "marker-control" });
      await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
      const event: PrpEvent = { schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${runnerId}:1`,
        sourceInstanceId: runnerId, sourceSeq: 1, sourceKind: "runner", runId, normalizedSessionId: sessionId,
        eventType, priority: 0, emittedAt: new Date(runAt.getTime() + 5_000).toISOString(), payload: {} };
      if (index === 3) {
        const markerWrite = vi.spyOn(issueCommentWrites, "insertIssueComment").mockRejectedValueOnce(new Error("marker write failed"));
        try { await expect(port.appendEvent(event)).resolves.toMatchObject({ disposition: "committed" }); }
        finally { markerWrite.mockRestore(); }
        expect(await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId))).toHaveLength(1);
      } else await port.appendEvent(event);
      if (index === 0) {
        replayFirst = () => port.appendEvent(event);
        await db.insert(issueComments).values({ companyId, issueId, body: "Previous session reply", authorType: "agent",
          authorAgentId: agentId, createdByRunId: runId, createdAt: previousReplyAt });
      }
      const comments = await markers();
      expect(comments).toHaveLength(index === 0 ? 0 : 1);
      if (index === 1) {
        expect(comments[0]).toMatchObject({ authorType: "system", authorAgentId: null, authorUserId: null,
          body: "New session · Earlier messages are still available.",
          createdByRunId: null, conversationSessionGeneration: 0, metadata: { sourceRunId: runId, workspaceContinuity },
          presentation: { kind: "system_notice", tone: "neutral" } });
        // Marker time orders the input, not the later session.started receipt.
        const expectedAt = mode === "no wake" ? run!.createdAt
          : new Date(Math.max(wakeAt.getTime() - 1, previousReplyAt.getTime() + 1));
        expect(comments[0]!.createdAt).toEqual(expectedAt);
        const [receipt] = await db.select().from(heartbeatRunEvents).where(eq(heartbeatRunEvents.runId, runId));
        const [startedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
        // Without a wake, preserve the original recovery marker's run-creation assertion.
        if (mode === "no wake") expect(comments[0]!.createdAt).toEqual(startedRun.createdAt);
        expect(comments[0]!.createdAt.getTime()).toBeLessThanOrEqual(receipt!.createdAt.getTime());
        await db.update(issueComments).set({ deletedAt: new Date(runAt.getTime() + 10_000) }).where(eq(issueComments.id, comments[0]!.id));
        await port.appendEvent(event);
        await port.appendEvent({ ...event, sourceEventId: `${runnerId}:2`, sourceSeq: 2 });
        expect(await markers()).toHaveLength(1);
      }
    }
    await replayFirst(); // A later session must not turn the original first start into a marker on replay.
    expect(await markers()).toHaveLength(1);
    const activities = await db.select().from(activityLog).where(and(eq(activityLog.entityId, issueId),
      eq(activityLog.action, "issue.conversation_session_started")));
    expect(activities).toHaveLength(1);
    expect(activities[0]!.details).toMatchObject({ automatic: true, generation: 0, workspaceContinuity });
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    expect(issue).toMatchObject({ conversationSessionGeneration: 0, conversationBoundaryCommentId: null });
    expect(await db.select().from(agentWakeupRequests).where(and(eq(agentWakeupRequests.companyId, companyId), sql`${agentWakeupRequests.payload}->>'issueId' = ${issueId}`))).toHaveLength(0);
  }, 30_000);

  it.each(["single", "batch", "clamp", "no wake", "foreign wake"] as const)("orders the fresh-session marker against its first input: %s", async mode => {
    const { companyId, agentId } = CONTROL_PLANE_CONFORMANCE_OPEN.identity;
    const issueId = randomUUID(), fixtureContractId = randomUUID();
    const runAt = new Date("2026-01-01T00:00:10.000Z"), wakeAt = new Date(runAt.getTime() - 1_000);
    await db.insert(issues).values({ id: issueId, companyId, title: "Marker ordering", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: randomUUID(), conversationState: "active" });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.id, contractId));
    await db.insert(completionContracts).values({ ...contract!, id: fixtureContractId, issueId });
    const priorRunId = randomUUID(), runId = randomUUID(), sharedSessionId = randomUUID();
    const previousAt = new Date(mode === "clamp" ? wakeAt.getTime() : wakeAt.getTime() - 2_000);
    let markerRun!: typeof heartbeatRuns.$inferSelect;
    for (const [index, id] of [priorRunId, runId].entries()) {
      const sessionId = mode === "clamp" ? sharedSessionId : randomUUID(), runnerId = randomUUID();
      const identity = { companyId, agentId, issueId, runId: id, sessionId };
      let context: Record<string, unknown> = { issueId, conversationSessionGeneration: 0 };
      if (index === 1 && mode !== "no wake") {
        const [wake] = await db.insert(issueComments).values({ companyId,
          issueId: mode === "foreign wake" ? CONTROL_PLANE_CONFORMANCE_OPEN.identity.issueId : issueId,
          body: "First new-session input", authorType: "user", authorUserId: "board", createdAt: wakeAt }).returning();
        context.wakeCommentId = wake!.id;
        if (mode === "batch") {
          const [later] = await db.insert(issueComments).values({ companyId, issueId, body: "Later input",
            authorType: "user", authorUserId: "board", createdAt: new Date(wakeAt.getTime() + 500) }).returning();
          context = { ...context, wakeCommentId: later!.id, wakeCommentIds: [later!.id, wake!.id] };
        }
      }
      const [run] = await db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
        completionContractId: fixtureContractId, completionContractSha256: contractSha, contextSnapshot: context,
        createdAt: index === 0 ? new Date(previousAt.getTime() - 1_000) : runAt }).returning();
      const port = new PaperclipControlPlanePort(db, { ...identity, completionContractId: fixtureContractId,
        completionContractSha256: contractSha, sourceInstanceId: runnerId, controlPlaneSourceInstanceId: "order-control" });
      await port.openRun({ identity, backendKind: "mock", sourceInstanceId: runnerId });
      await port.appendEvent({ schema: "paperclip.prp.event.v1", schemaVersion: 1, sourceEventId: `${runnerId}:1`,
        sourceInstanceId: runnerId, sourceSeq: 1, sourceKind: "runner", runId: id, normalizedSessionId: sessionId,
        eventType: "session.started", priority: 0, emittedAt: runAt.toISOString(), payload: {} });
      if (index === 0) await db.insert(issueComments).values({ companyId, issueId, body: "Previous session answer",
        authorType: "agent", authorAgentId: agentId, createdByRunId: id, createdAt: previousAt });
      else markerRun = run!;
    }
    const thread = await issueService(db).listComments(issueId, { companyId, order: "asc" });
    const [storedMarker] = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId),
      sql`${issueComments.metadata}->>'sourceRunId' = ${runId}`));
    const marker = thread.find(comment => comment.id === storedMarker?.id)!;
    expect(marker).toBeDefined();
    expect(storedMarker).toMatchObject({ conversationSessionGeneration: 0, presentation: { kind: "system_notice" },
      metadata: { version: 1, sourceRunId: runId, sections: [] } });
    const expected = mode === "no wake" || mode === "foreign wake" ? markerRun.createdAt
      : new Date(Math.max(previousAt.getTime() + 1, wakeAt.getTime() - 1));
    expect(marker.createdAt).toEqual(expected);
    expect(thread.findIndex(comment => comment.body === "Previous session answer")).toBeLessThan(thread.indexOf(marker));
    if (mode === "single" || mode === "batch") {
      expect(marker.createdAt.getTime()).toBeLessThan(wakeAt.getTime());
      expect(thread.indexOf(marker)).toBeLessThan(thread.findIndex(comment => comment.body === "First new-session input"));
    }
  });

  const allowedFirstTaskCompletionScenarios = [
    "ordinary task", "accepted proposal", "accepted conversational proposal", "accepted current plan", "acknowledged rejection", "acknowledged plan rejection",
  ] as const;
  const refusedFirstTaskCompletionScenarios = [
    "opening answer only", "agent-resolved without human comment", "quarantined human comment", "newest proposal pending", "stale plan acceptance",
  ] as const;
  type FirstTaskCompletionScenario = typeof allowedFirstTaskCompletionScenarios[number]
    | typeof refusedFirstTaskCompletionScenarios[number];
});
