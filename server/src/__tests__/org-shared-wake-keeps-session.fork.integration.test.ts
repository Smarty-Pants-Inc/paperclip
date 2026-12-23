import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { randomUUID } from "node:crypto";
import express from "express";
import request from "supertest";
import { mkdtemp, realpath, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { and, eq } from "drizzle-orm";
import { createDb, agents, agentTaskSessions, authUsers, channelAccessMembers, channels, companies, companyMemberships, heartbeatRuns, issueComments, issues, issueThreadInteractions, projectAccessMembers, projects, taskContentWithdrawals } from "@paperclipai/db";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/error-handler.js";
import { headlessChannelsSchemasRoutes } from "../routes/headless-channels-schemas.js";
import { headlessQueuesEventsRoutes } from "../routes/headless-queues-events.js";
import { issueRoutes } from "../routes/issues.js";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { readAiConnectionConfigurationFailure } from "../services/ai-connection-configuration-failure.js";
import { issueReadSqlCondition } from "../services/authorization.js";
import { canAccessChannel, type HeadlessActorContext } from "../services/headless-common.js";
import { ensureChannel } from "../services/headless-channel-write-helpers.js";
import { issueService } from "../services/issues.js";
import { setIssueTitle } from "../services/issue-title.js";
import { createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { projectService } from "../services/projects.js";
import { claimTask, releaseTaskClaim } from "../services/headless-task-queue.js";
import { handoffTask } from "../services/headless-task-workflows.js";
import { aiConnectionService } from "../services/ai-connections.js";
import { prepareManagedAiRuntime } from "../services/ai-connection-runtime.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { buildPaperclipWakePayload } from "../services/heartbeat/run-preparation.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import {
  recordRunPromptSources, sharedAudienceForSave, stampReadTrackedRun,
} from "../services/managed-ai-session-personal-use.js";

// Real PostgreSQL, real managed AI runtime/connection service, real task-session save shape and the
// real heartbeat session preparation. Nothing here calls the session decision directly.

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
type Runtime = Awaited<ReturnType<typeof prepareManagedAiRuntime>>;

beforeAll(async () => {
  home = await realpath(await mkdtemp(path.join(os.tmpdir(), "paperclip-org-shared-wake-")));
  vi.stubEnv("PAPERCLIP_HOME", home);
  vi.stubEnv("PAPERCLIP_INSTANCE_ID", "org-shared-wake");
  database = await startEmbeddedPostgresTestDatabase("paperclip-org-shared-wake-");
  db = createDb(database.connectionString);
}, 90_000);
afterAll(async () => {
  await database?.cleanup();
  vi.unstubAllEnvs();
  if (home) await rm(home, { recursive: true, force: true });
});

type Fixture = { companyId: string; agentId: string; issueId: string; alice: string; bob: string };
/** One settled test company with two made-up active users and an assigned task on a Runner agent. */
async function companyFixture(label: string): Promise<Fixture> {
  const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
  const alice = `alice-${label}-${companyId.slice(0, 8)}`, bob = `bob-${label}-${companyId.slice(0, 8)}`;
  await db.insert(companies).values({ id: companyId, name: `Shared wake ${label}`, issuePrefix: `SW${companyId.slice(0, 6)}` });
  await db.insert(authUsers).values([alice, bob].map(id => ({ id, name: id, email: `${id}@example.test`, createdAt: new Date(), updatedAt: new Date() })));
  await db.insert(companyMemberships).values([alice, bob].map(principalId => ({
    companyId, principalId, principalType: "user", status: "active", membershipRole: "operator",
  })));
  await db.insert(agents).values({ id: agentId, companyId, name: "Lyra", adapterType: "paperclip_runner",
    adapterConfig: { provider: "claude" }, status: "active" });
  await db.insert(issues).values({ id: issueId, companyId, title: "Task", status: "in_progress", workMode: "standard",
    assigneeAgentId: agentId });
  return { companyId, agentId, issueId, alice, bob };
}

async function preparationFor(fixture: Fixture, input: {
  runId: string; createdAt: Date; responsibleUserId: string; runtime: Runtime; binding: Record<string, unknown>;
  taskSession: unknown; runState: ReturnType<typeof createHeartbeatRunState>;
}) {
  const { agentId, issueId } = fixture;
  const [agent] = await db.select().from(agents).where(and(eq(agents.companyId, fixture.companyId), eq(agents.id, agentId)));
  const codec = getAdapterSessionCodec("paperclip_runner");
  const taskSession = input.taskSession as { sessionParamsJson?: Record<string, unknown> | null } | null;
  return {
    run: { id: input.runId, createdAt: input.createdAt },
    agent: agent!,
    task: {
      context: { issueId }, issueRef: { id: issueId }, issueContext: { updatedAt: new Date(input.createdAt.getTime() - 1000) },
      taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
      acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null,
    },
    session: {
      taskSession: taskSession as never,
      taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
      explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null, sessionCodec: codec,
    },
    config: {
      runtimeConfig: { ...agent!.adapterConfig, ...input.runtime.config } as Record<string, unknown>,
      agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
      managedAiRuntime: input.runtime, responsibleUserId: input.responsibleUserId,
      aiBinding: input.binding as never, requestedAiBinding: undefined, secretManifest: [],
      runtimeSkillEntries: [], routineEnvContext: { env: null },
    },
    workspace: {
      requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
      projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
      requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null,
    },
    environment: { environmentResolution: { source: "instance_default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
    getLatestAgentConfigRevision: input.runState.getLatestAgentConfigRevision,
  };
}

/** Run 1: an automation run of A that starts a conversation and publishes its prepared session row. */
async function publishFirstAutomationRun(fixture: Fixture, runtime: Runtime, binding: Record<string, unknown>, runState: ReturnType<typeof createHeartbeatRunState>, view?: "full") {
  const { companyId, agentId, issueId, alice } = fixture;
  const runId = randomUUID(), sessionId = randomUUID(), now = new Date();
  const contextSnapshot = { issueId, wakeReason: "routine_execution" };
  await db.insert(heartbeatRuns).values({
    id: runId, companyId, agentId, status: "running", runtimeMode: "native", invocationSource: "automation",
    triggerDetail: "system", responsibleUserId: alice, issueId, nativeIssueId: issueId, nativeSessionId: sessionId,
    contextSnapshot, startedAt: new Date(now.getTime() - 20_000), createdAt: new Date(now.getTime() - 60_000),
  });
  await stampReadTrackedRun(db, { companyId, runId });
  // Runtime selection records what the real wake prompt carries before building it.
  const wake = await buildPaperclipWakePayload({ db, companyId, agentId, runId, contextSnapshot });
  await recordRunPromptSources(db, { companyId, runId, context: { paperclipWake: wake } });
  // A normal automation turn refreshes its own task context through the Runner's active-task tool.
  await db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  const authority = new PaperclipRunnerToolAuthority(db, { companyId, agentId, issueId, runId });
  const call = { tool: "get_task_context", callId: randomUUID(), arguments: view ? { view } : {} };
  const result = await authority.execute(call);
  if (!view) {
    expect(result).toMatchObject({ activeTask: { id: issueId } });
    expect(await authority.recover(call)).toMatchObject({ result: { activeTask: { id: issueId } } });
  }
  const prepared = await prepareHeartbeatSession(db, await preparationFor(fixture, {
    runId, createdAt: new Date(now.getTime() - 60_000), responsibleUserId: alice, runtime, binding, taskSession: null, runState,
  }) as never);
  const carry = prepared.sessionConfigMetadata.sharedAudience ?? { continued: false, previous: null };
  const record = await sharedAudienceForSave(db, { companyId, runId, carry });
  const params = attachPaperclipSessionMetadataToSessionParams(
    { sessionId },
    prepared.configuredModel,
    { ...prepared.sessionConfigMetadata, aiCredentialIdentity: runtime.sessionIdentity },
    record,
  );
  const [saved] = await db.insert(agentTaskSessions).values({
    companyId, agentId, adapterType: "paperclip_runner", taskKey: issueId, sessionParamsJson: params,
    sessionDisplayId: sessionId, lastRunId: runId, lastError: null,
  }).returning();
  await db.update(heartbeatRuns).set({
    status: "succeeded", finishedAt: new Date(now.getTime() - 10_000),
  }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId)));
  return { runId, sessionId, saved: saved!, record, result };
}

async function prepareSecondOnDemandRun(fixture: Fixture, input: {
  responsibleUserId: string; runtime: Runtime; binding: Record<string, unknown>;
  taskSession: unknown; runState: ReturnType<typeof createHeartbeatRunState>;
}) {
  const { companyId, agentId, issueId } = fixture;
  const runId = randomUUID(), now = new Date();
  await db.insert(heartbeatRuns).values({
    id: runId, companyId, agentId, status: "running", runtimeMode: "native", invocationSource: "on_demand",
    triggerDetail: "manual", responsibleUserId: input.responsibleUserId, issueId, nativeIssueId: issueId,
    contextSnapshot: { issueId, wakeReason: "manual_user_wake" }, startedAt: new Date(now.getTime() - 5_000),
    createdAt: new Date(now.getTime() - 10_000),
  });
  return prepareHeartbeatSession(db, await preparationFor(fixture, {
    runId, createdAt: new Date(now.getTime() - 10_000), responsibleUserId: input.responsibleUserId,
    runtime: input.runtime, binding: input.binding, taskSession: input.taskSession, runState: input.runState,
  }) as never);
}

async function prepareRuntime(fixture: Fixture, person: string, binding: Record<string, unknown>) {
  return prepareManagedAiRuntime(db, {
    companyId: fixture.companyId, agentId: fixture.agentId, responsibleUserId: person,
    adapterType: "paperclip_runner", binding: binding as never, config: { provider: "claude" },
  });
}

describe("a second person's on-demand wake on a managed AI grant", () => {
  const runtimes: Runtime[] = [];
  const runState = () => createHeartbeatRunState(db);
  let fixture: Fixture;
  const shared = async () => {
    const connection = await aiConnectionService(db).save(fixture.companyId, fixture.alice, {
      provider: "anthropic", method: "api_key", ownership: "shared", name: "Company key",
      apiKey: "fixture-org-shared", agentIds: [], allAgents: true,
    }, `shared-${fixture.companyId}`);
    return { provider: "anthropic", method: "api_key", mode: "shared", ...connection } as Record<string, unknown>;
  };
  const personal = async () => {
    const connection = await aiConnectionService(db).save(fixture.companyId, fixture.alice, {
      provider: "anthropic", method: "api_key", ownership: "personal", name: "Alice's own key",
      apiKey: "fixture-personal", agentIds: [], allAgents: true,
    }, `personal-${fixture.companyId}`);
    return { provider: "anthropic", method: "api_key", mode: "delegated", ...connection } as Record<string, unknown>;
  };
  it.each(["open project and channel", "private channel", "private project", "private task", "private parent", "dashboard", "child", "question", "monitor", "full"])(
    "the actual overview determines whether a different member can resume: %s", async scope => {
      fixture = await companyFixture("scope");
      const { companyId, agentId, issueId, alice, bob } = fixture;
      const open = scope === "open project and channel";
      const settings: Partial<typeof issues.$inferInsert> = { responsibleUserId: alice };
      if (open || scope === "private channel") {
        const [channel] = await db.insert(channels).values({ companyId, path: "team-room", visibility: open ? "open" : "private",
          createdByUserId: alice, createdByAgentId: agentId }).returning();
        settings.channelId = channel!.id;
      }
      if (open || scope === "private project") {
        const [project] = await db.insert(projects).values({ companyId, name: "Work", visibility: open ? "open" : "private" }).returning();
        settings.projectId = project!.id;
      }
      if (scope === "private task") settings.visibility = "private";
      if (scope === "private parent") {
        const [parent] = await db.insert(issues).values({ companyId, title: "Parent", visibility: "private", responsibleUserId: alice }).returning();
        settings.privacyParentIssueId = parent!.id;
      }
      if (scope === "dashboard") { settings.originKind = "responsibility_dashboard"; settings.originId = alice; }
      if (scope === "child") await db.insert(issues).values({ companyId, parentId: issueId, title: "Child" });
      if (scope === "question") await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "ask_user_questions",
        title: "Which color?", payload: { version: 1, questions: [{ id: "color", prompt: "Which color?", selectionMode: "single",
          options: [{ id: "amber", label: "Amber" }, { id: "red", label: "Red" }] }] } });
      if (scope === "monitor") {
        const check = new Date(Date.now() + 3_600_000);
        settings.monitorNextCheckAt = check;
        settings.executionPolicy = { mode: "normal", commentRequired: true, stages: [], monitor: { nextCheckAt: check.toISOString(), notes: "Recheck" } };
      }
      await db.update(issues).set(settings).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
      if (scope.startsWith("private") || scope === "dashboard") {
        const visible = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId),
          await issueReadSqlCondition(db, { type: "board", userId: bob })));
        expect(visible).toHaveLength(0);
      }
      const binding = await shared();
      const a = await prepareRuntime(fixture, alice, binding);
      runtimes.push(a);
      const b = await prepareRuntime(fixture, bob, binding);
      runtimes.push(b);
      const first = await publishFirstAutomationRun(fixture, a, binding, runState(), scope === "full" ? "full" : undefined);
      if (settings.channelId) expect(first.result).toMatchObject({ activeTask: { channelPath: "team-room" } });
      if (scope === "question") expect(first.result).toMatchObject({ taskQuestionContext: { questions: [{ title: "Which color?" }] } });
      if (scope === "monitor") expect(first.result).toMatchObject({ completionContinuation: { kind: "monitor" } });
      const second = await prepareSecondOnDemandRun(fixture, { responsibleUserId: bob, runtime: b, binding, taskSession: first.saved, runState: runState() });
      expect({ marked: first.record.personScopedReads, resumes: second.taskResumeSessionId === first.sessionId })
        .toEqual({ marked: !open, resumes: open });
    }, 60_000);

  it.each(["unchanged", "board", "another channel", "still attached", "queue release", "handoff", "private parent", "private project"])(
    "the first member's channel path after a move or visibility change: %s", async destination => {
    fixture = await companyFixture("move");
    const { companyId, agentId, issueId, alice, bob } = fixture;
    const actor: HeadlessActorContext = { companyId, companyName: "Shared", companyPrefix: "SW", agentIdentityPolicy: "strict_agent_keys",
      principalType: "user", userId: alice, agentId: null, agentName: null, agentRole: null, actorProfile: null, scopes: null,
      isInstanceAdmin: false, responsibleUserId: alice };
    const channel = (path: string, visibility: "open" | "private") => db.transaction(tx =>
      ensureChannel(tx, companyId, actor, { path, visibility }, { allowUpdateExisting: true }));
    const original = await channel("former-room", "open");
    const svc = issueService(db);
    const parent = destination === "private parent" ? (await db.insert(issues).values({ companyId, title: "Parent", responsibleUserId: alice }).returning())[0] : null;
    const project = destination === "private project" ? (await db.insert(projects).values({ companyId, name: "Project" }).returning())[0] : null;
    await svc.update(issueId, { channelId: original.id, scope: "channel", actorUserId: alice, companyGuard: companyId,
      ...(parent && { parentId: parent.id }), ...(project && { projectId: project.id }) });
    const binding = await shared();
    const a = await prepareRuntime(fixture, alice, binding);
    runtimes.push(a);
    const b = await prepareRuntime(fixture, bob, binding);
    runtimes.push(b);
    const first = await publishFirstAutomationRun(fixture, a, binding, runState());
    expect(first.result).toMatchObject({ activeTask: { channelId: original.id, channelPath: "former-room" } });
    expect(first.record.personScopedReads).toBe(false);
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (parent) await svc.update(parent.id, { visibility: "private", actorUserId: alice, companyGuard: companyId });
    else if (project) await projectService(db).update(project.id, { visibility: "private" });
    else if (destination !== "unchanged") {
      if (destination === "handoff") {
        await handoffTask(db, issueId, actor, { channel: "current-room" });
      } else if (destination === "queue release") {
        await svc.update(issueId, { status: "todo", actorUserId: alice, companyGuard: companyId });
        const worker = { ...actor, principalType: "agent" as const, userId: null, agentId };
        const claim = await claimTask(db, companyId, worker, { issueId });
        expect(claim).not.toBeNull();
        await releaseTaskClaim(db, issueId, worker, { claimToken: claim!.claimToken, channel: "current-room" });
      } else if (destination !== "still attached") {
        const next = destination === "board" ? null : await channel("current-room", "open");
        await svc.update(issueId, { channelId: next?.id ?? null, scope: next ? "channel" : "board", actorUserId: alice, companyGuard: companyId });
      }
      const hidden = await channel(original.path, "private");
      expect(await canAccessChannel(db, hidden, { ...actor, userId: bob, responsibleUserId: bob })).toBe(false);
      expect(await canAccessChannel(db, hidden, { ...actor, principalType: "agent", agentId, userId: bob, responsibleUserId: bob })).toBe(false);
    }
    const visible = await db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId),
      await issueReadSqlCondition(db, { type: "board", userId: bob })));
    expect(visible).toHaveLength(parent || project || destination === "still attached" ? 0 : 1);
    const second = await prepareSecondOnDemandRun(fixture, { responsibleUserId: bob, runtime: b, binding,
      taskSession: first.saved, runState: runState() });
    expect(second.taskResumeSessionId).toBe(destination === "unchanged" ? first.sessionId : null);
    // The original writer alone can still resume their own turn.
    const own = await prepareSecondOnDemandRun(fixture, { responsibleUserId: alice, runtime: a, binding,
      taskSession: first.saved, runState: runState() });
    expect(own.taskResumeSessionId).toBe(first.sessionId);
  }, 60_000);


  it("files and labels a channel-bearing task into a private project through the headless PATCH; after the channel becomes private a non-member's queued comment wake cannot resume, while a channel member's own wake does", async () => {
    fixture = await companyFixture("headless");
    const { companyId, agentId, issueId, alice, bob } = fixture;
    const admin = `admin-${companyId.slice(0, 8)}`;
    await db.insert(authUsers).values({ id: admin, name: admin, email: `${admin}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: admin, principalType: "user", status: "active", membershipRole: "owner" });
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated",
      resolveSession: async req => {
        const uid = req.header("x-test-user-id");
        return uid ? { session: { id: `sess-${uid}`, userId: uid }, user: { id: uid, name: uid, email: `${uid}@example.test` } } : null;
      } }));
    app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    app.use(errorHandler);

    const createdChannel = await request(app)
      .post(`/api/companies/${companyId}/channels`)
      .set("x-test-user-id", admin)
      .send({ path: "former-room", visibility: "open" })
      .expect(201);
    const channelId = createdChannel.body.id as string;
    await db.insert(channelAccessMembers).values({ companyId, channelId, subjectType: "user", subjectId: alice });
    await db.update(issues).set({ channelId, scope: "channel", responsibleUserId: alice })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    const [privateProject] = await db.insert(projects).values({ companyId, name: "Private work", visibility: "private", privacyOwnerUserId: admin }).returning();
    await db.insert(projectAccessMembers).values({ companyId, projectId: privateProject!.id, subjectType: "user", subjectId: admin });

    const binding = await shared();
    const a = await prepareRuntime(fixture, alice, binding);
    runtimes.push(a);
    const b = await prepareRuntime(fixture, bob, binding);
    runtimes.push(b);
    const first = await publishFirstAutomationRun(fixture, a, binding, runState());
    expect(first.result).toMatchObject({ activeTask: { channelId, channelPath: "former-room" } });
    expect(first.record.personScopedReads).toBe(false);
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));

    // Another member's comment wake is queued while the task is still on the open channel.
    const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: bob, body: "Please pick this up" }).returning();
    const bobRunId = randomUUID(), queuedAt = new Date(Date.now() - 10_000);
    await db.insert(heartbeatRuns).values({
      id: bobRunId, companyId, agentId, status: "queued", runtimeMode: "native", invocationSource: "on_demand",
      triggerDetail: "system", responsibleUserId: bob, issueId, nativeIssueId: issueId,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: message!.id, wakeCommentIds: [message!.id] },
      createdAt: queuedAt,
    });

    const filed = await request(app)
      .patch(`/api/issues/${issueId}`)
      .set("x-test-user-id", admin)
      .send({ projectId: privateProject!.id, labels: { stage: "private" } })
      .expect(200);
    expect(filed.body).toMatchObject({ id: issueId, kvLabels: { stage: "private" } });
    const [filedRow] = await db.select({ visibility: issues.visibility }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    expect(filedRow?.visibility).toBe("private");
    // The channel later becomes private too; its cascade skips a task that is already private.
    await request(app)
      .post(`/api/companies/${companyId}/channels`)
      .set("x-test-user-id", admin)
      .send({ path: "former-room", visibility: "private" })
      .expect(201);

    const withdrawals = await db.select({ issueId: taskContentWithdrawals.issueId }).from(taskContentWithdrawals)
      .where(and(eq(taskContentWithdrawals.companyId, companyId), eq(taskContentWithdrawals.issueId, issueId)));
    const bobWake = await prepareHeartbeatSession(db, await preparationFor(fixture, {
      runId: bobRunId, createdAt: queuedAt, responsibleUserId: bob, runtime: b, binding,
      taskSession: first.saved, runState: runState(),
    }) as never);
    // The channel member and original writer still keeps her own conversation.
    const aliceRunId = randomUUID(), aliceQueuedAt = new Date(Date.now() - 5_000);
    await db.insert(heartbeatRuns).values({
      id: aliceRunId, companyId, agentId, status: "queued", runtimeMode: "native", invocationSource: "on_demand",
      triggerDetail: "system", responsibleUserId: alice, issueId, nativeIssueId: issueId,
      contextSnapshot: { issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", wakeCommentId: message!.id, wakeCommentIds: [message!.id] },
      createdAt: aliceQueuedAt,
    });
    const aliceWake = await prepareHeartbeatSession(db, await preparationFor(fixture, {
      runId: aliceRunId, createdAt: aliceQueuedAt, responsibleUserId: alice, runtime: a, binding,
      taskSession: first.saved, runState: runState(),
    }) as never);
    expect({ withdrawals: withdrawals.length, bobResumes: bobWake.taskResumeSessionId === first.sessionId,
      aliceResumes: aliceWake.taskResumeSessionId === first.sessionId })
      .toEqual({ withdrawals: 1, bobResumes: false, aliceResumes: true });
  }, 60_000);

  it.each(["same-channel handoff removes a label", "board PATCH clears structured output"]) (
    "a public overview with labels and structured output never lets another member continue after %s", async removal => {
    fixture = await companyFixture("overview-content");
    const { companyId, agentId, issueId, alice, bob } = fixture;
    const admin = `admin-${companyId.slice(0, 8)}`;
    await db.insert(authUsers).values({ id: admin, name: admin, email: `${admin}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: admin, principalType: "user", status: "active", membershipRole: "owner" });
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated",
      resolveSession: async req => {
        const uid = req.header("x-test-user-id");
        return uid ? { session: { id: `sess-${uid}`, userId: uid }, user: { id: uid, name: uid, email: `${uid}@example.test` } } : null;
      } }));
    app.use("/api", headlessQueuesEventsRoutes(db, { deploymentMode: "authenticated" }));
    app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);

    const [channel] = await db.insert(channels).values({ companyId, path: "label-room", visibility: "open",
      createdByUserId: alice, createdByAgentId: agentId }).returning();
    const blocks = [{ schema: "finding", version: 1, data: { severity: "high", title: "Removed finding" } }];
    await db.update(issues).set({ channelId: channel!.id, scope: "channel", responsibleUserId: alice,
      kvLabels: { stage: "triage" }, schemaBlocks: blocks })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));

    const binding = await shared();
    const a = await prepareRuntime(fixture, alice, binding);
    runtimes.push(a);
    const b = await prepareRuntime(fixture, bob, binding);
    runtimes.push(b);
    const first = await publishFirstAutomationRun(fixture, a, binding, runState());
    expect(first.result).toMatchObject({ activeTask: { channelId: channel!.id, kvLabels: { stage: "triage" }, schemaBlocks: blocks } });
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));

    if (removal.startsWith("same-channel")) {
      const handedOff = await request(app)
        .post(`/api/issues/${issueId}/handoff`)
        .set("x-test-user-id", admin)
        .send({ status: "in_review", unsetLabels: ["stage"] })
        .expect(200);
      expect(handedOff.body).toMatchObject({ id: issueId, channelId: channel!.id, kvLabels: {} });
    } else {
      const cleared = await request(app)
        .patch(`/api/issues/${issueId}`)
        .set("x-test-user-id", admin)
        .send({ schemaBlocks: [] })
        .expect(200);
      expect(cleared.body).toMatchObject({ id: issueId, schemaBlocks: [] });
    }
    const [after] = await db.select({ channelId: issues.channelId, kvLabels: issues.kvLabels, schemaBlocks: issues.schemaBlocks })
      .from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    expect(after).toMatchObject(removal.startsWith("same-channel")
      ? { channelId: channel!.id, kvLabels: {}, schemaBlocks: blocks } : { channelId: channel!.id, kvLabels: { stage: "triage" }, schemaBlocks: [] });

    const second = await prepareSecondOnDemandRun(fixture, { responsibleUserId: bob, runtime: b, binding,
      taskSession: first.saved, runState: runState() });
    expect(second.taskResumeSessionId).toBeNull();
    // The original writer alone still continues her own conversation.
    const own = await prepareSecondOnDemandRun(fixture, { responsibleUserId: alice, runtime: a, binding,
      taskSession: first.saved, runState: runState() });
    expect(own.taskResumeSessionId).toBe(first.sessionId);
  }, 60_000);

  // A public overview shows the task's title, so a replaced title may still be in the conversation. A provisional title is
  // made from the description, which stays: naming the task takes nothing back.
  it.each([
    ["headless PATCH renames it", false], ["board PATCH renames it", false], ["the title tool renames it", false],
    ["board PATCH renames it (first named through the headless PATCH)", false],
    ["a secret in it is registered and removed", false], ["board PATCH changes the description", false], ["headless PATCH sends the same title", true],
    ["board PATCH sends the same title", true], ["the title tool names a provisional task", true],
    ["board PATCH names a provisional task", true],
  ] as const)("another member's wake after a public overview was read and %s: continues = %s", async (change, continues) => {
    fixture = await companyFixture("title");
    const { companyId, agentId, issueId, alice, bob } = fixture;
    const provisional = change.includes("provisional"), oldTitle = "Former title Zanzibar", newTitle = "Current title";
    const admin = `admin-${companyId.slice(0, 8)}`;
    await db.insert(authUsers).values({ id: admin, name: admin, email: `${admin}@example.test`, createdAt: new Date(), updatedAt: new Date() });
    await db.insert(companyMemberships).values({ companyId, principalId: admin, principalType: "user", status: "active", membershipRole: "owner" });
    const app = express();
    app.use(express.json());
    app.use(actorMiddleware(db, { deploymentMode: "authenticated",
      resolveSession: async req => {
        const uid = req.header("x-test-user-id");
        return uid ? { session: { id: `sess-${uid}`, userId: uid }, user: { id: uid, name: uid, email: `${uid}@example.test` } } : null;
      } }));
    const headlessFirst = change.includes("first named");
    if (headlessFirst || change.startsWith("headless")) app.use("/api", headlessChannelsSchemasRoutes(db, { deploymentMode: "authenticated" }));
    if (!change.startsWith("headless")) app.use("/api", issueRoutes(db, {} as never));
    app.use(errorHandler);
    const [channel] = await db.insert(channels).values({ companyId, path: "title-room", visibility: "open",
      createdByUserId: alice, createdByAgentId: agentId }).returning();
    await db.update(issues).set({ channelId: channel!.id, scope: "channel", responsibleUserId: alice, title: oldTitle,
      titleNeedsGeneration: provisional || headlessFirst, description: provisional ? `${oldTitle}, and more` : "First text" })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (headlessFirst) await request(app).patch(`/api/issues/${issueId}`).set("x-test-user-id", admin).send({ title: oldTitle, labels: {} }).expect(200);
    // Writing the fixture's description counts as a change; the run below is stamped a minute earlier.
    await db.delete(taskContentWithdrawals).where(eq(taskContentWithdrawals.companyId, companyId));

    const binding = await shared();
    const a = await prepareRuntime(fixture, alice, binding);
    runtimes.push(a);
    const b = await prepareRuntime(fixture, bob, binding);
    runtimes.push(b);
    const first = await publishFirstAutomationRun(fixture, a, binding, runState());
    expect(first.result).toMatchObject({ activeTask: { title: oldTitle } });
    expect(first.record.personScopedReads).toBe(false);
    await db.update(issues).set({ executionRunId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));

    const title = change.includes("same title") ? oldTitle : newTitle;
    if (change.startsWith("a secret")) {
      await createRunSecretRedactionRegistry(db).register(companyId, first.runId, "Zanzibar");
    } else if (change.startsWith("the title tool")) {
      await db.transaction(tx => setIssueTitle(tx as unknown as typeof db, companyId, issueId, { title, onlyIfProvisional: provisional },
        { actorType: "user", actorId: alice, agentId: null, runId: null }));
    } else {
      await request(app).patch(`/api/issues/${issueId}`)
        .set("x-test-user-id", admin)
        .send(change.includes("description") ? { description: "Second text" } : change.startsWith("headless") ? { title, labels: { stage: "next" } } : { title }).expect(200);
    }
    const [after] = await db.select({ title: issues.title }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    if (change.startsWith("a secret")) expect(after!.title).not.toContain("Zanzibar");
    else expect(after!.title).toBe(change.includes("description") ? oldTitle : title);

    const second = await prepareSecondOnDemandRun(fixture, { responsibleUserId: bob, runtime: b, binding,
      taskSession: first.saved, runState: runState() });
    // The original writer alone still continues her own conversation.
    const own = await prepareSecondOnDemandRun(fixture, { responsibleUserId: alice, runtime: a, binding,
      taskSession: first.saved, runState: runState() });
    expect({ bob: second.taskResumeSessionId === first.sessionId, alice: own.taskResumeSessionId === first.sessionId })
      .toEqual({ bob: continues, alice: true });
  }, 60_000);

  afterEach(async () => { for (const runtime of runtimes.splice(0)) await runtime.cleanup(); });

  it("RED: user A's automation run, then user B's on-demand wake keeps the conversation on an organization grant", async () => {
    fixture = await companyFixture("org");
    const binding = await shared();
    const runtimeA = await prepareRuntime(fixture, fixture.alice, binding);
    runtimes.push(runtimeA);
    const runtimeB = await prepareRuntime(fixture, fixture.bob, binding);
    runtimes.push(runtimeB);
    const first = await publishFirstAutomationRun(fixture, runtimeA, binding, runState());
    const second = await prepareSecondOnDemandRun(fixture, {
      responsibleUserId: fixture.bob, runtime: runtimeB, binding, taskSession: first.saved, runState: runState(),
    });
    expect(first.record.personScopedReads).toBe(false);
    expect(runtimeB.attribution.responsibleUserId).toBe(fixture.bob);
    expect(second.credentialIdentityResetRunId).toBeNull();
    expect(second.resetTaskSession).toBe(false);
    expect(second.taskResumeSessionId).toBe(first.sessionId);
  }, 120_000);

  it("CONTROL: on a personal grant, user B's on-demand wake does not continue on user A's credential", async () => {
    fixture = await companyFixture("personal");
    const binding = await personal();
    const runtimeA = await prepareRuntime(fixture, fixture.alice, binding);
    runtimes.push(runtimeA);
    const first = await publishFirstAutomationRun(fixture, runtimeA, binding, runState());
    expect(first.record.personScopedReads).toBe(false);
    const refusal = await prepareRuntime(fixture, fixture.bob, binding).then(runtime => { runtimes.push(runtime); return null; }, error => error);
    expect(readAiConnectionConfigurationFailure(refusal)).toBe("ai_connection_credential_not_shared");
  }, 120_000);
});
