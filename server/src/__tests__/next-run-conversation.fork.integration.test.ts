import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentRuntimeState, agents, agentTaskSessions, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession, resolveHeartbeatAdapterSession } from "../services/heartbeat/session-preparation.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// Which conversation an agent's next run goes on with: the real choice, out of the runs and sessions saved in a real database.
// Changing one of these runs this file on a pull request (scripts/ci/near-suites.mjs reads the paths):
// "../../../packages/adapter-utils/src/session-compaction.ts"
// "../../../packages/adapters/cursor-cloud/src/server/session.ts"
const support = await getEmbeddedPostgresTestSupport();
const HOUR = 3_600_000;

describe.skipIf(!support.supported)("the conversation of an agent's next run", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let sequence = 0;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("next-run-conversation-");
    db = createDb(database.connectionString);
  });
  afterAll(async () => {
    await db?.$client.end();
    await database?.cleanup();
  });

  async function nextRun(input: { adapterType: string; saved: Record<string, unknown>; runtimeConfig?: Record<string, unknown>;
    earlier?: { session: string; count: number; everyHours?: number; rawInputTokens?: number } }) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), state = createHeartbeatRunState(db);
    await db.insert(companies).values({ id: companyId, name: "Made up", issuePrefix: `N${String(++sequence).padStart(4, "0")}` });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Worker", status: "idle", adapterType: input.adapterType,
      adapterConfig: {}, runtimeConfig: input.runtimeConfig ?? {} }).returning();
    await db.insert(agentRuntimeState).values({ companyId, agentId, adapterType: input.adapterType });
    await db.insert(issues).values({ id: issueId, companyId, title: "A long task", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const { session, count = 0, everyHours = 0.01, rawInputTokens = 10 } = input.earlier ?? {};
    if (count) await db.insert(heartbeatRuns).values(Array.from({ length: count }, (_, index) => ({ companyId, agentId, issueId, scopeKind: "issue" as const,
      status: "succeeded" as const, sessionIdAfter: session, createdAt: new Date(Date.now() - (count - index) * everyHours * HOUR),
      usageJson: { rawInputTokens }, resultJson: { summary: "Half of it is written." } })));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, issueId, scopeKind: "issue", status: "running",
      contextSnapshot: { issueId, taskKey: issueId } }).returning();
    const sessionCodec = getAdapterSessionCodec(input.adapterType);
    const context: Record<string, unknown> = { issueId, taskKey: issueId };
    const prepare = (taskSession: typeof agentTaskSessions.$inferSelect | null) => prepareHeartbeatSession(db, {
      run: run!, agent: agent!,
      task: { context, issueRef: { id: issueId }, issueContext: null, taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: sessionCodec.deserialize(taskSession?.sessionParamsJson ?? null), explicitResumeSessionParams: null,
        explicitResumeSessionDisplayId: null, sessionCodec },
      config: { runtimeConfig: {}, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null, secretManifest: [],
        runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default", projectExecutionWorkspacePolicy: null,
        issueExecutionWorkspaceSettings: null, executionPolicy: null, requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: state.getLatestAgentConfigRevision,
    } as never);
    // The last run saved its conversation together with the settings it had.
    const before = await prepare(null);
    await state.upsertTaskSession({ companyId, agentId, adapterType: input.adapterType, taskKey: issueId, sessionDisplayId: null, lastRunId: null, lastError: null,
      sessionParamsJson: attachPaperclipSessionMetadataToSessionParams(input.saved, before.configuredModel, before.sessionConfigMetadata) });
    const [taskSession] = await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.agentId, agentId));
    const prepared = await prepare(taskSession!);
    const resolved = await resolveHeartbeatAdapterSession({
      agent: agent!,
      task: { context, taskKey: issueId, issueId, continuationSummary: null, executionContinuation: null },
      session: { runtime: { sessionId: null }, taskSession, sessionCodec, explicitResumeSessionDisplayId: null,
        runtimeSessionParams: prepared.previousSessionParams, managedAiRuntime: undefined, prepared },
      workspace: { latestWorkspaceConfigMetadata: {}, workspaceConfigFreshness: {}, resolvedWorkspaceReusePolicy: {}, workspaceReuseRequest: {}, runtimeWorkspaceWarnings: [] },
      evaluateSessionCompaction: state.evaluateSessionCompaction,
    } as never);
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, run!.id));
    return { ...resolved.runtimeForAdapter, handoff: context.paperclipSessionHandoffMarkdown as string | undefined };
  }

  const saved = { sessionId: "20270101_120000_ab12cd" };
  const after = (count: number, more: { everyHours?: number; rawInputTokens?: number } = {}) => ({ session: saved.sessionId, count, ...more });
  const goesOn = { sessionParams: saved, handoff: undefined };
  const startsNew = { sessionId: null, sessionParams: null, sessionDisplayId: null, handoff: expect.stringMatching(/20270101_120000_ab12cd[^]*Half of it is written\./) };

  it("starts a new one for Hermes in time, and tells it where the old one stood", async () => {
    const next = (earlier: ReturnType<typeof after>, sessionCompaction?: Record<string, unknown>) =>
      nextRun({ adapterType: "hermes_local", saved, earlier, runtimeConfig: sessionCompaction && { heartbeat: { sessionCompaction } } });
    expect(await next(after(12))).toMatchObject(goesOn);
    expect(await next(after(13))).toMatchObject(startsNew);
    expect(await next(after(2, { rawInputTokens: 499_999 }))).toMatchObject(goesOn);
    expect(await next(after(2, { rawInputTokens: 500_000 }))).toMatchObject(startsNew);
    expect(await next(after(2, { everyHours: 169 }))).toMatchObject(startsNew);
    // What the agent itself is set to counts first, and the rest stays as it is.
    expect(await next(after(3), { maxSessionRuns: 3 })).toMatchObject(goesOn);
    expect(await next(after(4), { maxSessionRuns: 3 })).toMatchObject(startsNew);
    expect(await next(after(2, { everyHours: 169 }), { maxSessionRuns: 3 })).toMatchObject(startsNew);
    expect(await next(after(40, { rawInputTokens: 900_000 }), { enabled: false })).toMatchObject(goesOn);
  }, 60_000);

  it.each(["claude_local", "codex_local"])("never takes a long one away from %s, which shortens it by itself", async (adapterType) => {
    expect(await nextRun({ adapterType, saved, earlier: after(250, { everyHours: 2, rawInputTokens: 5_000_000 }) })).toMatchObject(goesOn);
  }, 60_000);

  it("finds the same Cursor agent again, also one that was saved in the old form", async () => {
    const cloud = { envType: "pool", envName: "trusted", repos: [{ url: "https://example.test/made-up.git", startingRef: "main" }] };
    const now = { cursorAgentId: "agent-123", latestRunId: "run-456", runtime: "cloud", ...cloud };
    for (const form of [now, { agentId: "agent-123", runId: "run-456", ...cloud }, { sessionId: " agent-123 ", runId: "run-456", ...cloud }])
      expect(await nextRun({ adapterType: "cursor_cloud", saved: form })).toMatchObject({ sessionDisplayId: "agent-123", sessionParams: now });
    // Without an agent there's nothing to go on with, and another conversation must not take its place.
    for (const broken of [{ latestRunId: "run-456" }, { cursorAgentId: "  ", runId: "run-456" }])
      expect(await nextRun({ adapterType: "cursor_cloud", saved: broken })).toMatchObject({ sessionId: null, sessionDisplayId: null, sessionParams: null });
  }, 60_000);
});
