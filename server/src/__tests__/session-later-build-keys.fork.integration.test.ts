// Fork integration test (real embedded Postgres, the real Pi session preparation; the provider is never started).
// A task session saved by a later build carries two extra fingerprint keys beside the base metadata. This build keeps
// that session (same session id resumed, no reset) and never hands either key to the adapter: the real heartbeat path
// strips the server-owned metadata before the adapter. A session saved by the fix-line build with neither key resumes
// unchanged, with the same primary fingerprint and categories.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agentTaskSessions, agents, companies, createDb, heartbeatRuns, issues } from "@paperclipai/db";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import {
  attachPaperclipSessionMetadataToSessionParams,
  stripPaperclipSessionMetadataFromSessionParams,
} from "../services/heartbeat/workspaces.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

const postgresSupport = await getEmbeddedPostgresTestSupport();
const describePostgres = postgresSupport.supported ? describe : describe.skip;
if (!postgresSupport.supported) {
  console.warn(`Skipping later-build session key tests: ${postgresSupport.reason ?? "embedded Postgres unavailable"}`);
}

const SECRET_INDEPENDENT_KEY = "__paperclipConfigFingerprintSecretIndependent";
const GUIDANCE_KEY = "__paperclipConfigConnectionGuidanceFingerprint";
const LATER_BUILD_KEYS = [
  [SECRET_INDEPENDENT_KEY, "v1:sha256:0ab"],
  [GUIDANCE_KEY, "v1:sha256:9f3"],
] as const;

describePostgres("a Pi task session saved by a later build with extra fingerprint keys (fork)", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const piConfig = { provider: "pi_rpc", model: "paperclip/gpt-6.1-sol" };

  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("session-later-build-keys-");
    db = createDb(temporary.connectionString);
  }, 60_000);

  afterAll(async () => {
    await db?.$client.end({ timeout: 0 });
    await temporary?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Later build fixture", issuePrefix: `L${companyId.slice(0, 6)}` });
    await db.insert(agents).values({ id: agentId, companyId, name: "Primary", adapterType: "paperclip_runner", status: "idle", adapterConfig: piConfig });
    await db.insert(issues).values({ id: issueId, companyId, title: "Daily work", status: "in_progress", assigneeAgentId: agentId, issueNumber: 1 });
    const [agent] = await db.select().from(agents).where(eq(agents.id, agentId));
    const priorRunId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: priorRunId, companyId, agentId, issueId, scopeKind: "issue", status: "succeeded",
      contextSnapshot: { issueId } });
    return { companyId, agentId, issueId, agent: agent!, priorRunId, sessionId: randomUUID() };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  /** One heartbeat's real session preparation; the provider is never started. */
  async function prepare(f: Fixture, taskSession: typeof agentTaskSessions.$inferSelect | null) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.companyId, agentId: f.agentId, issueId: f.issueId,
      scopeKind: "issue", status: "running", contextSnapshot: { issueId: f.issueId, taskKey: f.issueId } }).returning();
    return await prepareHeartbeatSession(db, {
      run: run!, agent: f.agent,
      task: { context: { issueId: f.issueId, taskKey: f.issueId }, issueRef: { id: f.issueId }, issueContext: null,
        taskProjectContext: null, workspaceProjectContext: null, wakeCommentId: null,
        acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession, taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
        explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec("paperclip_runner") },
      config: { runtimeConfig: piConfig, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
        managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined, secretManifest: [],
        runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "agent_default", effectiveExecutionWorkspaceMode: "agent_default",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: null,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
    } as unknown as Parameters<typeof prepareHeartbeatSession>[1]);
  }

  /** The base metadata this build (and fix-line) saves for a Pi task session, without either later-build key. */
  async function baseSessionParams(f: Fixture) {
    const first = await prepare(f, null);
    const params = attachPaperclipSessionMetadataToSessionParams({ sessionId: f.sessionId }, first.configuredModel, first.sessionConfigMetadata)!;
    expect(params.__paperclipConfigFingerprint).toBe(first.sessionConfigMetadata.fingerprint);
    expect(params.__paperclipConfigCategories).toEqual(first.sessionConfigMetadata.categories);
    return { first, params };
  }

  async function saveSession(f: Fixture, sessionParamsJson: Record<string, unknown>) {
    const [row] = await db.insert(agentTaskSessions).values({ companyId: f.companyId, agentId: f.agentId, adapterType: "paperclip_runner",
      taskKey: f.issueId, sessionParamsJson, sessionDisplayId: f.sessionId, lastRunId: f.priorRunId, lastError: null }).returning();
    return row!;
  }

  it.each(LATER_BUILD_KEYS)("keeps a later-build session and strips %s before the adapter", async (key) => {
    const f = await seed();
    const { first, params: base } = await baseSessionParams(f);
    const laterBuildParams = { ...base, ...Object.fromEntries(LATER_BUILD_KEYS) };
    const row = await saveSession(f, laterBuildParams);
    expect(row.sessionParamsJson).toMatchObject({ [SECRET_INDEPENDENT_KEY]: LATER_BUILD_KEYS[0][1], [GUIDANCE_KEY]: LATER_BUILD_KEYS[1][1] });

    const prepared = await prepare(f, row);

    // The later build's row is kept: the same native session id is resumed, with no reset.
    expect(prepared.resetTaskSession, String(prepared.sessionResetReason)).toBe(false);
    expect(prepared.sessionResetReason).toBeNull();
    expect(prepared.taskResumeSessionId).toBe(f.sessionId);
    expect(prepared.taskSessionForRun?.id).toBe(row.id);
    // The session params handed to the adapter hold only the session id; the heartbeat path strips the metadata first.
    const adapterParams = prepared.previousSessionParams as Record<string, unknown> | null;
    expect(adapterParams).toEqual({ sessionId: f.sessionId });
    const stripped = stripPaperclipSessionMetadataFromSessionParams(row.sessionParamsJson) as Record<string, unknown>;
    expect(stripped.sessionId).toBe(f.sessionId);
    expect(stripped).not.toHaveProperty(key);
    expect(stripped).not.toHaveProperty("__paperclipConfigFingerprint");
    // The primary fingerprint and the categories are unchanged by the extra keys.
    expect(prepared.sessionConfigMetadata.fingerprint).toBe(base.__paperclipConfigFingerprint);
    expect(prepared.sessionConfigMetadata.fingerprint).toBe(first.sessionConfigMetadata.fingerprint);
    expect(prepared.sessionConfigMetadata.categories).toEqual(base.__paperclipConfigCategories);
    expect(prepared.sessionConfigMetadata.categoryFingerprints).toEqual(base.__paperclipConfigCategoryFingerprints);
  }, 90_000);

  it("control: a session saved by fix-line with neither key resumes on this build with the same fingerprint and categories", async () => {
    const f = await seed();
    const { first, params: base } = await baseSessionParams(f);
    const row = await saveSession(f, base);

    const prepared = await prepare(f, row);

    expect(prepared.resetTaskSession, String(prepared.sessionResetReason)).toBe(false);
    expect(prepared.sessionResetReason).toBeNull();
    expect(prepared.taskResumeSessionId).toBe(f.sessionId);
    expect(prepared.taskSessionForRun?.id).toBe(row.id);
    expect(prepared.previousSessionParams).toEqual({ sessionId: f.sessionId });
    expect(prepared.sessionConfigMetadata.fingerprint).toBe(base.__paperclipConfigFingerprint);
    expect(prepared.sessionConfigMetadata.fingerprint).toBe(first.sessionConfigMetadata.fingerprint);
    expect(prepared.sessionConfigMetadata.categories).toEqual(base.__paperclipConfigCategories);
    expect(prepared.sessionConfigMetadata.categoryFingerprints).toEqual(base.__paperclipConfigCategoryFingerprints);
  }, 90_000);
});
