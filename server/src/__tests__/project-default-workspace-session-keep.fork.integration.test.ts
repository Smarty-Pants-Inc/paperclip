// Fork integration test (real embedded Postgres, the real session preparation and fingerprint builder; no provider runs).
// A saved session whose project workspace policy still hashed defaultProjectWorkspaceId must stay kept after migration
// 0553 folds that value into is_primary and removes the key. A real issue workspace edit, a requested or effective mode
// change still resets it, and a session saved after the change keeps directly.
import { mkdtemp, rm } from "node:fs/promises";
import { randomUUID } from "node:crypto";
import { tmpdir } from "node:os";
import path from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import {
  agentTaskSessions,
  agents,
  companies,
  createDb,
  heartbeatRuns,
  issues,
  projects,
  projectWorkspaces,
} from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "@paperclipai/db/test-embedded-postgres";
import { parseIssueExecutionWorkspaceSettings, parseProjectExecutionWorkspacePolicy } from "../services/execution-workspace-policy.js";
import { effectiveProjectWorkspacePolicy } from "../services/project-workspace-provider.js";
import { prepareHeartbeatSession } from "../services/heartbeat/session-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../services/heartbeat/run-state.js";
import { attachPaperclipSessionMetadataToSessionParams } from "../services/heartbeat/workspaces.js";

// These cases hold the rule from before conversation-keep-rule.fork.ts and its exact-match comparisons, which its switch gives back.
const keepRuleSwitch = vi.hoisted(() => {
  const name = "PAPERCLIP_KEEP_CONVERSATION_ON_SETTINGS_CHANGE", before = process.env[name];
  process.env[name] = "off";
  return { name, before };
});
afterAll(() => { if (keepRuleSwitch.before === undefined) delete process.env[keepRuleSwitch.name]; else process.env[keepRuleSwitch.name] = keepRuleSwitch.before; });

let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
let db: ReturnType<typeof createDb>;
let home: string;
const oldHome = process.env.PAPERCLIP_HOME;

beforeAll(async () => {
  home = await mkdtemp(path.join(tmpdir(), "paperclip-project-default-workspace-session-"));
  process.env.PAPERCLIP_HOME = home;
  database = await startEmbeddedPostgresTestDatabase("paperclip-project-default-workspace-session-");
  db = createDb(database.connectionString);
}, 120_000);

afterAll(async () => {
  await db?.$client.end({ timeout: 0 });
  await database?.cleanup();
  if (oldHome === undefined) delete process.env.PAPERCLIP_HOME;
  else process.env.PAPERCLIP_HOME = oldHome;
  if (home) await rm(home, { recursive: true, force: true });
});

type Fixture = {
  companyId: string;
  agentId: string;
  issueId: string;
  projectId: string;
  workspaceId: string;
  sessionId: string;
};

type SeedOptions = { provider?: string; model?: string; ids?: Omit<Fixture, "sessionId">; cwd?: string };

async function seed(options: SeedOptions = {}): Promise<Fixture> {
  const companyId = options.ids?.companyId ?? randomUUID();
  const agentId = options.ids?.agentId ?? randomUUID();
  const issueId = options.ids?.issueId ?? randomUUID();
  const projectId = options.ids?.projectId ?? randomUUID();
  const workspaceId = options.ids?.workspaceId ?? randomUUID();
  const sessionId = randomUUID();
  await db.insert(companies).values({
    id: companyId,
    name: "Default workspace session fixture",
    issuePrefix: `D${companyId.slice(0, 6).toUpperCase()}`,
  });
  await db.insert(agents).values({
    id: agentId,
    companyId,
    name: "Primary writer",
    adapterType: "paperclip_runner",
    adapterConfig: { provider: options.provider ?? "pi_rpc", model: options.model ?? "paperclip/gpt-6.1-sol" },
    status: "idle",
  });
  await db.insert(projects).values({
    id: projectId,
    companyId,
    name: "Repository project",
    status: "in_progress",
    executionWorkspacePolicy: {
      enabled: true,
      defaultMode: "shared_workspace",
      defaultProjectWorkspaceId: workspaceId,
    },
  });
  await db.insert(projectWorkspaces).values({
    id: workspaceId,
    companyId,
    projectId,
    name: "Primary repository",
    sourceType: "local_path",
    cwd: options.cwd ?? path.join(home, "primary-repo"),
    isPrimary: true,
  });
  await db.insert(issues).values({
    id: issueId,
    companyId,
    projectId,
    projectWorkspaceId: workspaceId,
    title: "Keep this conversation",
    status: "in_progress",
    assigneeAgentId: agentId,
    issueNumber: 1,
  });
  return { companyId, agentId, issueId, projectId, workspaceId, sessionId };
}

type SavedSession = typeof agentTaskSessions.$inferSelect;

const PRIMARY_FINGERPRINT_FIXED_INPUT = "v1:sha256:f2fa7f019c4180f4c7f63b3bd8b8312ef55503d3021f82312735c689e31291b2";

/** The project's policy as a pre-0553 run parsed it: the normalized current policy plus the removed key. */
async function preChangeProjectPolicy(f: Fixture) {
  const [project] = await db.select().from(projects).where(eq(projects.id, f.projectId));
  const raw = project!.executionWorkspacePolicy ?? {};
  const { defaultProjectWorkspaceId: _removed, ...withoutKey } = raw;
  return {
    ...parseProjectExecutionWorkspacePolicy(withoutKey)!,
    defaultProjectWorkspaceId: f.workspaceId,
  };
}

/** One heartbeat's real session preparation over the task's real rows; the provider is never started. */
async function prepare(
  f: Fixture,
  opts: {
    taskSession?: SavedSession | null;
    projectPolicy?: unknown;
    requestedMode?: string;
    effectiveMode?: string;
  } = {},
) {
  const [agent] = await db.select().from(agents).where(eq(agents.id, f.agentId));
  const [project] = await db.select().from(projects).where(eq(projects.id, f.projectId));
  const [issue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
  const [run] = await db.insert(heartbeatRuns).values({
    companyId: f.companyId,
    agentId: f.agentId,
    issueId: f.issueId,
    scopeKind: "issue",
    status: "succeeded",
    contextSnapshot: { issueId: f.issueId, taskKey: f.issueId },
  }).returning();
  const projectExecutionWorkspacePolicy = opts.projectPolicy !== undefined
    ? opts.projectPolicy
    : await effectiveProjectWorkspacePolicy(db, f.companyId, project!.executionWorkspacePolicy, false);
  const issueExecutionWorkspaceSettings = parseIssueExecutionWorkspaceSettings(issue!.executionWorkspaceSettings);
  const taskSession = opts.taskSession ?? null;
  const prepared = await prepareHeartbeatSession(db, {
    run: { id: run!.id, createdAt: run!.createdAt },
    agent: agent!,
    task: {
      context: { issueId: f.issueId, taskKey: f.issueId },
      issueRef: { id: issue!.id, projectId: issue!.projectId },
      issueContext: { updatedAt: issue!.updatedAt },
      taskProjectContext: project!,
      workspaceProjectContext: project!,
      wakeCommentId: null,
      acceptedPlanContinuationWake: false,
      acceptedPlanWakeRoutingDecision: null,
    },
    session: {
      taskSession,
      taskSessionDecodedParams: taskSession?.sessionParamsJson ?? null,
      explicitResumeSessionParams: null,
      explicitResumeSessionDisplayId: null,
      sessionCodec: getAdapterSessionCodec("paperclip_runner"),
    },
    config: {
      runtimeConfig: agent!.adapterConfig,
      agentIdentity: undefined,
      issueAssigneeOverrides: null,
      originalAiIssueOverrides: null,
      managedAiRuntime: undefined,
      responsibleUserId: null,
      aiBinding: undefined,
      requestedAiBinding: undefined,
      secretManifest: [],
      runtimeSkillEntries: [],
      routineEnvContext: { env: null },
    },
    workspace: {
      requestedExecutionWorkspaceMode: opts.requestedMode ?? "shared_workspace",
      effectiveExecutionWorkspaceMode: opts.effectiveMode ?? "shared_workspace",
      projectExecutionWorkspacePolicy,
      issueExecutionWorkspaceSettings,
      executionPolicy: null,
      requestedReusableExecutionWorkspaceConfig: null,
      reusableExistingExecutionWorkspace: null,
    },
    environment: {
      environmentResolution: { source: "default", environmentId: null },
      selectedEnvironmentId: null,
      selectedEnvironmentForConfig: null,
    },
    getLatestAgentConfigRevision: createHeartbeatRunState(db).getLatestAgentConfigRevision,
  } as Parameters<typeof prepareHeartbeatSession>[1]);
  return { prepared, run: run! };
}

/** Save the run's session as its completion writer does, under the metadata the real builder computed. */
async function saveSession(f: Fixture, prepared: Awaited<ReturnType<typeof prepare>>["prepared"], runId: string) {
  const params = attachPaperclipSessionMetadataToSessionParams(
    { sessionId: f.sessionId },
    prepared.configuredModel,
    prepared.sessionConfigMetadata,
  );
  const row = await createHeartbeatRunState(db).upsertTaskSession({
    companyId: f.companyId,
    agentId: f.agentId,
    adapterType: "paperclip_runner",
    taskKey: f.issueId,
    sessionParamsJson: params,
    sessionDisplayId: f.sessionId,
    lastRunId: runId,
    lastError: null,
  });
  if (!row) throw new Error("the task session was not saved");
  return row;
}

/** A pre-change saved row: the metadata is built through the real builder from the input that still had the key. */
async function savePreChangeSession(f: Fixture) {
  const [project] = await db.select().from(projects).where(eq(projects.id, f.projectId));
  expect(project!.executionWorkspacePolicy).toMatchObject({ defaultProjectWorkspaceId: f.workspaceId });
  const [primary] = await db.select().from(projectWorkspaces).where(eq(projectWorkspaces.id, f.workspaceId));
  expect(primary!.isPrimary).toBe(true);
  const savedRun = await prepare(f, { projectPolicy: await preChangeProjectPolicy(f) });
  const row = await saveSession(f, savedRun.prepared, savedRun.run.id);
  return { row, before: savedRun.prepared };
}

/** Migration 0553's key removal on the stored project policy (the workspace already has is_primary from the same value). */
async function removeDefaultProjectWorkspaceKey(f: Fixture) {
  await db.execute(sql`
    UPDATE "projects"
    SET "execution_workspace_policy" = "execution_workspace_policy" - 'defaultProjectWorkspaceId'
    WHERE "id" = ${f.projectId}
      AND "execution_workspace_policy" ? 'defaultProjectWorkspaceId'
  `);
}

describe("a kept session across the 0553 defaultProjectWorkspaceId removal (fork)", () => {
  it("keeps a session whose saved fingerprint hashed defaultProjectWorkspaceId as the project's primary workspace", async () => {
    const f = await seed();
    const { row, before } = await savePreChangeSession(f);
    await removeDefaultProjectWorkspaceKey(f);

    const next = await prepare(f, { taskSession: row });
    const afterChange = await prepare(f);

    expect(next.prepared.sessionConfigMetadata.fingerprint).not.toBe(before.sessionConfigMetadata.fingerprint);
    expect(next.prepared.sessionConfigMetadata.fingerprint).toBe(afterChange.prepared.sessionConfigMetadata.fingerprint);
    expect(next.prepared.sessionResetReason).toBeNull();
    expect(next.prepared.resetTaskSession).toBe(false);
    expect(next.prepared.taskSessionForRun?.id).toBe(row.id);
    expect(next.prepared.taskResumeSessionId).toBe(f.sessionId);
  });

  it("keeps a Codex task's session across the same removal (the repair is not Pi-specific)", async () => {
    const f = await seed({ provider: "codex", model: "gpt-6.1-sol" });
    const { row, before } = await savePreChangeSession(f);
    await removeDefaultProjectWorkspaceKey(f);

    const next = await prepare(f, { taskSession: row });

    expect(next.prepared.sessionConfigMetadata.fingerprint).not.toBe(before.sessionConfigMetadata.fingerprint);
    expect(next.prepared.sessionResetReason).toBeNull();
    expect(next.prepared.taskResumeSessionId).toBe(f.sessionId);
  });

  it("builds today's primary fingerprint unchanged for a fixed input (no drift on either build)", async () => {
    const ids = { companyId: "0b1f8f8e-5c55-4d2a-9b1e-000000000553", agentId: "0b1f8f8e-5c55-4d2a-9b1e-000000000a01",
      issueId: "0b1f8f8e-5c55-4d2a-9b1e-000000000a02", projectId: "0b1f8f8e-5c55-4d2a-9b1e-000000000a03",
      workspaceId: "0b1f8f8e-5c55-4d2a-9b1e-000000000a04" };
    const f = await seed({ ids, cwd: "/srv/fixed/primary-repo" });
    await removeDefaultProjectWorkspaceKey(f);
    const today = await prepare(f);
    // Committed from bc7d5dce's own builder; the repair touches only candidates built when the stored fingerprint differs.
    expect(today.prepared.sessionConfigMetadata.fingerprint).toBe(PRIMARY_FINGERPRINT_FIXED_INPUT);
  });

  it("still resets when the issue's workspace settings are really edited", async () => {
    const f = await seed();
    const { row } = await savePreChangeSession(f);
    await removeDefaultProjectWorkspaceKey(f);
    await db.update(issues)
      .set({ executionWorkspaceSettings: { sharedWorkspaceConcurrency: "serialize" } })
      .where(eq(issues.id, f.issueId));

    const next = await prepare(f, { taskSession: row });

    expect(next.prepared.resetTaskSession).toBe(true);
    expect(next.prepared.sessionResetReason).toContain("workspace config");
    expect(next.prepared.taskResumeSessionId).toBeNull();
  });

  it.each([
    ["requested", { requestedMode: "isolated_workspace", effectiveMode: "shared_workspace" }],
    ["effective", { requestedMode: "shared_workspace", effectiveMode: "isolated_workspace" }],
  ])("still resets when the %s mode changes", async (_label, modes) => {
    const f = await seed();
    const { row } = await savePreChangeSession(f);
    await removeDefaultProjectWorkspaceKey(f);

    const next = await prepare(f, { taskSession: row, ...modes });

    expect(next.prepared.resetTaskSession).toBe(true);
    expect(next.prepared.sessionResetReason).toContain("workspace config");
    expect(next.prepared.taskResumeSessionId).toBeNull();
  });

  it("keeps a session saved after the change directly, with no compatibility candidate", async () => {
    const f = await seed();
    await removeDefaultProjectWorkspaceKey(f);
    const savedRun = await prepare(f);
    const row = await saveSession(f, savedRun.prepared, savedRun.run.id);

    const next = await prepare(f, { taskSession: row });

    expect(next.prepared.sessionConfigMetadata.fingerprint).toBe(savedRun.prepared.sessionConfigMetadata.fingerprint);
    expect(next.prepared.sessionResetReason).toBeNull();
    expect(next.prepared.resetTaskSession).toBe(false);
    expect(next.prepared.taskSessionForRun?.id).toBe(row.id);
    expect(next.prepared.taskResumeSessionId).toBe(f.sessionId);
  });
});
