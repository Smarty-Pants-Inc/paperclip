import { createHash, randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeRuntimeContext } from "../native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../native-runtime/runtime-context.test-fixture.js";
import { prepareNativeWorkspaceSync } from "../native-runtime/native-workspace-sync.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";

// Fork (pi_rpc): the selection authorizes a changed standing connection guidance (and tells the turn the current guidance) only when the
// session preparation kept the saved task session for that change AND the session the run asks to resume is that saved session. An explicit
// resume from another source never receives it. The same boundary as the runtime-selection prompt-refresh test: the real contract, session and
// selection transactions; filesystem materialization and sandbox sync replaced.
vi.mock("../native-runtime/runtime-context.js", async (original) => ({
  ...await original<typeof import("../native-runtime/runtime-context.js")>(),
  buildNativeRuntimeContext: vi.fn(async () => nativeRuntimeContextFixture()),
}));
vi.mock("../native-runtime/native-workspace-sync.js", async (original) => ({
  ...await original<typeof import("../native-runtime/native-workspace-sync.js")>(),
  prepareNativeWorkspaceSync: vi.fn(async () => null),
}));

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("runtime selection authorizes a changed standing connection guidance only for the saved session", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let instructionRoot: string;
  beforeAll(async () => {
    instructionRoot = await mkdtemp(join(tmpdir(), "paperclip-selection-instructions-"));
    await writeFile(join(instructionRoot, "AGENTS.md"), "Complete the assigned task.\n");
    database = await startEmbeddedPostgresTestDatabase("paperclip-runtime-selection-prompt");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); if (instructionRoot) await rm(instructionRoot, { recursive: true, force: true }); });
  afterEach(() => vi.unstubAllEnvs());
  beforeEach(async () => {
    await db.execute(sql`truncate table companies restart identity cascade`);
    vi.clearAllMocks();
    vi.mocked(prepareNativeWorkspaceSync).mockResolvedValue(null);
    vi.mocked(buildNativeRuntimeContext).mockImplementation((async (input: { runtimeConfig?: Record<string, unknown> }) => {
      const context = nativeRuntimeContextFixture();
      context.instructions.bundle.rootPath = instructionRoot;
      const guidance = input?.runtimeConfig?.paperclipConnectionInstructions as { text: string; digest: string } | undefined;
      if (guidance) context.connectionInstructions = guidance;
      return { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) };
    }) as never);
  });

  async function fixture(adapterType = "paperclip_runner") {
    const [company] = await db.insert(companies).values({ name: "Runtime selection", issuePrefix: "SEL" }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Selecting agent", status: "running", adapterType, adapterConfig: { provider: "pi_rpc", model: "example/model" } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Complete this task", description: "Preserve the requested work", assigneeAgentId: agent.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company.id, agentId: agent.id, issueId: issue.id, scopeKind: "issue", status: "running" }).returning();
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run, agent,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run, enabled: true, runtimeConfig: {}, adapterConfig: agent.adapterConfig, agent, issue, target: null, workspaceId: null }),
      task: { issueRef: issue, issueContext: null, context: { paperclipTaskMarkdown: "Complete this task" }, executionContinuation: null, safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false, getFreshSessionHandoff: vi.fn(async () => "Earlier context") },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: "/tmp/paperclip-runtime-selection", repoUrl: null, repoRef: null, branchName: null }, executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: company.id, environmentId: null, executionWorkspaceId: null, issueId: issue.id, heartbeatRunId: run.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now, expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } },
      },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined, issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: { addComment: vi.fn() }, runtimeEnv: {}, onAdapterEvent: vi.fn(async () => {}),
      onNativeLifecycleSelected: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeOwnershipHeld: vi.fn(), stopControllerLease: vi.fn(),
    };
    return { input, issue, run, agent };
  }
  const read = (id: string) => db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id)).then(rows => rows[0]!);

  const block = (text: string) => ({ text, digest: createHash("sha256").update(text).digest("hex") });
  const G1 = block("## Connection instructions\n\nUse the release checklist.");
  const G2 = block("## Connection instructions\n\nUse the release checklist.\n\n### Gamma\nUse the gamma checklist.");

  /** A settled prior run of the issue that saved native session `sessionId` under the guidance `saved`. */
  async function savedRun(f: Awaited<ReturnType<typeof fixture>>, sessionId: string, saved: typeof G1, createdAt: Date) {
    const [run] = await db.insert(heartbeatRuns).values({ companyId: f.agent.companyId, agentId: f.agent.id, issueId: f.issue.id, scopeKind: "issue",
      status: "running", createdAt }).returning();
    f.input.run = run!;
    f.input.config.runtimeConfig = { paperclipConnectionInstructions: saved };
    const prior = await selectHeartbeatRuntime(db, f.input);
    if (!prior.selected || !prior.nativeExecution || !("runtimeContext" in prior.nativeExecution)) throw new Error("Expected prior native Pi selection");
    const priorProfile = (await read(run!.id)).runnerProfileJson;
    const priorInput = { ...prior.nativeExecution, session: { ...prior.nativeExecution.session, normalizedSessionId: sessionId } };
    await db.update(heartbeatRuns).set({ status: "succeeded", nativeSessionId: sessionId,
      runnerProfileJson: { ...priorProfile, nativeExecutionInput: priorInput, sessionCheckpoint: {
        backendKind: "runner", driverKind: "pi_rpc", sessionId: `thread-${sessionId}`, providerSessionId: `thread-${sessionId}`,
        identity: { ...priorInput.binding, sessionId } } },
    }).where(eq(heartbeatRuns.id, run!.id));
    return run!;
  }

  async function select(f: Awaited<ReturnType<typeof fixture>>, run: { nativeSessionId: string | null }, taskResumeSessionId: string | null, replayed: boolean) {
    const [next] = await db.insert(heartbeatRuns).values({ companyId: f.agent.companyId, agentId: f.agent.id, issueId: f.issue.id, scopeKind: "issue",
      status: "running", nativeSessionId: run.nativeSessionId, createdAt: new Date(Date.now() + 10_000) }).returning();
    f.input.run = next!;
    f.input.config.runtimeConfig = { paperclipConnectionInstructions: G2 };
    f.input.session = { ...f.input.session, taskResumeSessionId, connectionGuidanceReplayed: replayed };
    f.input.task.context = { paperclipTaskMarkdown: "Complete this task" };
    return selectHeartbeatRuntime(db, f.input);
  }

  it("authorizes the change and tells the turn the guidance when the run resumes the saved session", async () => {
    const f = await fixture();
    const sessionId = randomUUID();
    await savedRun(f, sessionId, G1, new Date(Date.now() - 60_000));
    const selected = await select(f, { nativeSessionId: sessionId }, sessionId, true);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected selection");
    expect(selected.allowPiConnectionGuidanceChange).toBe(true);
    expect(selected.nativeExecution.session.normalizedSessionId).toBe(sessionId); // the saved conversation is the one resumed
    expect(JSON.stringify(f.input.task.context)).toContain("Use the gamma checklist.");
    expect(JSON.stringify(f.input.task.context)).toContain("withdrawn");
  });

  it("never authorizes it for an explicit resume from another source, and the other source is not resumed across the guidance change", async () => {
    const f = await fixture();
    const saved = randomUUID(), other = randomUUID();
    await savedRun(f, saved, G1, new Date(Date.now() - 60_000));
    await savedRun(f, other, G1, new Date(Date.now() - 30_000));
    const selected = await select(f, { nativeSessionId: other }, saved, true);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected selection");
    expect(selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(other);
    expect(JSON.stringify(f.input.task.context)).not.toContain("Use the gamma checklist.");
  });

  it("builds no authorization when the preparation did not keep the session for a guidance change", async () => {
    const f = await fixture();
    const sessionId = randomUUID();
    await savedRun(f, sessionId, G1, new Date(Date.now() - 60_000));
    const selected = await select(f, { nativeSessionId: sessionId }, sessionId, false);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected selection");
    expect(selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(sessionId); // the guidance differs and nothing authorizes it
  });

  // Session preparation names no session to resume when the saved session belongs to another AI credential identity (the managed account
  // changed): the guidance change then has nothing to carry, whatever the saved session's text.
  it("never authorizes it, and never resumes the saved session, when preparation names no session to resume (another AI credential identity)", async () => {
    const f = await fixture();
    const sessionId = randomUUID();
    await savedRun(f, sessionId, G1, new Date(Date.now() - 60_000));
    const selected = await select(f, { nativeSessionId: null }, null, true);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected selection");
    expect(selected.allowPiConnectionGuidanceChange).toBeUndefined();
    expect(selected.nativeExecution.session.normalizedSessionId).not.toBe(sessionId);
    expect(JSON.stringify(f.input.task.context)).not.toContain("Use the gamma checklist.");
  });
});
