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

// Fork (pi_rpc): a kept Pi session whose saved run had the previous release's runtime prompt. Runtime selection keeps its checkpoint and
// records that on the run (an event: the run it came from and the two prompt revisions, never the text). The same boundary as the upstream
// runtime-selection test: the real contract, session and selection transactions; filesystem materialization and sandbox sync replaced.
vi.mock("../native-runtime/runtime-context.js", async (original) => ({
  ...await original<typeof import("../native-runtime/runtime-context.js")>(),
  buildNativeRuntimeContext: vi.fn(async () => nativeRuntimeContextFixture()),
}));
vi.mock("../native-runtime/native-workspace-sync.js", async (original) => ({
  ...await original<typeof import("../native-runtime/native-workspace-sync.js")>(),
  prepareNativeWorkspaceSync: vi.fn(async () => null),
}));

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("runtime selection of a kept Pi session across a runtime prompt change", () => {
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
    vi.mocked(buildNativeRuntimeContext).mockImplementation(async () => {
      const context = nativeRuntimeContextFixture();
      context.instructions.bundle.rootPath = instructionRoot;
      return { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) };
    });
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

  it.each([[true, false], [false, false], [true, true]])("keeps the saved checkpoint and records the refresh (old prompt: %s, changed MCP: %s)", async (previousRelease, changedTools) => {
    const { input, run, agent, issue } = await fixture();
    const sessionId = randomUUID();
    const prior = await selectHeartbeatRuntime(db, input);
    if (!prior.selected || !prior.nativeExecution || !("runtimeContext" in prior.nativeExecution)) throw new Error("Expected prior native Pi selection");
    expect(prior.nativeExecution.provider.kind).toBe("pi_rpc");
    const { aggregateDigest: _digest, ...parts } = prior.nativeExecution.runtimeContext;
    const text = `${parts.prompt.text}\nAn instruction the previous release had and this one does not.`;
    const savedParts = previousRelease ? { ...parts, prompt: { revision: "paperclip-execution.v8", text, digest: createHash("sha256").update(text).digest("hex") } } : parts;
    if (changedTools) savedParts.mcp = { ...parts.mcp, digest: "d".repeat(64) };
    const priorInput = { ...prior.nativeExecution, session: { ...prior.nativeExecution.session, normalizedSessionId: sessionId },
      runtimeContext: { ...savedParts, aggregateDigest: canonicalNativeRuntimeContextDigest(savedParts) } };
    const priorProfile = (await read(run.id)).runnerProfileJson;
    await db.update(heartbeatRuns).set({ status: "succeeded", nativeSessionId: sessionId,
      runnerProfileJson: { ...priorProfile, nativeExecutionInput: priorInput, sessionCheckpoint: {
        backendKind: "runner", driverKind: "pi_rpc", sessionId: "retained-provider-thread",
        providerSessionId: "retained-provider-thread", identity: { ...priorInput.binding, sessionId },
      } },
    }).where(eq(heartbeatRuns.id, run.id));
    const [nextRun] = await db.insert(heartbeatRuns).values({ companyId: agent.companyId, agentId: agent.id,
      issueId: issue.id, scopeKind: "issue", status: "running", nativeSessionId: sessionId,
      createdAt: new Date(run.createdAt.getTime() + 1000),
    }).returning();
    input.run = nextRun!;
    vi.mocked(input.onAdapterEvent).mockClear();
    const selected = await selectHeartbeatRuntime(db, input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected follow-up native selection");
    expect(selected.nativeExecution.session.normalizedSessionId).toBe(sessionId);
    expect((await read(nextRun!.id)).runnerProfileJson?.sessionCheckpoint).toMatchObject({ providerSessionId: "retained-provider-thread" });
    const refreshed = vi.mocked(input.onAdapterEvent).mock.calls.map(([event]) => event).filter(event => event.eventType === "native.runtime_context_refreshed");
    expect(refreshed).toEqual(previousRelease ? [expect.objectContaining({ stream: "system", level: "info",
      payload: { priorRunId: run.id, normalizedSessionId: sessionId, parts: ["prompt"], fromPromptRevision: "paperclip-execution.v8",
        toPromptRevision: parts.prompt.revision } })] : []);
    expect(JSON.stringify(refreshed)).not.toContain(text);
  });
});
