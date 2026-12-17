// Ours (fork-only): what the model receives from a native run's selection is masked with every value registered for the
// task's runs and this run, in both registries (provider-input-redaction.ts), including a value this run's environment
// resolved to. Three projections carried the stored text as is: (G1) the task brief's title and description, (G2) the
// continuation's objective and latest message when no wake comment carries it, and (G3) a saved answer the run takes as
// an interaction response. The stored task, comments and answers keep their original text. Each case reads the final
// model serialization (buildNativeModelEnvelope, fresh and resumed) of the selected native input.
import { randomUUID } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { agents, companies, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, issues, issueThreadInteractions, type Db } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { buildNativeRuntimeContext } from "../native-runtime/runtime-context.js";
import { nativeRuntimeContextFixture } from "../native-runtime/runtime-context.test-fixture.js";
import { prepareNativeWorkspaceSync } from "../native-runtime/native-workspace-sync.js";
import { resolveHeartbeatNativeRuntimeMode } from "../native-runtime/runtime-mode.js";
import { buildNativeModelEnvelope, canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { selectHeartbeatRuntime, type HeartbeatRuntimeSelectionInput } from "./runtime-selection.js";

// The runtime-selection suite's boundaries: filesystem materialization and sandbox synchronization only.
vi.mock("../native-runtime/runtime-context.js", async (original) => ({
  ...await original<typeof import("../native-runtime/runtime-context.js")>(),
  buildNativeRuntimeContext: vi.fn(async () => nativeRuntimeContextFixture()),
}));
vi.mock("../native-runtime/native-workspace-sync.js", async (original) => ({
  ...await original<typeof import("../native-runtime/native-workspace-sync.js")>(),
  prepareNativeWorkspaceSync: vi.fn(async () => null),
}));

// A value this run's environment resolved to (its output registry only). Letters only, never key-shaped.
const NEW_TO_RUN = "PLKMJNHBGVFCDXSZPLKMJNHBGV";

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("what a native run's model receives is masked", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let instructionRoot: string;
  beforeAll(async () => {
    instructionRoot = await mkdtemp(join(tmpdir(), "paperclip-provider-mask-instructions-"));
    await writeFile(join(instructionRoot, "AGENTS.md"), "Complete the assigned task.\n");
    database = await startEmbeddedPostgresTestDatabase("paperclip-runtime-selection-provider-mask");
    db = createDb(database.connectionString);
    await db.execute(sql`set client_min_messages = warning`);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); if (instructionRoot) await rm(instructionRoot, { recursive: true, force: true }); });
  beforeEach(() => {
    vi.mocked(prepareNativeWorkspaceSync).mockResolvedValue(null);
    vi.mocked(buildNativeRuntimeContext).mockImplementation(async () => {
      const context = nativeRuntimeContextFixture();
      context.instructions.bundle.rootPath = instructionRoot;
      return { ...context, aggregateDigest: canonicalNativeRuntimeContextDigest(context) };
    });
  });

  /** A task with a running native run whose environment resolved NEW_TO_RUN (registered before selection). */
  async function fixture(issueText: { title?: string; description?: string } = {}) {
    const [company] = await db.insert(companies).values({ name: "Provider mask", issuePrefix: `M${randomUUID().slice(0, 4).toUpperCase()}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company!.id, name: "Assistant", status: "running", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "gpt-5.6-luna" } }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company!.id, title: issueText.title ?? "Complete this task",
      description: issueText.description ?? "Preserve the requested work", assigneeAgentId: agent!.id }).returning();
    const [run] = await db.insert(heartbeatRuns).values({ companyId: company!.id, agentId: agent!.id, issueId: issue!.id, scopeKind: "issue",
      status: "running", contextSnapshot: { issueId: issue!.id, taskId: issue!.id } }).returning();
    await createRunOutputSecretStore(db).registerAll(company!.id, run!.id, [NEW_TO_RUN]);
    const now = new Date();
    const input: HeartbeatRuntimeSelectionInput = {
      run: run!, agent: agent!,
      nativeRuntimeResolution: resolveHeartbeatNativeRuntimeMode({ persisted: run!, enabled: true, runtimeConfig: {}, adapterConfig: agent!.adapterConfig,
        agent: agent!, issue: issue!, target: null, workspaceId: null }),
      task: { issueRef: issue!, issueContext: null, context: { paperclipTaskMarkdown: "Complete this task" }, executionContinuation: null,
        safeWakeComments: [], safeWakeCommentContext: null, paperclipWakePayload: null, acceptedPlanContinuationWake: false },
      session: { persistedNativeExecutionInput: null, persistedRunnerProfile: {}, taskResumeSessionId: null, isFailedChatRunRetry: false,
        getFreshSessionHandoff: vi.fn(async () => "Earlier context") },
      workspace: { persistedExecutionWorkspace: null, executionWorkspace: { cwd: "/tmp/paperclip-provider-mask", repoUrl: null, repoRef: null, branchName: null },
        executionTarget: null, isDotRun: false, projectRepositoryPaths: [],
        activeEnvironmentLease: { lease: { id: randomUUID(), companyId: company!.id, environmentId: null, executionWorkspaceId: null, issueId: issue!.id,
          heartbeatRunId: run!.id, status: "active", leasePolicy: "ephemeral", provider: null, providerLeaseId: null, acquiredAt: now, lastUsedAt: now,
          expiresAt: null, releasedAt: null, failureReason: null, cleanupStatus: null, metadata: null, createdAt: now, updatedAt: now } },
      },
      config: { runtimeConfig: {}, runtimeSkillEntries: [], runScopedMentionedSkillKeys: [], instructionCopy: null, agentIdentity: undefined,
        issueAssigneeOverrides: null, resolvedConfig: {}, managedAiRuntime: undefined },
      recovery: {}, trace: { providerTraceRequested: false, providerTraceCapture: null },
      issuesSvc: { addComment: vi.fn() }, runtimeEnv: {}, onAdapterEvent: vi.fn(async () => {}),
      onNativeLifecycleSelected: vi.fn(), onProviderResourceDisposition: vi.fn(), onNativeOwnershipHeld: vi.fn(), stopControllerLease: vi.fn(),
    } as HeartbeatRuntimeSelectionInput;
    return { input, issue: issue!, run: run!, agent: agent!, companyId: company!.id };
  }

  /** The final model serialization of the selected input, fresh and resumed, and the input itself. */
  async function modelReceives(input: HeartbeatRuntimeSelectionInput) {
    const selected = await selectHeartbeatRuntime(db, input);
    if (!selected.selected || !selected.nativeExecution) throw new Error("Expected native selection");
    const execution = selected.nativeExecution;
    return JSON.stringify([buildNativeModelEnvelope(execution), buildNativeModelEnvelope(execution, { resumedSession: true }),
      execution.task, execution.completionContract.contract, execution.interactionResponses]);
  }

  it("(G1) the task brief's title and description", async () => {
    const f = await fixture({ title: `Rotate ${NEW_TO_RUN} today`, description: `The key ${NEW_TO_RUN} leaked; rotate it.` });
    const sent = await modelReceives(f.input);
    const [stored] = await db.select().from(issues).where(eq(issues.id, f.issue.id));
    expect({ sent: sent.includes(NEW_TO_RUN), keepsTheRest: sent.includes("leaked; rotate it."),
      storedKept: stored!.description!.includes(NEW_TO_RUN) }).toEqual({ sent: false, keepsTheRest: true, storedKept: true });
  }, 120_000);

  it("(G2) the continuation's objective and latest message when no wake comment carries them", async () => {
    const f = await fixture();
    const messageId = randomUUID();
    f.input.task.executionContinuation = {
      objective: `Deploy with ${NEW_TO_RUN} once tests pass`,
      messages: [{ id: messageId, authorType: "user", createdByRunId: null, deleted: false, body: `Also use ${NEW_TO_RUN} for staging` }],
      humanResponses: [], trigger: { kind: "assignment" },
    } as never;
    const sent = await modelReceives(f.input);
    expect({ sent: sent.includes(NEW_TO_RUN), keepsTheRest: sent.includes("for staging") || sent.includes("once tests pass") })
      .toEqual({ sent: false, keepsTheRest: true });
  }, 120_000);

  it("(G3) a saved answer the run takes as an interaction response", async () => {
    const f = await fixture();
    const [interaction] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issue.id, kind: "ask_user_questions",
      sourceRunId: f.run.id, status: "answered", continuationPolicy: "wake_assignee", createdByAgentId: f.agent.id,
      resolvedByUserId: "task-owner", resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "why", prompt: "Which key?", selectionMode: "single", required: true, allowOther: true, options: [{ id: "a", label: "The old one" }] }] },
      result: { version: 1, answers: [{ questionId: "why", optionIds: [], otherText: `use ${NEW_TO_RUN}` }] } }).returning();
    f.input.task.context.interactionId = interaction!.id;
    const sent = await modelReceives(f.input);
    const [stored] = await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, interaction!.id));
    expect({ sent: sent.includes(NEW_TO_RUN), answered: sent.includes(interaction!.id),
      storedKept: JSON.stringify(stored!.result).includes(NEW_TO_RUN) }).toEqual({ sent: false, answered: true, storedKept: true });
  }, 120_000);
});
