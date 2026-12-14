import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { agents, completionContracts, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { executePaperclipNativeSession } from "./native-session-executor.js";
import { taskInterruptionPresentation } from "../task-interruption-presentation.js";
import { requestTaskRetry } from "../task-retry.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";

// A Pi chat's next message resumes the chat's saved provider session. The provider
// refuses the newly chosen model while the session is reopened (set_model), before
// any turn of this run. The driver reports that as a failed recovery with a typed
// refusal (codex-app-server-driver-impl.ts recoverSession), which the runtime keeps
// only as recovery evidence (native-session-runtime.ts withProviderFailure).
describeEmbeddedPostgres("Pi model refused while a chat's saved session resumes", () => {
  const environment = nativeRestartFixture();
  const piAgentId = randomUUID();
  beforeAll(async () => {
    const db = createDb(environment.current.temporary.connectionString);
    await db.insert(agents).values({ id: piAgentId, companyId: environment.current.companyId, name: "Pi chat agent",
      role: "engineer", status: "active", adapterType: "paperclip_runner",
      adapterConfig: { provider: "pi_rpc", model: "paperclip/agent-default" }, runtimeConfig: {}, permissions: {} });
  });

  async function refuseWarmResume(label: string, opts: { providerTurnInThisRun: boolean }) {
    const fixture = await environment.seedRun(label, undefined, { agentId: piAgentId });
    const { db, issueId, runId, native } = fixture;
    const { companyId } = environment.current;
    // One chat per agent and person.
    const userId = `person-${label}`;
    const refusedModel = "paperclip/missing-model";
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ conversationAgentId: piAgentId, conversationUserId: userId, conversationState: "waiting",
      assigneeAdapterOverrides: { adapterConfig: { model: refusedModel } } }).where(eq(issues.id, issueId));
    const [question] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId,
      body: "Reply with exactly MODEL TEST.", createdAt: new Date(run.createdAt.getTime() - 1000) }).returning();
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId: piAgentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: refusedModel },
      task: { identifier: issueId, title: "Pi chat", description: null, prompt: "Reply with exactly MODEL TEST.", workMode: "standard" },
      workspace: { cwd: "/tmp", repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    // The chat's saved provider session, rebound to this run the way a warm checkpoint is
    // (loadWarmNativeCheckpoint): provider identity kept, no turn, result or terminal of this run.
    const identity = { companyId, issueId, runId, agentId: piAgentId, sessionId: native.normalizedSessionId };
    await db.update(heartbeatRuns).set({
      contextSnapshot: { issueId, wakeCommentId: question.id, conversationSessionGeneration: 0 },
      runnerProfileJson: { ...fixture.preparedProfile, nativeExecutionInput: execution,
        sessionCheckpoint: { backendKind: "runner", driverKind: "pi_rpc", sessionId: native.normalizedSessionId, identity,
          providerSessionId: `pi-session-${label}`, providerIdentity: { kind: "pi_rpc", providerSessionId: `pi-session-${label}` },
          semanticResult: null, terminal: null, activeTurnId: null, terminalTurns: [], pendingRuntimeRequests: [] } },
    }).where(eq(heartbeatRuns.id, runId));
    // An earlier attempt of this run had already started a provider turn.
    if (opts.providerTurnInThisRun) await appendHeartbeatRunEvent(db, { companyId, runId, agentId: piAgentId,
      eventType: "turn.started", stream: "system", level: "info" });
    const providerFailure = { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "startup",
      category: "model_unavailable", retryability: "requires_action", message: `set_model: Model not found: ${refusedModel}` };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "runner", name: "pi-fixture", version: "1",
        capabilities: { steering: true, goals: false, threadLineage: false } as never }),
      openSession: async () => { throw new Error("Unexpected fresh provider session"); },
      // The driver's own failed-recovery shape (codex-app-server-driver-impl.ts recoverSession catch).
      recoverSession: async () => ({ recovered: false, reason: "Error: Provider request failed",
        providerFailure: providerFailure as never, providerFailedStage: "thread_open" }),
    };
    await executePaperclipNativeSession({ db, execution, runnerInstanceId: native.runnerInstanceId, backend })
      .catch(() => undefined);
    const [after] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [coordinator] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const [issue] = await db.select().from(issues).where(eq(issues.id, issueId));
    const retry = { db, companyId, issueId, actorId: userId, actorSource: "local_implicit", observedRunId: runId,
      idempotencyKey: randomUUID(), modelCorrection: { model: "replacement-model", effort: null } };
    return { db, run: after, coordinator, issue: issue!, retry };
  }

  it("control: a model refusal on resume after a provider turn of this run offers no model Retry", async () => {
    const { db, coordinator, issue, retry } = await refuseWarmResume("PI-WARM-CONTROL", { providerTurnInThisRun: true });
    expect(coordinator).toMatchObject({ failureCode: "native_provider_model_rejected",
      failureDetail: expect.objectContaining({ providerEventsExist: true }) });
    await expect(taskInterruptionPresentation(db, issue)).resolves.toMatchObject({ userAction: "choose_model" });
    await expect(taskInterruptionPresentation(db, issue)).resolves.not.toHaveProperty("canRetryWithModel");
    await expect(requestTaskRetry(retry)).rejects.toMatchObject({ status: 409 });
  }, 120_000);
});
