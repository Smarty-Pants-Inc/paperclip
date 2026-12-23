// Ours (fork-only): a model-made question id is model output, not protocol vocabulary. When a question id
// contains a value registered for the run's environment (paperclipOutputSecretRedactions), the checkpoint
// stored under heartbeat_runs.runnerProfileJson.sessionCheckpoint kept it unmasked in both
// pendingRuntimeRequests[0].input.questions[0].id and pendingRuntimeRequests[0].details.questions[0].id.
// The checkpoint copy is masked; recovery and the person's answer still reach the same pending provider
// request through the provider-restored question id.
import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { expect, it } from "vitest";
import { agents, companies, completionContracts, heartbeatRuns, issues } from "@paperclipai/db";
import {
  executeNativeSession,
  parsePaperclipQuestionSet,
  type NativeExecutionInput,
  type NativeSession,
  type NativeSessionBackend,
  type PersistedNativeSession,
  type PrpEvent,
} from "../vendor/paperclip-runner/index.js";
import { createRunOutputSecretStore } from "../services/run-secret-redaction.js";
import { PaperclipControlPlanePort } from "../services/native-runtime/paperclip-control-plane-port.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { describeEmbeddedPostgres, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

const SECRET = "QWRTXYZMNPKLHGVJQWRTXYZMNPKL";
const QUESTION_ID = `deploy-${SECRET}`;
const REQUEST_ID = "runtime-request-1";
const PROVIDER_TURN_ID = "turn-question-1";
const PROVIDER_ITEM_ID = "question-item-1";
const PROVIDER_SESSION_ID = "provider-question-1";
const CAPABILITIES = {
  resume: true,
  typedEvents: true,
  steering: false,
  interruption: true,
  structuredResult: true,
  runtimeRequestResolution: true,
} as const;

type RuntimeRequest = NonNullable<PersistedNativeSession["pendingRuntimeRequests"]>[number];

describeEmbeddedPostgres("a run checkpoint's model-made question id", () => {
  const ctx = useEmbeddedPostgres("paperclip-checkpoint-question-id-mask-");

  it("a registered secret inside a model-made question id is never stored in the run checkpoint", async () => {
    const isolated = createIsolatedTestHome();
    const previousHome = process.env.PAPERCLIP_HOME;
    process.env.PAPERCLIP_HOME = isolated.home;
    try {
      const companyId = randomUUID();
      const agentId = randomUUID();
      const issueId = randomUUID();
      const runId = randomUUID();
      const sessionId = randomUUID();
      const runnerInstanceId = randomUUID();
      const controlPlaneInstanceId = randomUUID();
      const contractId = randomUUID();
      const contractSha = `checkpoint-question-id-${randomUUID()}`;
      const identity = { companyId, agentId, issueId, runId, sessionId };
      const binding = {
        ...identity,
        completionContractId: contractId,
        completionContractSha256: contractSha,
        sourceInstanceId: runnerInstanceId,
        controlPlaneSourceInstanceId: controlPlaneInstanceId,
      };
      const contract = {
        revision: "1",
        objective: "Deploy only after asking",
        criteria: [{ id: "objective", requirement: "Answer the deployment question" }],
      };
      await ctx.db.insert(companies).values({
        id: companyId, name: "Checkpoint question id", issuePrefix: `CQ${companyId.replaceAll("-", "").slice(0, 6).toUpperCase()}`,
      });
      await ctx.db.insert(agents).values({
        id: agentId, companyId, name: "Worker", role: "engineer", status: "running",
        adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, runtimeConfig: {},
      });
      await ctx.db.insert(issues).values({
        id: issueId, companyId, title: "Deploy after asking", status: "in_progress", workMode: "standard", assigneeAgentId: agentId,
      });
      await ctx.db.insert(completionContracts).values({
        id: contractId, companyId, issueId, revision: 1, schemaVersion: "paperclip.completion-contract.v1",
        policyVersion: "fixture-v1", risk: "standard", completionAuthority: "server_arbiter",
        incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: contract, canonicalSha256: contractSha,
        createdByActorType: "system", createdByActorId: "test",
      });
      await ctx.db.insert(heartbeatRuns).values({
        id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId,
        nativeSessionId: sessionId, runnerInstanceId, completionContractId: contractId,
        completionContractSha256: contractSha, contextSnapshot: { issueId, taskId: issueId }, startedAt: new Date(),
      });
      const registeredSecrets = await createRunOutputSecretStore(ctx.db).registerAndResolveAll(companyId, runId, [SECRET]);
      expect(registeredSecrets).toContain(SECRET);

      const executionInput = {
        schema: "paperclip.native-execution-input.v1",
        binding: {
          companyId, runId, issueId, agentId, executionWorkspaceId: randomUUID(),
        },
        task: {
          identifier: "CQ-1", title: "Deploy after asking", description: null,
          prompt: "Ask where to deploy, then deploy there.", workMode: "standard",
        },
        workspace: { cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null },
        session: {
          normalizedSessionId: sessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
        },
        provider: { kind: "codex", model: null },
        completionContract: {
          id: contractId, sha256: contractSha, schemaVersion: "paperclip.completion-contract.v1", contract,
        },
        interactionResponses: [],
        credentialBindings: [],
      } satisfies NativeExecutionInput;

      // The model-side app-server fixture asks a Codex user-input question whose explicit id is built from
      // a value in the model's environment; the provider request keeps that id in both its canonical form
      // (input) and the diagnostic request params (details).
      const questionSet = {
        schema: "paperclip.question_set.v1" as const,
        title: "Deployment input",
        questions: [{
          id: QUESTION_ID,
          header: "Environment",
          prompt: "Where should we deploy?",
          required: true,
          answerMode: "text" as const,
        }],
      };
      const rawQuestion = {
        id: QUESTION_ID,
        header: "Environment",
        question: "Where should we deploy?",
        options: [{ label: "Staging" }, { label: "Production" }],
      };
      const runtimeRequest: RuntimeRequest = {
        requestId: REQUEST_ID,
        requestKind: "user_input",
        method: "item/tool/requestUserInput",
        turnId: PROVIDER_TURN_ID,
        itemId: PROVIDER_ITEM_ID,
        status: "pending",
        prompt: "Codex requests user input.",
        details: {
          threadId: `thread-${sessionId}`,
          turnId: PROVIDER_TURN_ID,
          itemId: PROVIDER_ITEM_ID,
          isBlocking: true,
          title: "Deployment input",
          questions: [rawQuestion],
        },
        input: questionSet,
        origin: { adapter: "codex-app-server", provider: "codex", method: "item/tool/requestUserInput" },
      };
      const protocolRequest = {
        schema: "paperclip.runtime_request.v2",
        requestKind: "runtime",
        requestId: REQUEST_ID,
        type: "input",
        status: "pending",
        prompt: runtimeRequest.prompt,
        input: questionSet,
        origin: runtimeRequest.origin,
        turnId: PROVIDER_TURN_ID,
        itemId: PROVIDER_ITEM_ID,
      };
      const runnerEvent = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown>): PrpEvent => ({
        schema: "paperclip.prp.event.v1",
        sourceEventId: `${runnerInstanceId}:${runId}:${sourceSeq}`,
        sourceSeq,
        sourceInstanceId: runnerInstanceId,
        sourceKind: "runner",
        runId,
        normalizedSessionId: sessionId,
        turnId: PROVIDER_TURN_ID,
        eventType,
        schemaVersion: 1,
        priority: 0,
        emittedAt: new Date().toISOString(),
        payload,
      });

      let firstPendingRequest: RuntimeRequest | null = null;
      let markStarted!: () => void;
      const started = new Promise<void>(resolve => { markStarted = resolve; });
      const firstSession: NativeSession = {
        identity: () => identity,
        async capabilities() { return CAPABILITIES; },
        async startTurn() { markStarted(); return { turnId: PROVIDER_TURN_ID }; },
        async *events() {
          await started;
          // Emit the provider question, then end the turn without a result while it is still pending. The
          // finalization checkpoint is the durable state a recovered controller resumes.
          yield runnerEvent(1, "runtime_request.created", { request: protocolRequest });
          firstPendingRequest = runtimeRequest;
          yield runnerEvent(2, "turn.failed", {
            error: { code: "provider_turn_failed", message: "Waiting for the person to answer.", recoverable: true },
          });
        },
        async snapshot() {
          return {
            backendKind: "mock",
            driverKind: "codex_app_server",
            sessionId,
            identity,
            providerSessionId: PROVIDER_SESSION_ID,
            cursor: "2",
            activeTurnId: PROVIDER_TURN_ID,
            semanticResult: null,
            terminal: null,
            terminalTurns: [],
            pendingRuntimeRequests: firstPendingRequest ? [structuredClone(firstPendingRequest)] : [],
            lineage: [],
          };
        },
        async result() { return null; },
        async close() {},
      };
      const firstBackend: NativeSessionBackend = {
        async descriptor() {
          return { kind: "mock", name: "question-id-model-fixture", version: "1", capabilities: CAPABILITIES };
        },
        async openSession() { return firstSession; },
      };
      const port = new PaperclipControlPlanePort(ctx.db, binding, { secrets: registeredSecrets });
      await expect(executeNativeSession({
        input: executionInput,
        backend: firstBackend,
        controlPlane: port,
        runnerInstanceId,
        controlPlaneInstanceId,
        runtimeInputLiveWindowMs: 60_000,
        timeoutMs: 30_000,
      })).rejects.toThrow();

      const [storedRun] = await ctx.db.select({ profile: heartbeatRuns.runnerProfileJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const checkpoint = (storedRun!.profile as { sessionCheckpoint?: PersistedNativeSession } | null)?.sessionCheckpoint;
      expect(checkpoint?.pendingRuntimeRequests).toHaveLength(1);
      expect(checkpoint!.pendingRuntimeRequests![0]).toMatchObject({
        requestId: REQUEST_ID, turnId: PROVIDER_TURN_ID,
      });
      const checkpointText = JSON.stringify(checkpoint);
      expect.soft(checkpointText, "the stored checkpoint must not carry the registered secret in its question id")
        .not.toContain(SECRET);

      // Recovery reloads the durable checkpoint through the real port, then the recovered provider session
      // (which still owns the provider-origin question) answers the same pending request by its restored id.
      const recoveringPort = new PaperclipControlPlanePort(ctx.db, binding, { secrets: registeredSecrets });
      const restored = await recoveringPort.loadSessionCheckpoint();
      const restoredPending = restored?.pendingRuntimeRequests?.[0];
      expect(restoredPending).toMatchObject({ requestId: REQUEST_ID, turnId: PROVIDER_TURN_ID });
      expect(() => parsePaperclipQuestionSet(restoredPending!.input)).not.toThrow();

      let resolution: Parameters<NonNullable<NativeSession["resolveRuntimeRequest"]>>[0] | undefined;
      let markResolved!: () => void;
      const resolved = new Promise<void>(resolve => { markResolved = resolve; });
      let recoveredSnapshot: PersistedNativeSession | undefined;
      const recoveredSession: NativeSession = {
        identity: () => identity,
        async capabilities() { return CAPABILITIES; },
        async snapshot() {
          return {
            backendKind: "mock",
            driverKind: "codex_app_server",
            sessionId,
            identity,
            providerSessionId: PROVIDER_SESSION_ID,
            cursor: "2",
            activeTurnId: PROVIDER_TURN_ID,
            semanticResult: null,
            terminal: null,
            terminalTurns: [],
            pendingRuntimeRequests: [structuredClone(runtimeRequest)],
            lineage: [],
          };
        },
        async startTurn() {
          throw new Error("recovery must not start a fresh turn");
        },
        async *events() {
          await resolved;
          // The test ends the recovered turn as stream-closed after observing the provider resolution.
        },
        async result() { return null; },
        async resolveRuntimeRequest(input) {
          resolution = input;
          markResolved();
        },
        async close() {},
      };
      const recoveredBackend: NativeSessionBackend = {
        async descriptor() {
          return { kind: "mock", name: "question-id-model-fixture", version: "1", capabilities: CAPABILITIES };
        },
        async openSession() { throw new Error("recovery must not open a fresh session"); },
        async recoverSession(snapshot) {
          recoveredSnapshot = snapshot;
          return { recovered: true, session: recoveredSession };
        },
      };
      let publishedSession: NativeSession | null = null;
      let markPublished!: () => void;
      const published = new Promise<void>(resolve => { markPublished = resolve; });
      const recovering = executeNativeSession({
        input: executionInput,
        backend: recoveredBackend,
        controlPlane: recoveringPort,
        runnerInstanceId,
        controlPlaneInstanceId,
        runtimeInputLiveWindowMs: 60_000,
        timeoutMs: 30_000,
        onSession: session => {
          if (session) {
            publishedSession = session;
            markPublished();
          }
        },
      });
      void recovering.catch(() => undefined);
      await published;
      expect(recoveredSnapshot?.pendingRuntimeRequests?.[0]).toMatchObject({
        requestId: REQUEST_ID, turnId: PROVIDER_TURN_ID,
      });
      const answer = {
        schema: "paperclip.question_response.v1" as const,
        answers: { [QUESTION_ID]: { text: "Staging" } },
      };
      await publishedSession!.resolveRuntimeRequest!({
        requestId: restoredPending!.requestId,
        turnId: restoredPending!.turnId,
        resolution: { action: "submit", response: answer },
      });
      await expect(recovering).rejects.toThrow();
      expect(resolution).toEqual({
        requestId: REQUEST_ID,
        turnId: PROVIDER_TURN_ID,
        resolution: { action: "submit", response: answer },
      });
      // The recovered controller's own checkpoint write keeps the secret masked too.
      const [afterRecovery] = await ctx.db.select({ profile: heartbeatRuns.runnerProfileJson })
        .from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const afterCheckpoint = (afterRecovery!.profile as { sessionCheckpoint?: PersistedNativeSession } | null)?.sessionCheckpoint;
      expect.soft(JSON.stringify(afterCheckpoint)).not.toContain(SECRET);
    } finally {
      if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
      else process.env.PAPERCLIP_HOME = previousHome;
      isolated.cleanup();
    }
  }, 120_000);
});
