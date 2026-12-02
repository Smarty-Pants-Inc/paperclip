import { createHash, randomUUID } from "node:crypto";
import { appendFileSync, mkdirSync, mkdtempSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, desc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, agentConfigRevisions, agentTaskSessions, companies, completionContracts, createDb,
  heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db,
} from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { startEmbeddedPostgresTestDatabase } from "../__tests__/helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "../__tests__/helpers/isolated-test-home.js";
import { prepareHeartbeatTaskContext } from "./heartbeat/task-context.js";
import { createHeartbeatRunPreparation } from "./heartbeat/run-preparation.js";
import { getAdapterSessionCodec } from "./heartbeat/run-state.js";
import { prepareHeartbeatSession } from "./heartbeat/session-preparation.js";
import { heartbeatService } from "./heartbeat.js";
import { issueService } from "./issues.js";
import { buildNativeExecutionInput } from "./native-runtime/native-execution-input.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "./native-runtime/native-session-executor.js";
import { prepareNativeHeartbeatRun } from "./native-runtime/prepare-native-run.js";
import { nativeRuntimeContextFixture } from "./native-runtime/runtime-context.test-fixture.js";
import {
  commandEnvelopeBytes, commandTextBytes, guardNativeTurnCommands, nativeContinuationReadState, nativePromptCauseFromError,
  NATIVE_HANDOFF_MAX_BYTES, NATIVE_TURN_COMMAND_MAX_BYTES, nativeTurnCommandBytes,
  type NativeContinuationCoverage, type NativeContinuationReadState,
} from "./native-runtime/native-turn-budget.js";
import {
  buildNativeModelEnvelope, DurablePrpControlPlane,
  type NativeSession, type NativeSessionBackend, type PrpEvent,
} from "../vendor/paperclip-runner/index.js";

// Acceptance cells, not expected-failure tests: F1/F2 must remain RED on d2.
// No vi.mock/spy replaces preparation, projection, handoff, persistence or guard.
// Only the provider boundary is controlled. Its startTurn queues a REAL guarded
// DurablePrpControlPlane command before it emits an answer. This does not test
// a server image, plugin sandbox, real model, or production guard registration.
const answer = "Fabricated answer saved.";
const artifactRoot = process.env.PAPERCLIP_TFH_CELL_OUT;
function evidence(name: string, value: unknown) {
  console.info("TFH_CELL " + JSON.stringify({ name, ...value as object }));
  if (artifactRoot) {
    mkdirSync(artifactRoot, { recursive: true });
    appendFileSync(join(artifactRoot, "rows.jsonl"), JSON.stringify({ name, ...value as object }) + "\n");
  }
}
function artifact(name: string, value: unknown) {
  if (!artifactRoot) return;
  mkdirSync(artifactRoot, { recursive: true });
  writeFileSync(join(artifactRoot, name + ".json"), JSON.stringify(value, null, 2) + "\n");
}

// Entirely invented status/log text, with quotes/newlines as in working threads.
// Exact raw body sizes are independent of command-encoded sizes.
function body(bytes: number, index: number, structured: boolean) {
  const prefix = `Fabricated history ${index}:\n`;
  const unit = structured ? '{"step":"check","ok":true,"note":"made-up"}\nFabricated working notes here now. ' : "Made up work record. ";
  return prefix + unit.repeat(Math.ceil(bytes / unit.length)).slice(0, bytes - prefix.length);
}

function inlineHistory(prompt: string): ExecutionContinuationEnvelope | undefined {
  return [...prompt.matchAll(/```text\n([^]*?)\n```/g)]
    .map(match => { try { return JSON.parse(match[1]); } catch { return null; } })
    .find(value => Array.isArray(value?.messages));
}

describe("C2 fresh own-history reference PostgreSQL cells", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: Db;
  let heartbeat: ReturnType<typeof heartbeatService>;
  let home: ReturnType<typeof createIsolatedTestHome>;
  const previousHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    home = createIsolatedTestHome();
    process.env.PAPERCLIP_HOME = home.home;
    // Deliberately no unsupported-platform skip: missing PostgreSQL is a failed
    // prerequisite, not a green or silently missing acceptance cell.
    temporary = await startEmbeddedPostgresTestDatabase("tfh-fresh-cells-");
    db = createDb(temporary.connectionString);
    heartbeat = heartbeatService(db);
  }, 120_000);
  afterAll(async () => {
    await closeIdleWarmNativeSessionsForRestart();
    await heartbeat?.drainActiveRunExecutions();
    await db?.$client.end({ timeout: 1 });
    await temporary?.cleanup();
    home?.cleanup();
    if (previousHome === undefined) delete process.env.PAPERCLIP_HOME;
    else process.env.PAPERCLIP_HOME = previousHome;
  }, 60_000);

  async function seed(cell: string, chat = false) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: `TEST ${cell}`, issuePrefix: `T${companyId.slice(0, 6)}`,
      defaultResponsibleUserId: "local-board" });
    const [agent] = await db.insert(agents).values({ id: agentId, companyId, name: "Fabricated history reader", adapterType: "paperclip_runner",
      status: "running", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).returning();
    const [issue] = await db.insert(issues).values({ id: issueId, companyId, title: `Answer ${cell}`, description: "Answer the current fabricated task.",
      status: "in_progress", assigneeAgentId: agentId, responsibleUserId: "local-board",
      ...(chat ? { conversationAgentId: agentId, conversationUserId: "local-board", conversationState: "active" } : {}) }).returning();
    return { cell, companyId, agentId, issueId, agent, issue, chat, sessionId: randomUUID(), workspaceId: randomUUID(), runnerId: randomUUID() };
  }
  type Fixture = Awaited<ReturnType<typeof seed>>;

  async function addComments(f: Fixture, count: number, bytes: number, offset: number, structured: boolean) {
    const values = Array.from({ length: count }, (_, index) => ({ companyId: f.companyId, issueId: f.issueId,
      authorType: "user" as const, authorUserId: "local-board",
      body: body(Math.floor(bytes / count) + Number(index < bytes % count), offset + index, structured) }));
    await db.insert(issueComments).values(values);
  }

  const ports = new Map<string, { core: DurablePrpControlPlane;
    capture: { text?: string; bytes?: number; envelopeBytes?: number; guardCause?: unknown; accepted: number } }>();

  // The provider event iterator waits for the real guarded startTurn; a refused
  // command emits no answer. close settles that wait, including failed startup.
  function controlledProvider(f: Fixture, runId: string, runnerId: string,
    contract: typeof completionContracts.$inferSelect, resumed: boolean,
    capture: { text?: string; bytes?: number; envelopeBytes?: number; guardCause?: unknown; accepted: number }) {
    const identity = { companyId: f.companyId, agentId: f.agentId, issueId: f.issueId, runId, sessionId: f.sessionId };
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: false, structuredResult: true };
    const core = new DurablePrpControlPlane({ stateDirectory: mkdtempSync(join(tmpdir(), "tfh-command-")),
      identity: { runnerInstanceId: runnerId, environmentLeaseId: `lease-${runId}`, runId, normalizedSessionId: f.sessionId,
        turnId: `turn-${runId}`, itemId: `answer-${runId}` },
      expectedRunnerVersion: "tfh-provider-fixture", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
    guardNativeTurnCommands(core);
    ports.set(runId, { core, capture });
    let release!: (accepted: boolean) => void;
    let ready = new Promise<boolean>(resolve => { release = resolve; });
    let completed = false;
    let providerRun = runId;
    let turnId = `turn-${runId}`;
    let providerResumed = resumed;
    const providerSessionId = `tfh-provider-${f.issueId}`;
    const event = (seq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown> = {}): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${providerRun}:${seq}`, sourceSeq: seq, sourceInstanceId: runnerId,
      sourceKind: "runner", runId: providerRun, normalizedSessionId: f.sessionId, turnId, eventType, schemaVersion: 1, priority: 0,
      emittedAt: new Date().toISOString(), payload,
    });
    const session: NativeSession = {
      identity: () => ({ ...identity, runId: providerRun }), capabilities: async () => capabilities,
      attachRun: async ({ identity: next }: { identity: { runId: string } }) => {
        providerRun = next.runId; turnId = `turn-${providerRun}`; completed = false; providerResumed = true;
        ready = new Promise<boolean>(resolve => { release = resolve; });
      },
      async *events() {
        if (!await ready) return;
        yield event(1, providerResumed ? "session.resumed" : "session.started", { providerSessionId });
        yield event(2, "turn.started");
        yield event(3, "turn.accepted");
        yield { ...event(4, "item.completed", { kind: "agentMessage", channel: "final", text: answer }), itemId: `answer-${providerRun}` };
        completed = true;
        yield event(5, "turn.completed");
      },
      startTurn: async (turn: { message: { text: string } }) => {
        const { core: currentCore, capture } = ports.get(providerRun)!;
        capture.text = turn.message.text;
        const envelope = JSON.parse(turn.message.text);
        capture.envelopeBytes = commandEnvelopeBytes(envelope);
        try {
          // The shell, JSON escaping and guard are production code. Passing a
          // stable command id makes the guard's shell measurement reproducible.
          const command = currentCore.queueCommand("turn.start", { text: turn.message.text, turnId }, `command-${providerRun}`, false);
          capture.bytes = Buffer.byteLength(JSON.stringify(command));
          capture.accepted++;
          release(true);
          return { turnId };
        } catch (error) {
          capture.guardCause = nativePromptCauseFromError(error);
          release(false);
          throw error;
        }
      },
      result: async () => completed ? { turnId, result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: answer,
        completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: true,
          criteria: (contract.contractJson as { criteria: Array<{ id: string }> }).criteria.map(criterion => ({ criterionId: criterion.id,
            status: "satisfied" as const, evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed",
          reportedWorkDisposition: "done", issueCompletionDisposition: "done" } } : null,
      snapshot: async () => ({ backendKind: "mock", sessionId: f.sessionId, identity: { ...identity, runId: providerRun },
        providerSessionId, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { release(false); },
    };
    const backend: NativeSessionBackend = {
      descriptor: async () => ({ kind: "mock", name: "tfh-controlled-provider", version: "1", capabilities,
        runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }),
      openSession: async () => session,
      recoverSession: async () => ({ recovered: true, session }),
    };
    return { backend, core };
  }

  async function run(f: Fixture, options: { fresh?: boolean; keepWarm?: boolean; record?: string; matched?: boolean; preview?: boolean } = {}) {
    const [pointer] = await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.agentId, f.agentId), eq(agentTaskSessions.taskKey, f.issueId)));
    const resumed = !options.preview && !options.fresh && Boolean(pointer);
    if (options.fresh) f.sessionId = randomUUID();
    const runId = randomUUID(), runnerId = f.runnerId;
    const [runRow] = await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId,
      nativeSessionId: f.sessionId, runnerInstanceId: runnerId, status: "running", contextSnapshot: { issueId: f.issueId }, startedAt: new Date() }).returning();
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, f.issueId));
    const prep = createHeartbeatRunPreparation(db);
    const sourceRows = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const latestPerson = sourceRows.filter(comment => comment.authorType === "user" && !comment.createdByRunId)
      .sort((a, b) => a.createdAt.getTime() - b.createdAt.getTime() || a.id.localeCompare(b.id)).at(-1);
    const context: Record<string, unknown> = { issueId: f.issueId,
      wakeReason: options.matched ? "issue_commented" : "issue_execution_promoted",
      ...(options.matched ? { wakeCommentId: latestPerson!.id, wakeCommentIds: [latestPerson!.id] } : {}),
      ...(f.chat ? { conversationSessionGeneration: f.issue.conversationSessionGeneration } : {}) };
    const issueContext = await prep.getIssueExecutionContext(f.companyId, f.issueId);
    await prepareHeartbeatTaskContext(db, { run: runRow, agent: f.agent,
      task: { issueRef: f.issue, issueContext, context, taskSession: pointer ?? null },
      policy: { trustPreset: { kind: "standard" }, experimentalInstanceSettings: {} },
      services: { issuesSvc: issueService(db), getPinnedSkillTestContext: prep.getPinnedSkillTestContext } });
    // Context is prepared from the immutable source pointer BEFORE session
    // selection/reset, as heartbeat's task-context -> session boundary does.
    // Both matched arms therefore give the budgeter IDENTICAL raw read state;
    // the production budgeter's explicit fresh target revokes its authority.
    if (options.fresh) {
      const reset = await heartbeat.resetRuntimeSession(f.agentId, { taskKey: f.issueId });
      expect(reset).not.toBeNull();
      expect(await db.select().from(agentTaskSessions).where(and(eq(agentTaskSessions.agentId, f.agentId),
        eq(agentTaskSessions.taskKey, f.issueId)))).toHaveLength(0);
    }
    const sessionPrep = await prepareHeartbeatSession(db, { run: runRow, agent: f.agent,
      task: { context, issueRef: f.issue, issueContext: null, taskProjectContext: null, workspaceProjectContext: null,
        wakeCommentId: null, acceptedPlanContinuationWake: false, acceptedPlanWakeRoutingDecision: null },
      session: { taskSession: null, taskSessionDecodedParams: null, explicitResumeSessionParams: null, explicitResumeSessionDisplayId: null,
        sessionCodec: getAdapterSessionCodec(f.agent.adapterType) },
      config: { runtimeConfig: f.agent.adapterConfig!, agentIdentity: undefined, issueAssigneeOverrides: null, originalAiIssueOverrides: null,
        managedAiRuntime: undefined, aiBinding: undefined, requestedAiBinding: undefined,
        secretManifest: [], runtimeSkillEntries: [], routineEnvContext: { env: null } },
      workspace: { requestedExecutionWorkspaceMode: "shared_workspace", effectiveExecutionWorkspaceMode: "shared_workspace",
        projectExecutionWorkspacePolicy: null, issueExecutionWorkspaceSettings: null, executionPolicy: {} as never,
        requestedReusableExecutionWorkspaceConfig: null, reusableExistingExecutionWorkspace: null },
      environment: { environmentResolution: { environmentId: null, source: "default" }, selectedEnvironmentId: null, selectedEnvironmentForConfig: null },
      getLatestAgentConfigRevision: async (companyId, agentId) => {
        const [revision] = await db.select({ id: agentConfigRevisions.id,
          changedKeys: agentConfigRevisions.changedKeys, createdAt: agentConfigRevisions.createdAt })
          .from(agentConfigRevisions).where(and(eq(agentConfigRevisions.companyId, companyId), eq(agentConfigRevisions.agentId, agentId)))
          .orderBy(desc(agentConfigRevisions.createdAt), desc(agentConfigRevisions.id)).limit(1);
        return revision ?? null;
      } });
    await prepareNativeHeartbeatRun({ db, run: runRow, issue: f.issue, environmentLeaseId: `lease-${runId}` });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, f.issueId));
    await db.insert(nativeRunFinalizations).values({ companyId: f.companyId, issueId: f.issueId, runId, phase: "observed" });
    const before = structuredClone(context.executionContinuation) as ExecutionContinuationEnvelope | null;
    const buildInput: Parameters<typeof buildNativeExecutionInput>[0] = { companyId: f.companyId, agentId: f.agentId, runId, provider: "pi_rpc",
      normalizedSessionId: f.sessionId, resumedSession: resumed, continuationProviderSessionId: pointer?.sessionDisplayId,
      sessionContinuity: "continuous", conversationMode: f.chat, issue: f.issue,
      taskPrompt: String(context.paperclipTaskMarkdownAssignment ?? context.paperclipTaskMarkdown ?? f.issue.description),
      wakePayload: context.paperclipWake, boundCommandBytes: true,
      continuationReadState: context.nativeContinuationReadState as NativeContinuationReadState,
      onContinuationBudgeted: bounded => {
        Object.assign(context.executionContinuation as object, bounded);
        (context.paperclipWake as Record<string, unknown>).executionContinuation = bounded;
      },
      // Full-render continued control intentionally omits previousTurn; this
      // exercises the already-read cut, not only the cheap resume-delta road.
      lifecyclePolicy: options.keepWarm ? { mode: "warm", idleTimeoutMs: 60_000 } : { mode: "per_turn", idleTimeoutMs: null },
      workspace: { id: f.workspaceId, cwd: tmpdir(), repoUrl: null, repoRef: null, branchName: null },
      runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: contract.schemaVersion, contract: contract.contractJson as never } };
    // A same-input unbounded rendering is an exact-byte control for the cases
    // whose whole thread must remain inline. Capture it BEFORE in-place cuts.
    const immutableInput = structuredClone({ caller: "buildNativeExecutionInput -> executePaperclipNativeSession",
      taskPrompt: buildInput.taskPrompt, wakePayload: buildInput.wakePayload, continuationReadState: buildInput.continuationReadState,
      workspace: buildInput.workspace, lifecyclePolicy: buildInput.lifecyclePolicy,
      completionContract: buildInput.completionContract, runtimeContext: buildInput.runtimeContext });
    const wholeControl = buildNativeExecutionInput({ ...buildInput, boundCommandBytes: false,
      wakePayload: structuredClone(buildInput.wakePayload) });
    if (options.preview) {
      const measured = nativeTurnCommandBytes("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(wholeControl)) });
      await db.delete(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
      await db.update(issues).set({ executionRunId: null }).where(eq(issues.id, f.issueId));
      await db.delete(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      return { measured, before } as any;
    }
    let execution;
    try { execution = buildNativeExecutionInput(buildInput); }
    catch (error) {
      if (options.record) { evidence(options.record, { stage: "preparation", error: String(error), cause: nativePromptCauseFromError(error), sourceMessages: before?.messages.length });
        artifact(options.record, { before, immutableInput, error: String(error), cause: nativePromptCauseFromError(error) }); }
      throw error;
    }
    const knownBytes = commandEnvelopeBytes(resumed
      ? buildNativeModelEnvelope(execution, { resumedSession: true }) : buildNativeModelEnvelope(execution));
    await db.update(heartbeatRuns).set({ contextSnapshot: context, runnerProfileJson: { nativeExecutionInput: execution } }).where(eq(heartbeatRuns.id, runId));
    const capture: { text?: string; bytes?: number; envelopeBytes?: number; guardCause?: unknown; accepted: number } = { accepted: 0 };
    const provider = controlledProvider(f, runId, runnerId, contract, resumed, capture);
    let handoff: string | null = null;
    let handoffLimit: number | undefined;
    let result: unknown, failure: unknown;
    try {
      result = await executePaperclipNativeSession({ db, execution, runnerInstanceId: runnerId, adapterType: "paperclip_runner",
        taskSessionPublication: { taskKey: f.issueId, adapterType: "paperclip_runner", sessionParamsJson: { sessionId: f.sessionId } },
        backend: provider.backend, turnTimeoutMs: 20_000,
        getFreshSessionHandoff: async maxBytes => {
          handoffLimit = maxBytes;
          handoff = await sessionPrep.getFreshSessionHandoff!(maxBytes);
          return handoff;
        } });
      // heartbeat normally writes this after executor returns (as in the
      // closing-tail integration harness); failure/block writes are executor's.
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
    } catch (error) { failure = error; }
    finally { await provider.core.stop(); }
    const [savedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const [savedIssue] = await db.select().from(issues).where(eq(issues.id, f.issueId));
    const [owner] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
    const comments = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    const row = { runId, resumed, freshMethod: options.fresh ? "heartbeat.resetRuntimeSession(taskKey)" : null,
      sourceComments: before?.messages.length ?? comments.filter(c => c.createdByRunId !== runId).length,
      sourceBodyBytes: before?.messages.reduce((sum, message) => sum + Buffer.byteLength(message.body), 0)
        ?? sourceRows.reduce((sum, comment) => sum + Buffer.byteLength(comment.body), 0),
      rawReadIds: (context.nativeContinuationReadState as NativeContinuationReadState | undefined)?.readCommentIds.length ?? 0,
      readIds: nativeContinuationReadState(context.nativeContinuationReadState, resumed
        ? { nativeSessionId: f.sessionId, providerSessionId: pointer?.sessionDisplayId ?? null } : null).readCommentIds.length,
      omitted: ((context.executionContinuation as ExecutionContinuationEnvelope | null)?.coverage as NativeContinuationCoverage | undefined)?.omitted?.length ?? 0,
      knownBytes, commandBytes: capture.bytes ?? null, envelopeBytes: capture.envelopeBytes ?? null,
      guardCause: capture.guardCause ?? null, accepted: capture.accepted,
      handoffLimit, handoffBytes: handoff ? commandTextBytes(handoff) : 0,
      error: failure instanceof Error ? failure.message : failure ? String(failure) : null,
      runStatus: savedRun.status, issueStatus: savedIssue.status, phase: owner.phase, failureCode: owner.failureCode,
      answered: comments.some(c => c.createdByRunId === runId && c.body === answer),
    };
    if (options.record) {
      evidence(options.record, row);
      artifact(options.record, { row, before, savedContext: savedRun.contextSnapshot, handoff,
        execution, immutableInput, wholeControlEnvelope: buildNativeModelEnvelope(wholeControl),
        finalEnvelope: capture.text ? JSON.parse(capture.text) : null });
    }
    return { row, failure, result, before, context, handoff, capture, execution, savedRun, wholeControl, immutableInput };
  }


  async function ownThread(cell: string, target: number) {
    const f = await seed(cell);
    await addComments(f, 4, 4_000, 0, false);
    const initial = await run(f, { keepWarm: true });
    expect(initial.row.answered).toBe(true);
    // Entirely fabricated receipt data, NOT an outside action or read witness.
    // Its unknown operation is deliberately preserved by existing A policy.
    await db.update(heartbeatRuns).set({ resultJson: { ...(initial.savedRun.resultJson ?? {}), apiToolReceipts: {
      synthetic: { state: "completed", operationId: "synthetic/unknown", result: { note: "Invented protected receipt", body: "r".repeat(161_000) } },
    } } }).where(eq(heartbeatRuns.id, initial.row.runId));
    const initialBodyBytes = target < 522_240 ? 1_800 : 2_300;
    let adjustableId = "";
    for (let batch = 0; batch < 8; batch++) {
      const inserted = await db.insert(issueComments).values(Array.from({ length: batch === 7 ? 16 : 19 }, (_, index) => ({
        companyId: f.companyId, issueId: f.issueId, authorType: "agent" as const, authorAgentId: f.agentId,
        createdByRunId: initial.row.runId, body: body(initialBodyBytes, batch * 19 + index, false),
      }))).returning();
      adjustableId ||= inserted[0].id;
      const turn = await run(f, { keepWarm: true });
      expect(turn.failure, JSON.stringify(turn.row)).toBeUndefined();
      expect(turn.row.answered).toBe(true);
    }
    const preview = await run(f, { preview: true });
    const beforeBytes = preview.measured as number;
    const desired = target - 400;
    const adjusted = initialBodyBytes + desired - beforeBytes;
    expect(adjusted).toBeGreaterThan(100);
    expect(adjusted).toBeLessThan(100_000);
    await db.update(issueComments).set({ body: body(adjusted, 0, false), updatedAt: new Date() }).where(eq(issueComments.id, adjustableId));
    const calibrated = await run(f, { keepWarm: true });
    expect(calibrated.row.answered).toBe(true);
    await closeIdleWarmNativeSessionsForRestart();
    const finalPreview = await run(f, { preview: true });
    const source = finalPreview.before as ExecutionContinuationEnvelope;
    expect(source.messages).toHaveLength(163);
    expect(source.messages.filter(m => m.authorType === "user")).toHaveLength(4);
    expect(source.messages.filter(m => m.authorType === "agent" && m.authorId === f.agentId)).toHaveLength(159);
    expect(Math.abs(finalPreview.measured - target)).toBeLessThan(1_000);
    const personContribution = source.messages.filter(m => m.authorType === "user").reduce((s,m) => s + commandTextBytes(JSON.stringify(m)), commandTextBytes(f.issue.description!));
    expect(personContribution).toBeLessThan(100_000);
    evidence(`${cell}-allocation`, { target, composedBytes: finalPreview.measured, personContribution, ownMessages: 159,
      personMessages: 4, adjusted, adjustableId, receiptBytes: Buffer.byteLength(JSON.stringify(source.completedActions)), beforeCalibrationBytes: beforeBytes });
    return f;
  }

  async function cloneArms(f: Fixture, check: (fresh: Awaited<ReturnType<typeof run>>, arm: string) => Promise<void>) {
    const sourceUrl = new URL(temporary.connectionString), adminUrl = new URL(sourceUrl); adminUrl.pathname = "/postgres";
    const sourceName = decodeURIComponent(sourceUrl.pathname.slice(1));
    const names = ["continued", "fresh"].map(arm => `c2_${randomUUID().replaceAll("-", "")}_${arm}`);
    const admin = createDb(adminUrl.toString());
    await closeIdleWarmNativeSessionsForRestart(); await heartbeat.drainActiveRunExecutions(); await db.$client.end({ timeout: 1 });
    try {
      for (const name of names) await admin.$client.unsafe(`CREATE DATABASE "${name}" TEMPLATE "${sourceName.replaceAll('"', '""')}"`);
      for (const [index, name] of names.entries()) {
        const url = new URL(sourceUrl); url.pathname = `/${name}`; db = createDb(url.toString()); heartbeat = heartbeatService(db);
        const arm = index ? "fresh" : "continued";
        try {
          const outcome = await run({ ...f }, { fresh: Boolean(index), keepWarm: true, matched: true, record: `${f.cell}-${arm}` });
          await check(outcome, arm);
        } finally { await closeIdleWarmNativeSessionsForRestart(); await heartbeat.drainActiveRunExecutions(); await db.$client.end({ timeout: 1 }); }
      }
    } finally {
      for (const name of names) await admin.$client.unsafe(`DROP DATABASE IF EXISTS "${name}"`);
      await admin.$client.end({ timeout: 1 }); db = createDb(sourceUrl.toString()); heartbeat = heartbeatService(db);
    }
  }

  it("F7 ANSWERED with references, F7-c unchanged and F4 references are never read", async () => {
    const f = await ownThread("F7", 600_000);
    let originalInput: unknown, originalSource: unknown;
    await cloneArms(f, async (outcome, arm) => {
      if (arm === "continued") {
        originalInput = outcome.immutableInput; originalSource = outcome.before;
        expect(outcome.row.answered).toBe(true);
        return;
      }
      expect(outcome.immutableInput).toEqual(originalInput);
      expect(outcome.before).toEqual(originalSource);
      expect(outcome.row.answered).toBe(true);
      expect(outcome.row.commandBytes).toBeLessThan(522_240);
      const saved = outcome.savedRun.contextSnapshot!.executionContinuation as ExecutionContinuationEnvelope;
      const refs = (saved.coverage as any).byReference as Array<{id:string; revision:string}>;
      expect(refs?.length).toBeGreaterThan(0);
      const sent = JSON.parse(outcome.capture.text!).task.prompt as string;
      expect(sent).toContain(`${refs.length} earlier messages`);
      expect(sent).toContain("not read"); expect(sent).toContain("call_api");
      expect(sent).toContain("GET /api/issues/{id}/comments/{commentId}");
      expect(sent).toContain(f.issue.description!);
      const inline = inlineHistory(sent)!;
      expect(inline.messages).toEqual(saved.messages);
      expect((inline.coverage as any).byReference).toBeUndefined(); // bounded provider metadata; full revision list saved only
      const sourceMessages = outcome.before!.messages as ExecutionContinuationEnvelope["messages"];
      expect(inline.messages.filter(m => m.authorType === "user")).toEqual(sourceMessages.filter(m => m.authorType === "user"));
      const leftOut = sourceMessages.filter(m => refs.some(r => r.id === m.id));
      expect(leftOut.every(m => m.authorType === "agent" && m.authorId === f.agentId)).toBe(true);
      expect(leftOut.every(m => !saved.messages.some(s => s.id === m.id))).toBe(true);
      expect((saved.coverage as any).omitted ?? []).toHaveLength(0);
      const newestRetained = saved.messages.filter(m => m.authorType === "agent");
      expect(newestRetained.length).toBeGreaterThan(0);
      expect(Math.max(...leftOut.map(m => Date.parse(m.createdAt)))).toBeLessThanOrEqual(Math.min(...newestRetained.map(m => Date.parse(m.createdAt))));
      const again = await run({ ...f, sessionId: outcome.execution.session.normalizedSessionId! }, { keepWarm: true, record: "F4-continued" });
      expect(again.row.answered).toBe(true);
      const readIds = (again.context.nativeContinuationReadState as NativeContinuationReadState).readCommentIds;
      expect(refs.every(r => !readIds.includes(r.id))).toBe(true);
      const againSaved = again.savedRun.contextSnapshot!.executionContinuation as ExecutionContinuationEnvelope;
      expect(againSaved.messages.some(m => refs.some(r => r.id === m.id))).toBe(false);
      expect((againSaved.coverage as any).byReference).toEqual(refs);
      evidence("F4-authority", { referenced: refs.length, read: readIds.length, referencesMarkedRead: refs.filter(r => readIds.includes(r.id)).length });
      const [edited, deleted] = refs;
      await db.update(issueComments).set({ body: "Invented edited own history is new evidence.", updatedAt: new Date() }).where(eq(issueComments.id, edited.id));
      await db.update(issueComments).set({ deletedAt: new Date(), updatedAt: new Date() }).where(eq(issueComments.id, deleted.id));
      const changed = await run({ ...f, sessionId: outcome.execution.session.normalizedSessionId! }, { keepWarm: true, record: "F4-edited-deleted" });
      expect(changed.row.answered).toBe(true);
      const changedSaved = changed.savedRun.contextSnapshot!.executionContinuation as ExecutionContinuationEnvelope;
      expect(changedSaved.messages.find(m => m.id === edited.id)?.body).toBe("Invented edited own history is new evidence.");
      expect(changedSaved.messages.find(m => m.id === deleted.id)?.deleted).toBe(true);
      expect((changedSaved.coverage as any).byReference.some((r: any) => r.id === edited.id || r.id === deleted.id)).toBe(false);
      expect((changed.context.nativeContinuationReadState as NativeContinuationReadState).readCommentIds).not.toContain(edited.id);
      expect((changed.context.nativeContinuationReadState as NativeContinuationReadState).readCommentIds).not.toContain(deleted.id);
    });
  }, 180_000);

  it("F7-under ANSWERED WITHOUT any reference at 515,000 composed bytes", async () => {
    const f = await ownThread("F7-under", 515_000);
    await cloneArms(f, async (outcome, arm) => {
      expect(outcome.row.answered).toBe(true);
      if (arm !== "fresh") return;
      const saved = outcome.savedRun.contextSnapshot!.executionContinuation as ExecutionContinuationEnvelope;
      expect((saved.coverage as any).byReference ?? []).toHaveLength(0);
      expect(saved.messages).toEqual(outcome.before!.messages);
      const prompt = JSON.parse(outcome.capture.text!).task.prompt;
      expect(inlineHistory(prompt)!.messages).toEqual(outcome.before!.messages);
      const unchanged = buildNativeModelEnvelope(outcome.wholeControl);
      if (outcome.handoff) unchanged.task.prompt = `${outcome.handoff}\n\n${unchanged.task.prompt}`;
      expect(outcome.capture.text).toBe(JSON.stringify(unchanged));
      expect(outcome.row.commandBytes).toBeLessThan(522_240);
    });
  }, 180_000);

  it("F2 policy refuses once with a plain sentence; original ANSWERED criterion NOT met by ruling", async () => {
    const f = await seed("F2-policy");
    await addComments(f, 150, 636_808, 0, true);
    const before = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    let failure: unknown;
    const providerPortsBefore = ports.size;
    try { await run(f, { fresh: true, record: "F2-policy" }); } catch (error) { failure = error; }
    expect(String(failure)).toContain("native_turn_prompt_exceeds_command_bound");
    expect(String(failure)).toContain("unread messages");
    expect(String(failure)).toContain("Saved messages and answers are kept.");
    const after = await db.select().from(issueComments).where(eq(issueComments.issueId, f.issueId));
    expect(after).toEqual(before);
    expect(after.reduce((s,m) => s + Buffer.byteLength(m.body),0)).toBe(636_808);
    evidence("F2-policy-outcome", { attempts: 1, providerTurns: ports.size - providerPortsBefore, personBodies: 636_808, originalAnswered: "NOT met by ruling o-BGH (1)", error: String(failure) });
  }, 60_000);
});
