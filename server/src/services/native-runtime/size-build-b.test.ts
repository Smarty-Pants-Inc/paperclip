import { createHash, randomUUID } from "node:crypto";
import { readFileSync, writeFileSync } from "node:fs";
import { stripTypeScriptTypes } from "node:module";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { and, eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, authUsers, companies, createDb, heartbeatRuns, issueComments, issues, issueThreadInteractions,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "@paperclipai/db";
import { buildNativeModelEnvelope, executeNativeSession, type NativeSession } from "../../vendor/paperclip-runner/index.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { claimFirstTurnQueuedInput, readFirstTurnQueuedInputReceipt } from "./first-turn-queued-input.js";
import { assertNativeQueuedTurnBound, assertNativeTurnCommandBound, commandTextBytes, guardNativeTurnCommands,
  nativeQueuedTurnCompositionMeasured, nativeQueuedTurnUpperBound, NativeTurnPromptExceedsCommandBoundError,
  NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES, NATIVE_TURN_COMMAND_MAX_BYTES,
  NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND, nativeSessionHandoffMaxBytes } from "./native-turn-budget.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { deliveredQueuedCommentIds } from "../queued-comment-delivery.js";

// Execute the exact production closure, not a copied selection or validator.
// This isolates host/sandbox startup, not the unit under test or its DB path.
const executorPath = new URL("./native-session-executor.ts", import.meta.url);
const executorSource = readFileSync(executorPath, "utf8");
const marker = "getFirstTurnQueuedInput: async";
const start = executorSource.indexOf(marker), end = executorSource.indexOf(",\n            getUnreadSteeredMessages:", start);
if (start < 0 || end < 0 || executorSource.indexOf(marker, start + 1) >= 0) throw new Error("ambiguous production seal callback");
const closure = executorSource.slice(start + "getFirstTurnQueuedInput: ".length, end);
if (!closure.includes("claimFirstTurnQueuedInput(input.db")) throw new Error("production seal callback not found");
// Execute the production invocation preamble and its existing handoff/attachment
// callbacks as well. This is the only harness adaptation from builder B: Runner
// receives no new callback argument and the production prepared-input expression runs.
const runStart = executorSource.lastIndexOf("        const runExecution = async () =>", start);
const stateStart = executorSource.lastIndexOf('        let turnAttachmentPrompt = "", turnHandoff = "";', runStart);
const callStart = executorSource.indexOf("executeNativeSession({", runStart);
const callbackStart = executorSource.indexOf("            getFreshSessionHandoff:", callStart);
const inputStart = executorSource.indexOf("            input: ", end);
const inputEnd = executorSource.indexOf(",\n            startup:", inputStart);
const block = executorSource.slice(runStart, callStart).includes("return ");
const preamble = executorSource.slice(!block && stateStart > runStart - 150 ? stateStart : runStart, callStart);
const executed = preamble + "executeNativeSession({ ...runnerOptions,\n" + executorSource.slice(callbackStart, end) + ",\n" + executorSource.slice(inputStart, inputEnd) + " });" + (block ? " };" : "") + "\nreturn runExecution;";
if (process.env.BUILDER_B_OUT) writeFileSync(`${process.env.BUILDER_B_OUT}/${process.env.BUILDER_B_LABEL}-executed-closure.ts`, executed + "\n");
console.info(JSON.stringify({ executorSha256: createHash("sha256").update(executorSource).digest("hex"), callbackSha256: createHash("sha256").update(closure).digest("hex"), executedSha256: createHash("sha256").update(executed).digest("hex") }));
const compiled = stripTypeScriptTypes(`const factory = () => { ${executed} };`);
function productionInvocation(bindings: Record<string, unknown>): () => Promise<any> {
  return new Function(...Object.keys(bindings), compiled + "\nreturn factory();")(...Object.values(bindings));
}

const support = await getEmbeddedPostgresTestSupport();
// Unlike a skip, unsupported Postgres cannot produce a false green here.
if (!support.supported) throw new Error(`real Postgres required: ${JSON.stringify(support)}`);
const USER = "builder-b-owner";
const CAPTURED = "BUILDER_B_COMMAND_CAPTURED";
const controlHashes: Record<string, string> = {};
describe("builder B actual Runner selection + production pre-seal closure + real Postgres", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-size-build-b-");
    db = createDb(database.connectionString);
    await db.insert(authUsers).values({ id: USER, name: "Builder B owner", email: "builder-b@example.test", createdAt: new Date(), updatedAt: new Date() });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    if (process.env.BUILDER_B_OUT) writeFileSync(`${process.env.BUILDER_B_OUT}/${process.env.BUILDER_B_LABEL}-controls.json`, JSON.stringify(controlHashes, null, 2) + "\n");
    await db?.$client.end(); await database?.cleanup();
  });
  async function seed(body?: string, handback = false) {
    const [company] = await db.insert(companies).values({ name: "Builder B", issuePrefix: `B${randomUUID().slice(0, 4)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Builder B", adapterType: "paperclip_runner" }).returning();
    const issueId = randomUUID(), runId = randomUUID();
    const f = { companyId: company.id, agentId: agent.id, issueId, runId };
    await db.insert(heartbeatRuns).values({ id: runId, companyId: f.companyId, agentId: f.agentId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", responsibleUserId: USER, startedAt: new Date(), contextSnapshot: { issueId } });
    await db.insert(issues).values({ id: issueId, companyId: f.companyId, title: "Builder B", status: "in_progress", assigneeAgentId: f.agentId, executionRunId: runId });
    let commentId: string | undefined;
    if (body !== undefined) {
      const [comment] = await db.insert(issueComments).values({ companyId: f.companyId, issueId, authorType: "user", authorUserId: USER, body }).returning();
      commentId = comment.id;
      await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation", reason: "issue_execution_deferred",
        status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: USER,
        payload: { issueId, commentId, ...(handback ? { preDispatchInputOnly: true } : {}),
          _paperclipWakeContext: { issueId, wakeReason: "issue_commented", wakeCommentId: commentId, wakeCommentIds: [commentId] } } });
    }
    return { ...f, commentId };
  }
  const run = async (f: { runId: string }) => (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.runId)))[0]!;
  function execution(f: Awaited<ReturnType<typeof seed>>, delta: string | null, promptBytes = 636871,
    extra: Partial<Parameters<typeof buildNativeExecutionInput>[0]> = {}) {
    const value = buildNativeExecutionInput({ ...f, boundCommandBytes: false, normalizedSessionId: "builder-b-session", resumedSession: true,
      provider: "pi_rpc", issue: { id: f.issueId, identifier: "B-1", title: "Builder B", description: null, workMode: "standard" },
      taskPrompt: "u".repeat(promptBytes), wakePayload: { reason: "issue_commented" },
      workspace: { id: "workspace", cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
      completionContract: { id: "contract", sha256: "a".repeat(64), schemaVersion: "paperclip.run-result.v1",
        contract: { revision: "1", objective: "Answer", criteria: [{ id: "output", requirement: "Answer" }] } }, ...extra });
    return { ...value, continuationPrompt: delta };
  }
  async function submit(f: Awaited<ReturnType<typeof seed>>, executionInput: ReturnType<typeof execution>, options: {
    guarded?: boolean; attachment?: string; measured?: boolean; recovered?: boolean; checkpointRecovery?: boolean; runnerInput?: ReturnType<typeof execution>; handoff?: string; reInvoke?: boolean;
  } = {}) {
    const sent: string[] = [], measurements: Array<{ schema: unknown; bytes: number }> = [];
    const snapshotIdentity = { ...f, sessionId: "builder-b-session" };
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: true, structuredResult: true };
    const session: NativeSession = {
      identity: () => snapshotIdentity, async capabilities() { return capabilities; }, async attachRun() {}, async *events() {},
      async startTurn(turn) { assertNativeTurnCommandBound("turn.start", { text: turn.message.text }); sent.push(turn.message.text); throw new Error(CAPTURED); },
      async result() { return null; }, async close() {},
      async snapshot() { return { backendKind: "mock", sessionId: "builder-b-driver", identity: snapshotIdentity,
        providerSessionId: "builder-b-provider", cursor: null, activeTurnId: null, pendingRuntimeRequests: [], lineage: [], workingDirectory: "/workspace" }; },
    };
    const checkpoint = { backendKind: "mock" as const, driverKind: "pi_rpc", sessionId: "builder-b-driver", identity: snapshotIdentity,
      providerSessionId: "builder-b-provider", cursor: "0", activeTurnId: null, terminalTurns: [], semanticResult: null, pendingRuntimeRequests: [], lineage: [] };
    const backend = { finalGuardInstalled: options.guarded === true,
      async recoverSession() { return { recovered: true as const, session }; },
      nativeTurnBudgetAdditions: () => options.measured === false ? undefined : { workingDirectory: "/workspace" },
      async descriptor() { return { kind: "mock" as const, name: "builder-b-external-provider-port", version: "1", capabilities,
        runtimeContextCapabilities: { instructions: "native" as const, skills: "native" as const, mcp: "native" as const } }; }, async openSession() { return session; } };
    const hostInput = { db, execution: { binding: f },
      getFreshSessionHandoff: options.handoff === undefined ? undefined : async () => options.handoff!,
      prepareAttachmentPrompt: options.attachment === undefined ? undefined : async () => options.attachment! };
    const runnerOptions: any = { backend,
      ...(options.recovered === false || options.checkpointRecovery ? {} : { existingSession: session }),
      controlPlane: { async loadSessionCheckpoint() { return options.checkpointRecovery ? checkpoint : null; },
        async openRun() {}, async checkpointSession() {}, async appendEvent(event: any) { return { cursor: event.sourceSeq, highestContiguousSourceSeq: event.sourceSeq, disposition: "committed" as const }; },
        async replayEvents() { return { events: [], highestContiguousSourceSeq: 0 }; }, async completeRun() {} },
      runnerInstanceId: "builder-b-runner", controlPlaneInstanceId: "builder-b-controller" };
    const invoke = productionInvocation({ input: hostInput, runnerExecution: executionInput, executeNativeSession, runnerOptions,
      runnerdBackend: { prepareRetryInput: async () => options.runnerInput ?? executionInput }, existingWarmSession: undefined, nativeSessionHandoffMaxBytes, NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES,
      persistedWarmSession: false, turnBudgetBackend: backend, turnAttachmentPrompt: options.attachment ?? "", turnHandoff: "",
      claimFirstTurnQueuedInput, buildNativeModelEnvelope, assertNativeQueuedTurnBound: (id: string, envelope: object, text: string | null, additions: any) => {
        measurements.push({ schema: (envelope as any).schema, bytes: nativeQueuedTurnUpperBound(id, envelope, text, additions) });
        return assertNativeQueuedTurnBound(id, envelope, text, additions);
      }, nativeQueuedTurnCompositionMeasured, NativeTurnPromptExceedsCommandBoundError, and, eq, sql, issues, heartbeatRuns,
      record: (v: unknown) => typeof v === "object" && v !== null && !Array.isArray(v) ? v : {},
      settleStartupStop: () => { throw new Error("unexpected stop branch"); }, NativeCancellationPendingRecoveryError: Error,
      logger: { warn: ({ err }: any) => { throw err; } },
    });
    let failure: unknown;
    try {
      await invoke();
    } catch (error) { failure = error; }
    if (options.reInvoke) {
      expect(failure).toMatchObject({ code: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND });
      expect(readFirstTurnQueuedInputReceipt(await run(f))).toBeNull();
      runnerOptions.existingSession = session;
      hostInput.getFreshSessionHandoff = undefined;
      hostInput.prepareAttachmentPrompt = undefined;
      try { await invoke(); } catch (error) { failure = error; }
    }
    console.info(JSON.stringify({ cellRun: f.runId, measurements, sentBytes: sent.map(text => Buffer.byteLength(text)), error: String(failure) }));
    return { sent, measurements, failure };
  }
  it.each([1700, 242349])("B1 recovered delta %s B + one queued comment measures the delta, not the uncut fallback", async deltaBytes => {
    const f = await seed("one queued person's comment");
    const result = await submit(f, execution(f, "d".repeat(deltaBytes)));
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements).toHaveLength(1);
    expect(result.measurements[0].schema).toBe("paperclip.native-continuation.v1");
    expect(result.measurements[0].bytes).toBeLessThan(500000);
    expect(JSON.parse(result.sent[0]).events).toContain("one queued person's comment");
    expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds).toEqual([f.commentId]);
    expect([...await deliveredQueuedCommentIds(db, { ...f, commentIds: [f.commentId!] })]).toEqual([]);
    await appendHeartbeatRunEvent(db, { ...f, eventType: "turn.accepted", stream: "system", level: "info", message: "provider boundary accepted" });
    expect([...await deliveredQueuedCommentIds(db, { ...f, commentIds: [f.commentId!] })]).toEqual([f.commentId]);
  });
  it("B1 Runner loads its own checkpoint with no executor warm checkpoint", async () => {
    const f = await seed("queued on the checkpoint recovery road");
    const result = await submit(f, execution(f, "d".repeat(1700)), { checkpointRecovery: true });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-continuation.v1");
    expect(result.measurements[0].bytes).toBeLessThan(100000);
    expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds).toEqual([f.commentId]);
  });
  it("fresh provider bootstrap measures its full envelope despite a saved delta", async () => {
    const f = await seed("queued on fresh bootstrap"), result = await submit(f, execution(f, "must not send this delta", 1000), { recovered: false });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(JSON.parse(result.sent[0]).task.prompt).toContain("queued on fresh bootstrap");
    expect(result.sent[0]).not.toContain("must not send this delta");
  });
  it.each([false, true])("B2 oversized composition declines ordinary addition, not turn (final guard %s)", async guarded => {
    const body = "whole queued person's words ".repeat(1000), f = await seed(body);
    const result = await submit(f, execution(f, "short delta", 1000), { guarded, attachment: "a".repeat(NATIVE_TURN_COMMAND_MAX_BYTES - 10000) });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].bytes).toBeGreaterThan(500000);
    expect(result.sent[0]).not.toContain(body);
    expect(readFirstTurnQueuedInputReceipt(await run(f))).toBeNull();
    expect((await run(f)).status).toBe("running");
    await appendHeartbeatRunEvent(db, { ...f, eventType: "turn.accepted", stream: "system", level: "info", message: "turn without addition accepted" });
    expect([...await deliveredQueuedCommentIds(db, { ...f, commentIds: [f.commentId!] })]).toEqual([]);
    const [wake] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId));
    expect(wake).toMatchObject({ status: "deferred_issue_execution", runId: null });
    expect((await db.select().from(issueComments).where(eq(issueComments.id, f.commentId!)))[0].body).toBe(body);
    // Its next ordinary wake remains independently deliverable.
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, f.runId));
    const next = { ...f, runId: randomUUID() };
    await db.insert(heartbeatRuns).values({ id: next.runId, companyId: f.companyId, agentId: f.agentId, status: "running", runtimeMode: "native",
      responsibleUserId: USER, startedAt: new Date(), contextSnapshot: { issueId: f.issueId, wakeCommentId: f.commentId, wakeCommentIds: [f.commentId] } });
    await db.update(issues).set({ executionRunId: next.runId }).where(eq(issues.id, f.issueId));
    const following = await submit(next, execution(next, body));
    expect(String(following.failure)).toContain(CAPTURED);
    expect(JSON.parse(following.sent[0]).events).toContain(body);
    await appendHeartbeatRunEvent(db, { ...next, eventType: "turn.accepted", stream: "system", level: "info", message: "next own wake accepted" });
    await db.update(heartbeatRuns).set({ status: "succeeded" }).where(eq(heartbeatRuns.id, next.runId));
    expect([...await deliveredQueuedCommentIds(db, { ...next, commentIds: [f.commentId!] })]).toEqual([f.commentId]);
  });
  it("B1 measures Runner's prepared retry input rather than the earlier executor object", async () => {
    const f = await seed("queued after retry preparation"), earlier = execution(f, "z".repeat(510000));
    const actual = execution(f, "actual prepared retry delta");
    const result = await submit(f, earlier, { runnerInput: actual });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].bytes).toBeLessThan(100000);
    expect(result.sent[0]).toContain("actual prepared retry delta");
    expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds).toEqual([f.commentId]);
  });
  it("B2 existing callback signal is fresh even when no handoff text exists", async () => {
    const f = await seed("queued on a fresh provider"), result = await submit(f, execution(f, "saved delta", 1000), { recovered: false });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(result.sent[0]).not.toContain("saved delta");
  });
  it("B2 fresh handoff is counted once alongside the full envelope", async () => {
    const f = await seed("queued with handoff"), value = execution(f, "saved delta", 1000), handoff = "whole handoff ".repeat(100);
    const result = await submit(f, value, { recovered: false, handoff });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(JSON.parse(result.sent[0]).task.prompt).toBe(handoff + "\n\n" + value.task.prompt + "\n\n" + (await claimFirstTurnQueuedInput(db, f)));
    expect(result.measurements[0].bytes).toBeLessThan(100000);
  });
  it("B2 recovered full render plus queued input measures the full road without handoff", async () => {
    const f = await seed("queued on recovered full"), result = await submit(f, execution(f, null, 1000), { handoff: "must not appear" });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(result.sent[0]).not.toContain("must not appear");
    expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds).toEqual([f.commentId]);
  });
  it("B2 retry preparation can remove the delta and force the actual full road", async () => {
    const f = await seed("queued after delta removed"), earlier = execution(f, "saved delta", 1000), actual = { ...earlier, continuationPrompt: null };
    const result = await submit(f, earlier, { runnerInput: actual });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(result.sent[0]).not.toContain("saved delta");
  });
  it("B2 reinvoked runExecution does not retain fresh selection, handoff or attachments", async () => {
    const f = await seed("queued survives first attempt"), result = await submit(f, execution(f, "short delta", 300000),
      { recovered: false, handoff: "h".repeat(10000), attachment: "a".repeat(NATIVE_TURN_COMMAND_MAX_BYTES - 290000), reInvoke: true });
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements).toHaveLength(2);
    expect(result.measurements[0].schema).toBe("paperclip.native-model-envelope.v3");
    expect(result.measurements[0].bytes).toBeGreaterThan(500000);
    expect(result.measurements[1].schema).toBe("paperclip.native-continuation.v1");
    expect(result.measurements[1].bytes).toBeLessThan(100000);
    expect(result.sent[0]).not.toContain("h".repeat(10000));
    expect(result.sent[0]).not.toContain("a".repeat(10000));
    expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds).toEqual([f.commentId]);
  });
  it.each(["C7", "K"])("protected %s command remains byte-identical with no queued candidate", async cell => {
    const f = await seed();
    let value = execution(f, "short unqueued delta", 599689);
    if (cell === "K") {
      const messages = Array.from({ length: 31 }, (_, i) => ({ id: `message-${i}`, authorType: i === 30 ? "user" : "agent", authorId: "author", createdByRunId: null,
        body: i === 30 ? "Latest human request" : "history ".repeat(2875), createdAt: "2026-01-01T00:00:00Z", updatedAt: "2026-01-01T00:00:00Z", deleted: false, sourceTrust: null }));
      const continuation: ExecutionContinuationEnvelope = { version: 1, companyId: f.companyId, issueId: f.issueId, objective: "Preserve the objective.",
        objectiveSource: { kind: "comment", id: "message-30", revision: "2026-01-01T00:00:00Z" },
        trigger: { reason: "issue_reopened_via_comment", interactionId: null, sourceRunId: null }, originCommentIds: ["message-0"], messages,
        completedActions: [], humanResponses: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
        coverage: { kind: "full_task_history", throughCommentId: "message-30", summaryThroughCommentId: null } };
      let retained = continuation;
      value = execution(f, null, 1, { taskPrompt: "Preserve the objective.", boundCommandBytes: true,
        wakePayload: { reason: continuation.trigger.reason, executionContinuation: continuation },
        continuationProviderSessionId: "builder-b-provider", continuationReadState: { nativeSessionId: "builder-b-session", providerSessionId: "builder-b-provider",
          lastRunAt: "2026-01-02T00:00:00Z", readCommentIds: messages.map(message => message.id) }, onContinuationBudgeted: bounded => { retained = bounded; } });
      expect(retained.messages.length).toBeLessThan(messages.length);
      expect(value.task.prompt).toContain("History was cut for this turn:");
      expect(value.continuationPrompt).toBeNull();
      console.info(JSON.stringify({ KRealCut: true, omitted: messages.length - retained.messages.length, promptBytes: Buffer.byteLength(value.task.prompt) }));
    }
    const result = await submit(f, value);
    expect(String(result.failure)).toContain(CAPTURED);
    expect(result.measurements).toEqual([]);
    const expected = JSON.stringify(buildNativeModelEnvelope(value, { resumedSession: true }));
    // IDs in completion source metadata are normalized only for cross-run hash comparison.
    expect(result.sent).toEqual([expected]);
    const stable = result.sent[0].replaceAll(f.issueId, "ISSUE").replaceAll(f.runId, "RUN").replaceAll(f.companyId, "COMPANY").replaceAll(f.agentId, "AGENT");
    controlHashes[cell] = createHash("sha256").update(stable).digest("hex");
  });
  it("protected single queued message over 96 KiB still refuses with no claim", async () => {
    const f = await seed("x".repeat(100000)), result = await submit(f, execution(f, "short delta", 1000), { guarded: true });
    expect(result.failure).toMatchObject({ code: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND, promptCause: { kind: "queued_input" } });
    expect(readFirstTurnQueuedInputReceipt(await run(f))).toBeNull();
    expect(result.sent).toEqual([]);
  });
  it("unknown composition retains final-guard-only admission", async () => {
    for (const guarded of [false, true]) {
      const f = await seed("unknown composition whole input"), result = await submit(f, execution(f, "short delta"), { guarded, measured: false });
      expect(String(result.failure)).toContain(CAPTURED);
      expect(readFirstTurnQueuedInputReceipt(await run(f))?.commentIds ?? []).toEqual(guarded ? [f.commentId] : []);
    }
  });
  it("nondeferrable passive handback retains its named size refusal", async () => {
    const f = await seed("whole handback ".repeat(2000), true), result = await submit(f, execution(f, "short delta", 636871), { attachment: "a".repeat(NATIVE_TURN_COMMAND_MAX_BYTES - 10000), guarded: true });
    expect(result.failure).toMatchObject({ code: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND });
    expect(readFirstTurnQueuedInputReceipt(await run(f))).toBeNull();
  });
  it("authenticated card answer retains its measured refusal and independent answered wake", async () => {
    const f = await seed();
    await db.update(agents).set({ adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } }).where(eq(agents.id, f.agentId));
    const [card] = await db.insert(issueThreadInteractions).values({ companyId: f.companyId, issueId: f.issueId,
      kind: "ask_user_questions", status: "answered", createdByAgentId: f.agentId, resolvedByUserId: USER, resolvedAt: new Date(),
      payload: { version: 1, questions: [{ id: "color", prompt: "Which color?", selectionMode: "single", required: true, options: [{ id: "green", label: "Green" }] }] },
      result: { version: 1, answers: [{ questionId: "color", optionIds: [], otherText: "whole answer ".repeat(2000) }] } }).returning();
    await db.insert(agentWakeupRequests).values({ companyId: f.companyId, agentId: f.agentId, source: "automation", reason: "issue_commented",
      status: "deferred_issue_execution", requestedByActorType: "user", requestedByActorId: USER,
      payload: { issueId: f.issueId, mutation: "interaction", interactionId: card.id, interactionStatus: "answered" } });
    const result = await submit(f, execution(f, "short delta", 1000), { attachment: "a".repeat(NATIVE_TURN_COMMAND_MAX_BYTES - 10000), guarded: true });
    expect(result.failure).toMatchObject({ code: NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND, promptCause: { kind: "human_response" } });
    expect(readFirstTurnQueuedInputReceipt(await run(f))).toBeNull();
    expect((await db.select().from(issueThreadInteractions).where(eq(issueThreadInteractions.id, card.id)))[0].status).toBe("answered");
    expect((await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.companyId)))[0]).toMatchObject({ status: "deferred_issue_execution", runId: null });
  });
  it("M4 still measures the real final command before persistence", () => {
    let persisted = 0;
    const authority = { store: { state: { identity: { runId: "builder-b-m4" } } }, queueCommand: (_type: string, _payload?: Record<string, unknown>) => { persisted++; } };
    guardNativeTurnCommands(authority as any);
    authority.queueCommand("turn.start", { text: "short" } as never);
    expect(persisted).toBe(1);
    expect(() => authority.queueCommand("turn.start", { text: '"'.repeat(300000) } as never)).toThrow(NATIVE_TURN_PROMPT_EXCEEDS_COMMAND_BOUND);
    expect(persisted).toBe(1);
    expect(commandTextBytes('"'.repeat(300000))).toBeGreaterThan(500000);
  });
});
