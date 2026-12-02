import { randomUUID, createHash } from "node:crypto";
import { appendFileSync, mkdirSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { gunzipSync } from "node:zlib";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, completionContracts, createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createIsolatedTestHome } from "./helpers/isolated-test-home.js";
import { buildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { createNativeSessionHandoffLoader } from "../services/native-runtime/native-session-handoff.js";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { nativeSessionHandoffMaxBytes, commandEnvelopeBytes, commandTextBytes, NATIVE_TURN_KNOWN_MAX_BYTES, NATIVE_HANDOFF_COMMAND_RESERVE_BYTES, FIRST_TURN_QUEUED_INPUT_MAX_BYTES } from "../services/native-runtime/native-turn-budget.js";
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";
import { assertNativeTurnCommandBound, guardNativeTurnCommands, nativePromptCauseFromError, NATIVE_HANDOFF_COMMAND_MAX_BYTES, NATIVE_TURN_COMMAND_MAX_BYTES, NATIVE_TURN_COMMAND_MARGIN_BYTES } from "../services/native-runtime/native-turn-budget.js";
import { buildNativeModelEnvelope, DurablePrpControlPlane, type NativeExecutionInput, type NativeSession, type NativeSessionBackend, type PrpEvent } from "../vendor/paperclip-runner/index.js";

// Exact frozen, invented-content F1/F6 captures from al1202-1c-cells-run-7.
// The only controlled unit is the provider: real preparation, runtime, executor,
// guard, durable command journal, PostgreSQL and answer persistence all run.
const root = process.env.PAPERCLIP_SIZE_OUT;
const answer = "Fabricated answer saved.";
const inputHashes = { F1: "5778a274c61bae39d55fbae5422819c4d4a493678d6317484ba7b2bc47b9eddf", F6: "faf6a6a6598d315ca1a631dcb9d6b8d288da87dadd22e89ae65ae8be225bb8d6" };
function frozen(cell: "F1" | "F6") {
  const raw = gunzipSync(readFileSync(new URL(`./fixtures/native-command-bound/${cell}-fresh.json.gz`, import.meta.url)));
  expect(createHash("sha256").update(raw).digest("hex")).toBe(inputHashes[cell]);
  return JSON.parse(raw.toString()) as {
    execution: NativeExecutionInput; handoff: string | null; finalEnvelope: object;
    immutableInput: Parameters<typeof buildNativeExecutionInput>[0]; before: { messages: Array<{ id: string; authorType: "user" | "agent"; authorId: string; createdByRunId: string | null; body: string; createdAt: string; updatedAt: string }> };
    savedContext: Record<string, unknown>;
  };
}
function record(name: string, value: object) {
  console.info("SIZE_ROW " + JSON.stringify({ name, ...value }));
  if (root) { mkdirSync(root, { recursive: true }); appendFileSync(join(root, "rows.jsonl"), JSON.stringify({ name, ...value }) + "\n"); }
}
function authority(execution: NativeExecutionInput, directory: string) {
  const { runId, issueId } = execution.binding;
  return new DurablePrpControlPlane({ stateDirectory: directory,
    identity: { runnerInstanceId: "d3073a2c-a516-4ff9-8980-9aa26f163efb", environmentLeaseId: `lease-${runId}`, runId,
      normalizedSessionId: execution.session.normalizedSessionId!, turnId: `turn-${runId}`, itemId: issueId },
    expectedRunnerVersion: "size-frozen-provider", expectedRunnerDigest: `sha256:${"a".repeat(64)}` });
}
// Observation only: execute Buffer.byteLength's real implementation every time.
// The guard's serialized shell and the journal's next serialized shell must
// carry exactly the same payload, not just the same text/byte length.
function measuredQueue(core: DurablePrpControlPlane, payload: Record<string, unknown>, commandId: string) {
  const samples: Array<Record<string, unknown> & { payload: Record<string, unknown> }> = [];
  const byteLength = Buffer.byteLength;
  Buffer.byteLength = ((value: Parameters<typeof Buffer.byteLength>[0], encoding?: BufferEncoding) => {
    if (typeof value === "string" && value.startsWith('{"schema":"paperclip.prp.command.v1"') && value.includes('"type":"turn.start"')) samples.push(JSON.parse(value));
    return byteLength(value, encoding);
  }) as typeof Buffer.byteLength;
  try {
    const command = core.queueCommand("turn.start", payload, commandId, false);
    expect(samples).toHaveLength(2);
    expect(samples[0]!.controllerSeq).toBe(Number.MAX_SAFE_INTEGER);
    expect(samples[1]!.controllerSeq).toBe(1);
    expect(JSON.stringify(samples[0]!.payload)).toBe(JSON.stringify(command.payload));
    expect(JSON.stringify(samples[1]!.payload)).toBe(JSON.stringify(command.payload));
    expect(readFileSync(core.store.path, "utf8")).toContain(JSON.stringify(command));
    return { command, samples };
  } finally { Buffer.byteLength = byteLength; }
}

describe("A4 real fresh handover and target/send-cap band -> executor -> PostgreSQL answer", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: Db;
  let home: ReturnType<typeof createIsolatedTestHome>;
  const previousHome = process.env.PAPERCLIP_HOME;
  beforeAll(async () => {
    home = createIsolatedTestHome(); process.env.PAPERCLIP_HOME = home.home;
    database = await startEmbeddedPostgresTestDatabase("size-frozen-answer-"); db = createDb(database.connectionString);
  }, 120000);
  afterAll(async () => {
    await closeIdleWarmNativeSessionsForRestart(); await db?.$client.end({ timeout: 1 }); await database?.cleanup(); home?.cleanup();
    if (previousHome === undefined) delete process.env.PAPERCLIP_HOME; else process.env.PAPERCLIP_HOME = previousHome;
  }, 60000);
  it.each(["H200", "B450"] as const)("%s saves ANSWERED with all PERSON bodies whole", async cell => {
    // Remap every fixture UUID so rows are isolated from frozen F1/F6 controls.
    const ids = new Map<string, string>();
    const f = JSON.parse(JSON.stringify(frozen("F6")).replace(/[0-9a-f]{8}-(?:[0-9a-f]{4}-){3}[0-9a-f]{12}/g,
      id => { if (!ids.has(id)) ids.set(id, randomUUID()); return ids.get(id)!; })) as ReturnType<typeof frozen>;
    const execution = structuredClone(f.execution);
    execution.task.description = "Continue the plain task; preserve all person direction.";
    execution.task.prompt = "Continue from the last unresolved step.";
    f.before.messages = Array.from({ length: 20 }, (_, i) => ({ id: randomUUID(), authorType: "user" as const,
      authorId: "local-board", createdByRunId: null, body: `PERSON-${i}-` + "p".repeat((cell === "H200" ? 10000 : 20900) - `PERSON-${i}-`.length),
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, i)).toISOString(), updatedAt: new Date(Date.UTC(2026, 0, 1, 0, i)).toISOString() }));
    const { companyId, agentId, issueId, runId } = execution.binding;
    const sessionId = execution.session.normalizedSessionId!, runnerId = "d3073a2c-a516-4ff9-8980-9aa26f163efb";
    const frozenContract = execution.completionContract;
    await db.insert(companies).values({ id: companyId, name: `Frozen ${cell}`, issuePrefix: cell, defaultResponsibleUserId: "local-board" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Frozen history reader", adapterType: "paperclip_runner", status: "running",
      adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } });
    await db.insert(issues).values({ id: issueId, companyId, title: execution.task.title, description: execution.task.description,
      status: "in_progress", assigneeAgentId: agentId, responsibleUserId: "local-board" });
    const historyRuns = [...new Set(f.before.messages.flatMap(m => m.createdByRunId ? [m.createdByRunId] : []))];
    if (historyRuns.length) await db.insert(heartbeatRuns).values(historyRuns.map(id => ({ id, companyId, agentId, status: "succeeded" })));
    await db.insert(issueComments).values(f.before.messages.map(m => ({ id: m.id, companyId, issueId, authorType: m.authorType,
      authorUserId: m.authorType === "user" ? m.authorId : null, authorAgentId: m.authorType === "agent" ? m.authorId : null,
      createdByRunId: m.createdByRunId, body: m.body, createdAt: new Date(m.createdAt), updatedAt: new Date(m.updatedAt) })));
    let handoffContinuation: Awaited<ReturnType<typeof buildExecutionContinuation>> | undefined;
    // B450 exercises the real database history builder and preparation budgeter;
    // the ~450KB protected fresh history cannot meet the 336160 reduction target.
    if (cell === "B450") {
      const continuation = await buildExecutionContinuation({ db, companyId, issueId, agentId,
        context: { wakeReason: "issue_commented", commentIds: [f.before.messages.at(-1)!.id] }, summary: null, exposeLowTrustRaw: false });
      handoffContinuation = continuation;
      continuation.completedActions = [{ runId: "previous", receiptId: "read-receipt", operationId: "GET /api/issues/{id}/comments", result: { body: "r".repeat(90000) } }];
      Object.assign(execution, buildNativeExecutionInput({ ...f.immutableInput, ...execution.binding, provider: "pi_rpc", normalizedSessionId: sessionId,
        issue: { id: issueId, title: execution.task.title, description: execution.task.description, workMode: "standard" },
        taskPrompt: "Read all messages.", wakePayload: { reason: "issue_commented", executionContinuation: continuation },
        continuationReadState: undefined, boundCommandBytes: true }));
      expect(continuation.coverage).not.toHaveProperty("truncated");
      expect(execution.task.prompt).toContain("resultOmittedForSize");
      expect(execution.task.prompt).not.toContain("r".repeat(90000));
      expect(NATIVE_TURN_KNOWN_MAX_BYTES).toBe(336160);
    }
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeSessionId: sessionId, runnerInstanceId: runnerId,
      status: "running", startedAt: new Date(), contextSnapshot: f.savedContext, runnerProfileJson: { nativeExecutionInput: execution } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await db.insert(completionContracts).values({ id: frozenContract.id, companyId, issueId, revision: 1,
      schemaVersion: frozenContract.schemaVersion, policyVersion: "paperclip.completion-policy.v1", risk: "low", completionAuthority: "agent",
      incompleteCriteriaPolicy: "block", contractJson: frozenContract.contract, canonicalSha256: frozenContract.sha256,
      createdByActorType: "system", createdByActorId: "size-frozen-test" });
    await db.update(heartbeatRuns).set({ completionContractId: frozenContract.id }).where(eq(heartbeatRuns.id, runId));
    const [runRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    await prepareNativeHeartbeatRun({ db, run: runRow, issue: { id: issueId, title: execution.task.title, description: execution.task.description }, environmentLeaseId: `lease-${runId}` });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
    const directory = mkdtempSync(join(tmpdir(), "size-answer-journal-")), core = authority(execution, directory);
    guardNativeTurnCommands(core);
    let release!: (value: boolean) => void;
    const ready = new Promise<boolean>(resolve => { release = resolve; });
    let completed = false, sent: string | undefined, queueResult: ReturnType<typeof measuredQueue> | undefined;
    let providerCause: unknown, handoffLimit: number | undefined, handoff = "";
    const loadHandoff = createNativeSessionHandoffLoader({ db, companyId, issueId, agentId, before: new Date(), mode: "whole", continuation: handoffContinuation });
    const identity = { companyId, agentId, issueId, runId, sessionId }, turnId = `turn-${runId}`;
    const capabilities = { resume: true, typedEvents: true, steering: false, interruption: false, structuredResult: true };
    const event = (sourceSeq: number, eventType: PrpEvent["eventType"], payload: Record<string, unknown> = {}): PrpEvent => ({
      schema: "paperclip.prp.event.v1", sourceEventId: `${runId}:${sourceSeq}`, sourceSeq, sourceInstanceId: runnerId,
      sourceKind: "runner", runId, normalizedSessionId: sessionId, turnId, eventType, schemaVersion: 1, priority: 0, emittedAt: new Date().toISOString(), payload });
    const session: NativeSession = {
      identity: () => identity, capabilities: async () => capabilities,
      async *events() {
        if (!await ready) return;
        yield event(1, "session.started", { providerSessionId: `frozen-provider-${issueId}` });
        yield event(2, "turn.started"); yield event(3, "turn.accepted");
        yield { ...event(4, "item.completed", { kind: "agentMessage", channel: "final", text: answer }), itemId: `answer-${runId}` };
        completed = true; yield event(5, "turn.completed");
      },
      async startTurn(turn) {
        sent = turn.message.text;
        try { queueResult = measuredQueue(core, { text: sent, turnId }, `command-${runId}`); release(true); return { turnId }; }
        catch (error) { providerCause = nativePromptCauseFromError(error); release(false); throw error; }
      },
      result: async () => completed ? { turnId, result: { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: answer,
        completionClaim: { contractRevision: "1", objectiveSatisfied: true, criteria: frozenContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied" as const, evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], artifacts: [], attentionRequests: [] },
        terminal: { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "done", issueCompletionDisposition: "done" } } : null,
      snapshot: async () => ({ backendKind: "mock", sessionId, identity, providerSessionId: `frozen-provider-${issueId}`, activeTurnId: null, pendingRuntimeRequests: [], lineage: [] }),
      close: async () => { release(false); },
    };
    const backend: NativeSessionBackend = { descriptor: async () => ({ kind: "mock", name: "frozen-controlled-provider", version: "1", capabilities,
      runtimeContextCapabilities: { instructions: "native", skills: "native", mcp: "native" } }), openSession: async () => session };
    let failure: unknown;
    try {
      try {
        await executePaperclipNativeSession({ db, execution, runnerInstanceId: runnerId, adapterType: "paperclip_runner", backend, turnTimeoutMs: 20000,
          getFreshSessionHandoff: async maxBytes => { handoffLimit = maxBytes; handoff = await loadHandoff(maxBytes) ?? ""; return handoff; } });
        // Heartbeat owns this write after executor return, as in the source harness.
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      } catch (error) { failure = error; }
      const [savedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [savedIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const replies = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)));
      const answered = replies.some(c => c.body === answer);
      record(`${cell}-executor`, { runId, personRawBytes: f.before.messages.reduce((n, m) => n + Buffer.byteLength(m.body), 0), answered, providerKind: "controlled mock; no real LLM", runStatus: savedRun.status,
        issueStatus: savedIssue.status, handoffLimit, error: failure instanceof Error ? failure.message : null, providerCause: providerCause ?? null,
        journalCommands: core.store.state.commands.length, journalBytes: queueResult ? Buffer.byteLength(JSON.stringify(queueResult.command)) : null,
        guardBytes: queueResult ? Buffer.byteLength(JSON.stringify(queueResult.samples[0])) : null, wholePersonBodies: f.before.messages.filter(m => sent?.includes(m.body)).length, handoffEncodedBytes: commandTextBytes(handoff),
        envelopeEncodedBytes: commandEnvelopeBytes(buildNativeModelEnvelope(execution)),
        noPayloadAdditionAfterGuard: queueResult ? queueResult.samples.length === 2 : null, replyIds: replies.map(c => c.id) });
      if (root) writeFileSync(join(root, `${cell}-answer-evidence.json`), JSON.stringify({ savedRun, savedIssue, replies, finalEnvelope: sent ? JSON.parse(sent) : null }, null, 2));
      if (cell === "H200" && handoff) {
        const packet = JSON.parse(handoff.split("\n").at(-1)!);
        record("H200-before-assert", { requestedBudget: handoffLimit, omittedMessages: packet.omittedMessages,
          retainedPersonBodies: f.before.messages.filter(m => packet.entries.some((e: { body: string }) => e.body === m.body)).length });
      }
      expect(failure).toBeUndefined(); expect(answered).toBe(true); expect(savedRun.status).toBe("succeeded");
      expect(savedIssue.status).not.toBe("blocked");
      expect(f.before.messages.every(m => sent?.includes(m.body))).toBe(true);
      expect(queueResult!.samples).toHaveLength(2);
      if (cell === "H200") {
        const packet = JSON.parse(handoff.split("\n").at(-1)!);
        record("H200-handoff", { requestedBudget: handoffLimit, encodedBytes: commandTextBytes(handoff), omittedMessages: packet.omittedMessages,
          retainedPersonBodies: f.before.messages.filter(m => packet.entries.some((e: { body: string }) => e.body === m.body)).length });
        expect(packet.omittedMessages).toBe(0);
        expect(packet.entries.map((e: { body: string }) => e.body)).toEqual(f.before.messages.map(m => m.body));
        expect(commandTextBytes(handoff)).toBeLessThanOrEqual(handoffLimit!);
      } else {
        const guardBytes = Buffer.byteLength(JSON.stringify(queueResult!.samples[0]));
        expect(guardBytes).toBeGreaterThan(440000);
        expect(guardBytes).toBeLessThan(470000);
        expect(guardBytes).toBeGreaterThan(NATIVE_TURN_KNOWN_MAX_BYTES);
        expect(guardBytes).toBeLessThanOrEqual(NATIVE_TURN_COMMAND_MAX_BYTES);
      }
    } finally { await closeIdleWarmNativeSessionsForRestart(); await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  }, 60000);
});

describe("A4 room under send cap, not early refusal", () => {
  it.each(["x".repeat(1000), '"'.repeat(140000), { task: { prompt: "p".repeat(200000) } }])("uses exact send room case %#", input => {
    const bytes = typeof input === "string" ? commandTextBytes(input) : commandEnvelopeBytes(input);
    const expected = Math.min(368000, Math.max(0, 522240 - NATIVE_HANDOFF_COMMAND_RESERVE_BYTES - FIRST_TURN_QUEUED_INPUT_MAX_BYTES - bytes));
    expect(nativeSessionHandoffMaxBytes(input)).toBe(expected);
  });
});
