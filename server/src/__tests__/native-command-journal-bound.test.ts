import { createHash } from "node:crypto";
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
import { prepareNativeHeartbeatRun } from "../services/native-runtime/prepare-native-run.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession } from "../services/native-runtime/native-session-executor.js";
import { NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES, nativeSessionHandoffMaxBytes, assertNativeTurnCommandBound, guardNativeTurnCommands, nativePromptCauseFromError, NATIVE_HANDOFF_COMMAND_MAX_BYTES, NATIVE_TURN_COMMAND_MAX_BYTES, NATIVE_TURN_COMMAND_MARGIN_BYTES } from "../services/native-runtime/native-turn-budget.js";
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

describe("zero-margin conservative final command / real journal", () => {
  it.each(["F1", "F6"] as const)("%s frozen complete command is admitted unchanged", async cell => {
    const f = frozen(cell), directory = mkdtempSync(join(tmpdir(), "size-final-journal-"));
    const core = authority(f.execution, directory), runId = f.execution.binding.runId;
    const payload = { text: JSON.stringify(f.finalEnvelope), turnId: `turn-${runId}` };
    const original = JSON.stringify(payload);
    const commandId = `command-${runId}`;
    guardNativeTurnCommands(core);
    let result: ReturnType<typeof measuredQueue> | undefined, error: unknown;
    try {
      try { result = measuredQueue(core, payload, commandId); } catch (e) { error = e; }
      record(`${cell}-guard`, { inputSHA256: inputHashes[cell], cause: nativePromptCauseFromError(error) ?? null,
        journalBytes: result ? Buffer.byteLength(JSON.stringify(result.command)) : null, commands: core.store.state.commands.length,
        payloadUnchanged: JSON.stringify(payload) === original, noPayloadAdditionAfterGuard: result ? result.samples.length === 2 : null });
      expect(error).toBeUndefined();
      expect(result!.command.payload).toEqual(payload);
      expect(JSON.stringify(payload)).toBe(original);
      expect(Buffer.byteLength(JSON.stringify(result!.command))).toBe(cell === "F1" ? 515646 : 358599);
      expect(Buffer.byteLength(JSON.stringify(result!.samples[0]))).toBe(cell === "F1" ? 515661 : 358614);
      // The journal owns its clone; edits made after queueing cannot enlarge it.
      payload.text += "not journaled";
      expect(JSON.stringify(result!.command.payload)).toBe(original);
    } finally { await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  });
  it("uses the journal bound without any additional margin", () => {
    expect(NATIVE_TURN_COMMAND_MAX_BYTES).toBe(NATIVE_HANDOFF_COMMAND_MAX_BYTES);
    expect(NATIVE_TURN_COMMAND_MAX_BYTES).toBe((1048576 - 4096) / 2);
    expect(NATIVE_TURN_COMMAND_MARGIN_BYTES).toBe(0);
  });
  it.each([500001, 522240, 522241, 530344])("exact conservative shell %i bytes", async bytes => {
    const f = frozen("F1"), directory = mkdtempSync(join(tmpdir(), "size-boundary-"));
    const core = authority(f.execution, directory), commandId = "command-size-control";
    const shell = { schema: "paperclip.prp.command.v1", commandId, controllerSeq: Number.MAX_SAFE_INTEGER,
      type: "turn.start", issuedAt: "2026-01-01T00:00:00.000Z", payload: { text: "" }, status: "pending", result: null };
    shell.payload.text = "x".repeat(bytes - Buffer.byteLength(JSON.stringify(shell)));
    expect(Buffer.byteLength(JSON.stringify(shell))).toBe(bytes);
    guardNativeTurnCommands(core);
    try {
      if (bytes <= 522240) {
        const { command } = measuredQueue(core, shell.payload, commandId);
        expect(Buffer.byteLength(JSON.stringify(command))).toBe(bytes - 15);
      } else {
        expect(() => core.queueCommand("turn.start", shell.payload, commandId, false)).toThrow(expect.objectContaining({
          code: "native_turn_prompt_exceeds_command_bound", promptCause: expect.objectContaining({ kind: "command", bytes, measure: "command" }) }));
        expect(core.store.state.commands).toHaveLength(0);
      }
      record("boundary", { conservativeBytes: bytes, expectedAdmitted: bytes <= 522240, commands: core.store.state.commands.length,
        scope: bytes === 530344 ? "live-twin-SIZE only; not captured live payload" : "exact boundary" });
    } finally { await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  });
  it("plain journal also refuses a command at the live twin's 530344-byte size", async () => {
    const f = frozen("F1"), directory = mkdtempSync(join(tmpdir(), "size-journal-twin-"));
    const core = authority(f.execution, directory);
    const commandId = "command-live-twin-size";
    const shell = { schema: "paperclip.prp.command.v1", commandId, controllerSeq: 1, type: "turn.start",
      issuedAt: "2026-01-01T00:00:00.000Z", payload: { text: "" }, status: "pending", result: null };
    shell.payload.text = "x".repeat(530344 - Buffer.byteLength(JSON.stringify(shell)));
    try {
      expect(() => core.queueCommand("turn.start", shell.payload, commandId, false)).toThrow(expect.objectContaining({ code: "command_payload_too_large" }));
      expect(core.store.state.commands).toHaveLength(0);
      record("journal-twin-SIZE", { bytes: 530344, code: "command_payload_too_large", commands: 0 });
    } finally { await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  });
});

describe("frozen fresh F1/F6 -> real executor -> PostgreSQL answer (controlled provider)", () => {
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
  it.each(["F1", "F6"] as const)("%s saves ANSWERED with the exact frozen final model envelope", async cell => {
    const f = frozen(cell), execution = structuredClone(f.execution);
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
    let providerCause: unknown, handoffLimit: number | undefined;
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
          getFreshSessionHandoff: async maxBytes => { handoffLimit = maxBytes; return f.handoff; } });
        // Heartbeat owns this write after executor return, as in the source harness.
        await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      } catch (error) { failure = error; }
      const [savedRun] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
      const [savedIssue] = await db.select().from(issues).where(eq(issues.id, issueId));
      const replies = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.createdByRunId, runId)));
      const answered = replies.some(c => c.body === answer);
      record(`${cell}-executor`, { runId, inputSHA256: inputHashes[cell], answered, providerKind: "controlled mock; no real LLM", runStatus: savedRun.status,
        issueStatus: savedIssue.status, handoffLimit, error: failure instanceof Error ? failure.message : null, providerCause: providerCause ?? null,
        journalCommands: core.store.state.commands.length, journalBytes: queueResult ? Buffer.byteLength(JSON.stringify(queueResult.command)) : null,
        guardBytes: queueResult ? Buffer.byteLength(JSON.stringify(queueResult.samples[0])) : null, sameFinalEnvelope: sent === JSON.stringify(f.finalEnvelope),
        noPayloadAdditionAfterGuard: queueResult ? queueResult.samples.length === 2 : null, replyIds: replies.map(c => c.id) });
      if (root) writeFileSync(join(root, `${cell}-answer-evidence.json`), JSON.stringify({ savedRun, savedIssue, replies, finalEnvelope: sent ? JSON.parse(sent) : null }, null, 2));
      expect(failure).toBeUndefined(); expect(answered).toBe(true); expect(savedRun.status).toBe("succeeded");
      expect(savedIssue.status).not.toBe("blocked"); expect(handoffLimit).toBe(Math.max(NATIVE_HANDOFF_CUT_NOTE_RESERVE_BYTES, nativeSessionHandoffMaxBytes(buildNativeModelEnvelope(execution))));
      expect(sent).toBe(JSON.stringify(f.finalEnvelope));
      expect(Buffer.byteLength(JSON.stringify(queueResult!.command))).toBe(cell === "F1" ? 515646 : 358599);
      const rebuilt = buildNativeExecutionInput({ ...f.immutableInput, ...execution.binding, provider: "pi_rpc", normalizedSessionId: sessionId,
        issue: { id: issueId, title: execution.task.title, description: execution.task.description, workMode: "standard" }, boundCommandBytes: true });
      expect(buildNativeModelEnvelope(rebuilt)).toEqual(buildNativeModelEnvelope(f.execution));
    } finally { await closeIdleWarmNativeSessionsForRestart(); await core.stop(); rmSync(directory, { recursive: true, force: true }); }
  }, 60000);
});
