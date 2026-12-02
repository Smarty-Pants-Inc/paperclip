import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, companies, createDb, issueComments, issues } from "@paperclipai/db";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { buildExecutionContinuation } from "../services/execution-continuation.js";
import { startEmbeddedPostgresTestDatabase, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS } from "./helpers/embedded-postgres.js";
import { buildNativeExecutionInput, budgetNativeFreshFallback, type BuildNativeExecutionInput } from "../services/native-runtime/native-execution-input.js";
import { nativeRuntimeContextFixture } from "../services/native-runtime/runtime-context.test-fixture.js";
import { buildNativeModelEnvelope } from "../vendor/paperclip-runner/index.js";
import { assertNativeTurnCommandBound, commandEnvelopeBytes, NATIVE_TURN_COMMAND_MAX_BYTES, type NativeContinuationCoverage } from "../services/native-runtime/native-turn-budget.js";

describe("A: preparation uses send cap, not cut target (real Postgres)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  const companyId = randomUUID(), agentId = randomUUID();
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-size-a-");
    db = createDb(database.connectionString);
    await db.insert(companies).values({ id: companyId, name: "Size A", issuePrefix: "SZA" });
    await db.insert(agents).values({ id: agentId, companyId, name: "Size A", role: "engineer", adapterType: "paperclip_runner" });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });
  async function fixture(rawBytes: number) {
    const issueId = randomUUID();
    await db.insert(issues).values({ id: issueId, companyId, title: "Preserve every message", status: "in_progress", assigneeAgentId: agentId });
    // Many short plain messages: this is a thread, not one stand-in assignment.
    const messages = Array.from({ length: 176 }, (_, i) => ({ id: randomUUID(), companyId, issueId,
      authorType: "user" as const, authorUserId: "local-board", body: "p".repeat(Math.floor(rawBytes / 176) + Number(i < rawBytes % 176)),
      createdAt: new Date(Date.UTC(2026, 0, 1, 0, i)), updatedAt: new Date("2026-01-01T00:00:00Z") }));
    await db.insert(issueComments).values(messages);
    const continuation = await buildExecutionContinuation({ db, companyId, issueId, agentId,
      context: { wakeReason: "issue_commented", commentIds: [messages.at(-1)!.id] }, summary: null, exposeLowTrustRaw: false });
    const args: BuildNativeExecutionInput = { companyId, runId: randomUUID(), agentId, provider: "pi_rpc", normalizedSessionId: "size-session",
      issue: { id: issueId, identifier: "SZA-1", title: "Preserve every message", description: null, workMode: "standard" }, taskPrompt: "Read all messages.",
      workspace: { id: randomUUID(), cwd: "/workspace", repoUrl: null, repoRef: null, branchName: null }, runtimeContext: nativeRuntimeContextFixture(),
      wakePayload: { reason: "issue_commented", executionContinuation: continuation }, completionContract: { id: randomUUID(), sha256: "a".repeat(64),
        schemaVersion: "paperclip.run-result.v1", contract: { revision: "1", objective: "Read all messages", criteria: [{ id: "output", requirement: "Read all messages" }] } } };
    return { args, continuation };
  }
  const knownBytes = (envelope: object) => Buffer.byteLength(JSON.stringify({ schema: "paperclip.prp.command.v1", commandId: "x".repeat(160),
    controllerSeq: Number.MAX_SAFE_INTEGER, type: "turn.start", issuedAt: "2026-01-01T00:00:00.000Z", payload: { text: JSON.stringify(envelope) }, status: "pending", result: null }));
  it.each([["T300", 300000], ["T400", 400000], ["F5-shape", 30000], ["F6-shape", 358599]] as const)("%s stays whole", async (cell, size) => {
    const { args, continuation } = await fixture(size);
    const whole = buildNativeExecutionInput(args), envelope = buildNativeModelEnvelope(whole);
    console.info(JSON.stringify({ cell, rawBytes: size, messages: continuation.messages.length, encodedEnvelope: commandEnvelopeBytes(envelope), knownCommand: knownBytes(envelope) }));
    expect(knownBytes(envelope)).toBeLessThan(NATIVE_TURN_COMMAND_MAX_BYTES);
    expect(() => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(envelope) })).not.toThrow();
    const admitted = buildNativeExecutionInput({ ...args, boundCommandBytes: true });
    expect(admitted).toEqual(whole);
    expect(continuation.coverage).not.toHaveProperty("truncated");
  });
  it.each([false, true])("A1 keeps best receipts and lawful read omissions above target (fallback=%s)", async fallback => {
    const { args, continuation: c } = await fixture(fallback ? 300000 : 370000);
    c.messages[1]!.body = "read-body-" + "r".repeat(80000);
    c.completedActions = [{ runId: "previous", receiptId: "read-receipt", operationId: "GET /api/issues/{id}/comments", result: { body: "b".repeat(90000) } }];
    const read = { nativeSessionId: "size-session", providerSessionId: "provider", lastRunAt: "2026-02-01T00:00:00Z", readCommentIds: [c.messages[1]!.id] };
    let retained: ExecutionContinuationEnvelope = c;
    let prepared;
    if (fallback) {
      prepared = buildNativeExecutionInput(args);
      retained = budgetNativeFreshFallback(prepared, args.wakePayload, read)!;
      // A fresh replacement cannot omit an old generation's message.
      expect(retained.messages).toEqual(c.messages);
    } else {
      prepared = buildNativeExecutionInput({ ...args, boundCommandBytes: true, resumedSession: true, continuationReadState: read,
        continuationProviderSessionId: "provider", onContinuationBudgeted: value => { retained = value; } });
      expect(retained.messages.map(m => m.id)).not.toContain(c.messages[1]!.id);
      expect((retained.coverage as NativeContinuationCoverage).omitted).toEqual([{ id: c.messages[1]!.id, updatedAt: c.messages[1]!.updatedAt }]);
    }
    expect(retained.completedActions![0]!.result).toMatchObject({ resultOmittedForSize: true });
    expect(prepared.task.prompt).not.toContain("b".repeat(90000));
    expect(prepared.task.prompt).toContain("History was cut for this turn");
    expect(knownBytes(buildNativeModelEnvelope(prepared))).toBeLessThan(500000);
    expect(c.coverage).not.toHaveProperty("truncated");
  });
  it.each([false, true])("A2 history over send cap stops by name in preparation (fallback=%s)", async fallback => {
    const { args } = await fixture(600000);
    const run = () => fallback ? budgetNativeFreshFallback(buildNativeExecutionInput(args), args.wakePayload) : buildNativeExecutionInput({ ...args, boundCommandBytes: true });
    expect(run).toThrow(expect.objectContaining({ code: "native_turn_prompt_exceeds_command_bound", promptCause: expect.objectContaining({ kind: "unread_messages", remedies: ["edit_message", "delete_own_message", "new_followup_task"] }) }));
    if (!fallback) { try { run(); } catch (error) { expect(error).toHaveProperty("inputRevision.fingerprint"); } }
  });
  it.each([false, true])("the known shell is admitted at exactly the send cap, refused one byte above (fallback=%s)", async fallback => {
    const { args } = await fixture(0);
    args.wakePayload = undefined;
    const empty = knownBytes(buildNativeModelEnvelope(buildNativeExecutionInput(args)));
    args.taskPrompt += "k".repeat(NATIVE_TURN_COMMAND_MAX_BYTES - empty);
    const whole = buildNativeExecutionInput(args);
    expect(knownBytes(buildNativeModelEnvelope(whole))).toBe(NATIVE_TURN_COMMAND_MAX_BYTES);
    const admit = () => fallback ? budgetNativeFreshFallback(whole, undefined) : buildNativeExecutionInput({ ...args, boundCommandBytes: true });
    expect(admit).not.toThrow();
    args.taskPrompt += "x"; whole.task.prompt += "x";
    expect(admit).toThrow(expect.objectContaining({ promptCause: expect.objectContaining({ kind: "protected_input" }) }));
  });
  it.each([400000, 600000])("measures the selected delta, not the unused large bootstrap (%s)", async bytes => {
    const { args, continuation: c } = await fixture(600000);
    c.messages.at(-1)!.body = "d".repeat(bytes);
    c.resumeDelta = { baseRunId: "previous", messages: [c.messages.at(-1)!] };
    Object.assign(args, { resumedSession: true, sessionContinuity: "paperclip", previousTurn: { runId: "previous", task: args.issue } });
    const whole = buildNativeExecutionInput(args);
    const selected = buildNativeModelEnvelope(whole, { resumedSession: true });
    expect(commandEnvelopeBytes(buildNativeModelEnvelope(whole))).toBeGreaterThan(500000);
    expect(knownBytes(selected) > 500000).toBe(bytes > 500000);
    if (bytes > 500000) expect(() => buildNativeExecutionInput({ ...args, boundCommandBytes: true })).toThrow(expect.objectContaining({ promptCause: expect.objectContaining({ kind: "newest_message" }) }));
    else expect(buildNativeExecutionInput({ ...args, boundCommandBytes: true })).toEqual(whole);
  });
  it.each(["fresh", "legacy", "other-native", "other-provider"])("never spends a missing/different generation's read authority (%s)", async mode => {
    const { args, continuation: c } = await fixture(370000);
    const state = { nativeSessionId: mode === "other-native" ? "other" : "size-session",
      providerSessionId: mode === "other-provider" ? "other" : "provider", lastRunAt: "2026-02-01T00:00:00Z", readCommentIds: c.messages.map(m => m.id) };
    const original = buildNativeExecutionInput(args);
    const prepared = buildNativeExecutionInput({ ...args, boundCommandBytes: true, resumedSession: mode !== "fresh", continuationProviderSessionId: "provider",
      continuationReadState: mode === "legacy" ? { lastRunAt: state.lastRunAt, readCommentIds: state.readCommentIds } : state });
    expect(prepared.task.prompt).toBe(original.task.prompt);
    expect(prepared.task.prompt).not.toContain("History was cut for this turn");
  });
  it("failed write results remain whole even when the cut target is unreachable", async () => {
    const { args, continuation: c } = await fixture(0);
    c.completedActions = [{ runId: "previous", receiptId: "failed", operationId: "POST /api/issues/{id}/comments",
      result: { ok: false, status: 422, error: "validation", data: { id: "refused", body: "f".repeat(400000) } } }];
    expect(buildNativeExecutionInput({ ...args, boundCommandBytes: true })).toEqual(buildNativeExecutionInput(args));
  });
  it("M4 remains the final guard for additions that arrive after preparation", async () => {
    const { args } = await fixture(30000);
    const prepared = buildNativeExecutionInput({ ...args, boundCommandBytes: true });
    expect(() => assertNativeTurnCommandBound("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(prepared)), attachment: "a".repeat(500000) }))
      .toThrow(expect.objectContaining({ promptCause: expect.objectContaining({ kind: "command", measure: "command" }) }));
  });
  it("F3 chat keeps short input byte-identical", async () => {
    const { args } = await fixture(30000);
    args.conversationMode = true; args.issue.conversationAgentId = agentId;
    expect(buildNativeExecutionInput({ ...args, boundCommandBytes: true })).toEqual(buildNativeExecutionInput(args));
  });
});
