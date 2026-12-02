import { readFileSync } from "node:fs";
import { describe, expect, it } from "vitest";
import type { ExecutionContinuationEnvelope } from "@paperclipai/shared";
import { buildNativeExecutionInput, budgetNativeFreshFallback } from "./native-execution-input.js";
import { nativeFreshHistoryProjection, nativeMessageReferenceRevision, NATIVE_TURN_COMMAND_MAX_BYTES,
  nativeTurnCommandBytes, type NativeContinuationCoverage } from "./native-turn-budget.js";
import { buildNativeModelEnvelope } from "../../vendor/paperclip-runner/index.js";

// This replay uses the captured real-Postgres baseline identities exactly; it
// does not normalize bodies/metadata or reconstruct expected renderer output.
const root = process.env.C2_BASELINE_ARTIFACTS!;
function load(name: string) { return JSON.parse(readFileSync(`${root}/${name}.json`, "utf8")); }
function args(snapshot: ReturnType<typeof load>, fresh: boolean) {
  const x = snapshot.execution, i = snapshot.immutableInput;
  return { companyId: x.binding.companyId, agentId: x.binding.agentId, runId: x.binding.runId,
    provider: "pi_rpc" as const, normalizedSessionId: x.session.normalizedSessionId, resumedSession: !fresh, conversationMode: snapshot.before === null,
    continuationProviderSessionId: i.continuationReadState?.providerSessionId, sessionContinuity: "continuous" as const,
    issue: { id: x.binding.issueId, identifier: x.task.identifier, title: x.task.title, description: x.task.description, workMode: "standard" },
    taskPrompt: i.taskPrompt, wakePayload: structuredClone(i.wakePayload), boundCommandBytes: true,
    continuationReadState: i.continuationReadState, lifecyclePolicy: i.lifecyclePolicy,
    workspace: i.workspace, runtimeContext: i.runtimeContext, completionContract: i.completionContract };
}

describe("C2 references: exact baseline controls and protection", () => {
  it.each(["F7-continued", "F7-under-continued"])("%s final model command is byte-identical on the same frozen source", name => {
    const snapshot = load(name);
    const built = buildNativeExecutionInput(args(snapshot, false));
    expect(JSON.stringify(buildNativeModelEnvelope(built))).toBe(JSON.stringify(snapshot.finalEnvelope));
  });

  it.each(["F3", "F5", "F6"])("%s exact final envelope unchanged using the frozen baseline handoff", cell => {
    const snapshot = JSON.parse(readFileSync(`${process.env.C2_CONTROL_ARTIFACTS}/${cell}-fresh.json`, "utf8"));
    const built = buildNativeExecutionInput(args(snapshot, true));
    const envelope = buildNativeModelEnvelope(built);
    if (snapshot.handoff) envelope.task.prompt = `${snapshot.handoff}\n\n${envelope.task.prompt}`;
    expect(JSON.stringify(envelope)).toBe(JSON.stringify(snapshot.finalEnvelope));
  });

  it("F7-under stays whole in preparation; revised A4 provides the separate handoff note", () => {
    const snapshot = load("F7-under-continued"), input = args(snapshot, true);
    let bounded: ExecutionContinuationEnvelope | undefined;
    const built = buildNativeExecutionInput({ ...input, onContinuationBudgeted: v => { bounded = v; } });
    expect((bounded?.coverage as NativeContinuationCoverage | undefined)?.byReference).toBeUndefined();
    const whole = buildNativeExecutionInput({ ...input, boundCommandBytes: false });
    expect(buildNativeModelEnvelope(built)).toEqual(buildNativeModelEnvelope(whole));
    expect(nativeTurnCommandBytes("turn.start", { text: JSON.stringify(buildNativeModelEnvelope(built)) })).toBeLessThan(NATIVE_TURN_COMMAND_MAX_BYTES);
  });

  it("fresh fallback references own history, updates the loader snapshot, and is idempotent", () => {
    const snapshot = load("F7-continued"), input = args(snapshot, true);
    const built = buildNativeExecutionInput({ ...input, boundCommandBytes: false });
    const originalPersons = input.wakePayload.executionContinuation.messages.filter((m: any) => m.authorType === "user");
    const bounded = budgetNativeFreshFallback(built, input.wakePayload)!;
    expect((bounded.coverage as NativeContinuationCoverage).byReference!.length).toBeGreaterThan(0);
    expect(nativeFreshHistoryProjection(input.wakePayload.executionContinuation)).toEqual(bounded);
    expect(input.wakePayload.executionContinuation.messages).toHaveLength(163);
    expect(bounded.messages.filter(m => m.authorType === "user")).toEqual(originalPersons);
    const first = structuredClone(bounded), firstPrompt = built.task.prompt;
    const again = budgetNativeFreshFallback(built, input.wakePayload)!;
    expect(again).toEqual(first);
    expect(built.task.prompt).toBe(firstPrompt);
  });

  it("disabled retrieval fails closed rather than referencing unavailable history", () => {
    const old = process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED;
    process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED = "false";
    try { expect(() => buildNativeExecutionInput(args(load("F7-continued"), true))).toThrow("native_turn_prompt_exceeds_command_bound"); }
    finally { if (old === undefined) delete process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED; else process.env.PAPERCLIP_RUNNER_API_TOOLS_ENABLED = old; }
  });

  it("only the exact own agent can be referenced; persons, system and other agents survive", () => {
    const snapshot = load("F7-continued"), input = args(snapshot, true);
    const source = input.wakePayload.executionContinuation as ExecutionContinuationEnvelope;
    const own = source.messages.find(m => m.authorType === "agent")!;
    const extra = [
      { ...own, id: "other-agent", authorId: "some-other-agent", body: "Other agent's required evidence" },
      { ...own, id: "person-run", authorType: "user" as const, authorId: "local-board", createdByRunId: "some-run", body: "Person-authored message with run provenance" },
      { ...own, id: "system", authorType: "system" as const, body: "System instruction stays whole" },
    ];
    source.messages.unshift(...extra);
    const protectedIds = new Set(extra.map(m => m.id));
    let saved: ExecutionContinuationEnvelope | undefined;
    buildNativeExecutionInput({ ...input, onContinuationBudgeted: value => { saved = value; } });
    expect(saved!.messages.filter(m => protectedIds.has(m.id))).toEqual(extra);
    expect((saved!.coverage as NativeContinuationCoverage).byReference!.some(r => protectedIds.has(r.id))).toBe(false);
  });

  it("reference revisions change on edit, deletion, author, provenance and trust", () => {
    const m = load("F7-continued").before.messages.find((m: any) => m.authorType === "agent");
    const original = nativeMessageReferenceRevision(m);
    for (const changes of [{ body: m.body + "edit" }, { deleted: true }, { authorId: "other" }, { createdByRunId: "other" }, { sourceTrust: { kind: "quarantined" } }]) {
      expect(nativeMessageReferenceRevision({ ...m, ...changes })).not.toBe(original);
    }
  });
});
