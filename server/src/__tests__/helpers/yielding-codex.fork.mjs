#!/usr/bin/env node
// Fork. Only the model is a stand-in: it speaks the Codex app-server protocol to the real Runner, and ends its turn with
// "yielded". What it writes is named in the task's description, as `<<{"final": ..., "summary": ...}>>`.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import path from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (yielding fixture)"); process.exit(0); }
const brokenOff = path.join(process.env.PAPERCLIP_YIELDING_CODEX_DIR ?? import.meta.dirname, "broken-off.json");
let threadId = `fixture-${randomUUID()}`, turnId, calls = 0;
let contract = { revision: "1", criteria: [{ id: "objective" }] };
const pending = new Map();
const send = value => process.stdout.write(`${JSON.stringify(value)}\n`);
const call = (tool, args) => new Promise((resolve, reject) => {
  const id = `tool-${++calls}`;
  pending.set(id, { resolve, reject });
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } });
});
const say = text => send({ method: "item/completed", params: { threadId, turnId,
  item: { id: `answer-${turnId}`, type: "agentMessage", phase: "final_answer", text } } });
const end = error => send({ method: "turn/completed", params: { threadId,
  turn: error ? { id: turnId, status: "failed", error: { message: error.message } } : { id: turnId, status: "completed" } } });

async function work(prompt) {
  if (prompt.includes("Respond only with hello.")) { say("hello"); end(); return; }
  let plan = JSON.parse(prompt.match(/<<(\{.*?\})>>/)?.[1].replaceAll('\\"', '"').replaceAll('\\\\"', '"') ?? "{}");
  if (existsSync(brokenOff)) { // The attempt before this one broke off. This one answers in its summary only.
    plan = { ...JSON.parse(readFileSync(brokenOff, "utf8")), breaksOffAfter: undefined };
    rmSync(brokenOff);
  } else if (plan.breaksOffAfter) {
    writeFileSync(brokenOff, JSON.stringify(plan));
    say(plan.breaksOffAfter);
    setTimeout(() => process.exit(1), 1_000);
    return;
  }
  if (plan.note) await call("report_progress", { idempotencyKey: `note-${turnId}`, body: plan.note });
  // The Runner parks a turn at its own card, and hears nothing that the turn says later.
  if (plan.final && plan.card) say(plan.final);
  if (plan.card) await call("request_human_input", { interactionKind: "questions", title: plan.card, prompt: plan.card, continuationPolicy: "wake_assignee",
    idempotencyKey: `card-${turnId}`, payload: { version: 1, questions: [{ id: "q1", prompt: plan.card, selectionMode: "single", required: true,
      options: [{ id: "a", label: "One" }, { id: "b", label: "Two" }] }] } });
  await call("paperclip_finish", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: plan.summary ?? "Answered; waiting for your reply.",
    completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true, remainingWork: [],
      criteria: contract.criteria.map(({ id }) => ({ criterionId: id, status: "satisfied", evidenceRefs: ["fixture:answer"] })) },
    evidence: [{ ref: "fixture:answer" }], verification: [{ commandOrCheck: "Fixture outcome", status: "passed" }], attentionRequests: [], artifacts: [],
    continuation: { kind: "response_wake", summary: "Waiting for your reply.", idempotencyKey: `wait-${turnId}` } });
  if (plan.final && !plan.card) say(plan.final);
  end();
}

createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params, result, error } = JSON.parse(line);
  if (!method && pending.has(id)) {
    const { resolve, reject } = pending.get(id);
    pending.delete(id);
    if (error) reject(new Error(error.message)); else resolve(result);
  } else if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    send({ id, result: { model: params?.model ?? "test-model", modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/goal/get") send({ id, result: { goal: null } });
  else if (method === "thread/read") send({ id, result: { thread: { id: params?.threadId ?? threadId, status: { type: "idle" }, turns: [] } } });
  else if (method === "turn/start") {
    for (const part of params?.input ?? []) try {
      const outer = JSON.parse(part.text), envelope = typeof outer.message === "string" ? JSON.parse(outer.message) : outer;
      contract = envelope.task?.completionContract ?? envelope.completionContract ?? contract;
    } catch { /* Text that is no envelope names no contract. */ }
    turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    // After the Runner has accepted the turn.
    const input = (params?.input ?? []).map(part => part.text ?? "").join("\n");
    setTimeout(() => void work(input).catch(end), 50);
  } else if (id != null) send({ id, result: {} });
});
