#!/usr/bin/env node
// Deterministic stand-in for the model. The production server, Rust runner and tool authority still run every
// turn. The agent's model name picks how its turns go, so each case is its own agent. A turn falls only once a
// request carries the word WORD-FALL; a turn before that answers normally.
//   once    that first turn is refused before a word is written, later turns answer
//   busy    that turn retries against a busy provider until it falls, later turns answer
//   always  every turn from then on falls until the file healthy-<model> exists
//   half    that turn writes part of an answer and falls, later turns answer
// Every turn after a fall waits while the file hold-<model> exists, so a case can read the page before the next
// try does anything. A model name that ends in "-task" also reports its task as done. turns.jsonl logs each turn.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (falling turn fixture)");
  process.exit(0);
}
const dir = dirname(process.argv[process.argv.indexOf("--call-log") + 1]);
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const pending = new Map();
let threadId = `fixture-${randomUUID()}`;
let model = "fixture";
let calls = 0;
let contract = { revision: "1", criterionIds: ["objective"] };
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

const call = (turnId, tool, args) => new Promise((resolve, reject) => {
  const id = `stand-in-tool-${++calls}`;
  pending.set(id, { resolve, reject });
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } });
});

function say(turnId, text, { phase = "final_answer", complete = true } = {}) {
  const item = { id: `said-${randomUUID()}`, type: "agentMessage", phase, text: "" };
  send({ method: "item/started", params: { threadId, turnId, item } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: item.id, delta: text } });
  if (complete) send({ method: "item/completed", params: { threadId, turnId, item: { ...item, text } } });
}

const end = (turnId, status, error) => send({ method: "turn/completed",
  params: { threadId, turn: { id: turnId, status, ...(error ? { error } : {}) } } });

async function busy(turnId) {
  const error = { message: "The server is overloaded (stand-in).", codexErrorInfo: "serverOverloaded" };
  for (const attempt of [1, 2]) {
    send({ method: "error", params: { threadId, turnId, willRetry: true,
      error: { ...error, message: `Reconnecting... ${attempt}/2`, additionalDetails: error.message } } });
    await sleep(300);
  }
  send({ method: "error", params: { threadId, turnId, willRetry: false, error } });
  end(turnId, "failed", error);
}

async function run(turnId, input) {
  if (input.includes("Respond only with hello")) {
    say(turnId, "hello");
    return end(turnId, "completed");
  }
  const behaviour = /^stand-in-(once|busy|always|half)\b/.exec(model)?.[1];
  const words = [...new Set(input.match(/\bWORD-[A-Z0-9]+\b/g) ?? [])];
  const fallen = join(dir, `fallen-${model}`);
  const falls = !existsSync(fallen) && words.includes("WORD-FALL");
  appendFileSync(join(dir, "turns.jsonl"), `${JSON.stringify({ at: Date.now(), model, words, first: falls })}\n`);
  if (falls) writeFileSync(fallen, "");
  else while (existsSync(fallen) && existsSync(join(dir, `hold-${model}`))) await sleep(100);
  if (behaviour === "always" && existsSync(fallen) && !existsSync(join(dir, `healthy-${model}`))) return busy(turnId);
  if (falls && behaviour === "busy") return busy(turnId);
  if (falls && behaviour === "once") {
    return end(turnId, "failed", { message: "made-up refusal (stand-in)", codexErrorInfo: "other" });
  }
  if (falls && behaviour === "half") {
    say(turnId, "First, measure the wall from the floor to the ceiling.", { phase: "commentary" });
    await sleep(1_000);
    return end(turnId, "failed", { message: "made-up break (stand-in)", codexErrorInfo: "other" });
  }
  const answer = "The plan is ready: buy the paint on Monday.";
  if (model.endsWith("-task")) {
    await call(turnId, "paperclip_finish", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done",
      summary: answer, completionClaim: { contractRevision: contract.revision, objectiveSatisfied: true,
        criteria: contract.criterionIds.map((criterionId) => ({ criterionId, status: "satisfied",
          evidenceRefs: ["stand-in:answer"] })), remainingWork: [] },
      evidence: [{ ref: "stand-in:answer" }], verification: [{ commandOrCheck: "Stand-in outcome", status: "passed" }],
      attentionRequests: [], artifacts: [] });
  }
  say(turnId, answer);
  end(turnId, "completed");
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  if (!message.method) {
    const promise = pending.get(message.id);
    pending.delete(message.id);
    if (promise) message.error ? promise.reject(new Error(message.error.message)) : promise.resolve(message.result);
    return;
  }
  const { id, method, params } = message;
  if (params?.model) model = params.model;
  if (params?.completionContract) contract = params.completionContract;
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    send({ id, result: { model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") {
    send({ id, result: { thread: { id: threadId, status: { type: "idle" }, turns: [] } } });
  }
  else if (method === "turn/start") {
    const input = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
    for (const part of params?.input ?? []) {
      try {
        const outer = JSON.parse(part.text);
        const envelope = typeof outer.message === "string" ? JSON.parse(outer.message) : outer;
        const found = envelope.task?.completionContract ?? envelope.completionContract;
        if (found?.revision && found.criteria) {
          contract = { revision: found.revision, criterionIds: found.criteria.map((criterion) => criterion.id) };
        }
      } catch { /* Ordinary text carries no contract. */ }
    }
    const turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    // Model output comes on a later tick, after the runner has accepted turn/start.
    setTimeout(() => void run(turnId, input).catch((error) => {
      process.stderr.write(`Falling turn fixture: ${error.message}\n`);
      end(turnId, "failed", { message: error.message });
    }), 50);
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    end(params?.turnId, "interrupted");
  } else if (id != null) send({ id, result: {} });
});
