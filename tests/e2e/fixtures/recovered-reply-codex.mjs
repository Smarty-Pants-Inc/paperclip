#!/usr/bin/env node
// Only the model is scripted. Runner executes the tools and writes the real
// result. The fixture never opens a board connection or receives a board key.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (recovered reply fixture)");
  process.exit(0);
}

const reply = "Codex completed the fake turn.";
const waiting = "The ledgers are still being counted. I will look again later.";
const emoji = "I counted the inkwells and checked the ledgers. Everything is in order, including the extra pens in the bottom drawer. 😀 The final count is twelve.";
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
let threadId = randomUUID();
let turnId;
let answer;

function event(method, details) {
  send({ method, params: { threadId, turnId, ...details } });
}

function finalMessage(text, answers) {
  event("item/completed", {
    item: { id: randomUUID(), type: "agentMessage", status: "completed", phase: "final_answer", text, answers },
  });
}

function end(status) {
  event("turn/completed", { turn: { id: turnId, status } });
  turnId = undefined;
}

function tool(id, name, args) {
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: name, arguments: args } });
}

function report(id, revision, criteria) {
  tool(id, "paperclip_finish", {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded",
    summary: answer === emoji ? emoji : waiting,
    completionClaim: {
      contractRevision: revision, objectiveSatisfied: false,
      criteria: criteria.map(criterionId => ({ criterionId, status: "unknown", evidenceRefs: [] })),
      remainingWork: [{ description: "Look at the ledgers again", blocksCompletion: true }],
    },
    continuation: { kind: "monitor", summary: "Look again later", idempotencyKey: "wait-" + turnId },
    evidence: [], verification: [], artifacts: [], attentionRequests: [],
  });
}

// The tool can return the required contract in a nested JSON text block.
function contract(value) {
  if (typeof value === "string") {
    const match = /This turn requires ("[^"]+") with criterion IDs (\[[^\]]*\])/.exec(value);
    if (match) return [JSON.parse(match[1]), JSON.parse(match[2])];
    if (value.startsWith("{") || value.startsWith("[")) {
      try { return contract(JSON.parse(value)); } catch { return; }
    }
  } else if (value && typeof value === "object") {
    for (const part of Object.values(value)) {
      const found = contract(part);
      if (found) return found;
    }
  }
}

for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params, result, error } = JSON.parse(line);
  const respond = (result) => send({ id, result });
  if (!method) {
    if (id === "schedule") {
      if (!result?.success) end("failed");
      else report("report", "0", []);
    } else if (id === "report" || id === "corrected") {
      const required = id === "report" && contract(result ?? error);
      if (required) report("corrected", ...required);
      else {
        // Only the monitor report carries the requested text.
        finalMessage(reply);
        end(result?.success ? "completed" : "failed");
      }
    }
  } else if (method === "initialize") {
    respond({ user: { sessionId: threadId } });
  } else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? threadId;
    respond({ thread: { id: threadId, sessionId: threadId }, model: params.model, modelProvider: "openai" });
  } else if (method === "thread/read") {
    respond({ thread: { id: threadId, turns: [] } });
  } else if (method === "turn/start") {
    turnId = randomUUID();
    const turn = { id: turnId, status: "inProgress" };
    respond({ turn });
    event("turn/started", { turn });
    const input = JSON.stringify(params.input);
    answer = input.includes("EMOJI-ANSWER") ? emoji : reply;
    const until = /WAIT-UNTIL:([0-9T:Z.-]+)/.exec(input);
    if (input.includes("WAIT-FOR-STEER")) {
      finalMessage("There are six inkwells.", []);
    } else if (until) {
      tool("schedule", "set_task_monitor", {
        idempotencyKey: "monitor-" + turnId,
        monitor: { nextCheckAt: until[1], notes: "Look at the ledgers again." },
      });
    } else {
      finalMessage(input.includes("Respond only with hello") ? "hello" : answer);
      end("completed");
    }
  } else if (method === "turn/steer") {
    const input = /EMOJI-REPLY-TO:(\S+):input:(\S+)/.exec(params.input[0].text);
    if (!input || input[1] !== turnId) throw new Error("Expected a steer for the active turn");
    respond({ accepted: true });
    event("item/completed", { item: { id: turnId + ":input:" + input[2], type: "userMessage", content: [] } });
    finalMessage(emoji, [input[2]]);
    end("completed");
  } else if (method === "turn/interrupt") {
    respond({});
    if (turnId) end("interrupted");
  } else if (id != null) respond({});
}
