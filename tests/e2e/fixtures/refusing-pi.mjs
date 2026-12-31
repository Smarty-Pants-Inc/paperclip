#!/usr/bin/env node
// Deterministic stand-in for Pi's driver, for the flow in which a model provider refuses a task's text.
// The production server, runner and page run every step; the model and Pi's driver are replaced by this script. While no Claude model runs,
// it says a word and then declines the text of a task that carries DECLINED-TEXT, typed as Pi's driver types a refusal, and every later
// turn of that conversation. A text that carries DECLINED-BY-BOTH it declines on Claude Opus, too. Any other turn does its work and
// finishes the task, whatever its text. So it shows which turns the server starts, on which model, and not what a real provider accepts.
// Every turn it is asked for is one line of <folder>/turns.log.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, writeFileSync } from "node:fs";
import path from "node:path";
import { createInterface } from "node:readline";

const folder = process.argv[2];
let threadId = `refusing-pi-${randomUUID()}`, model = null, finishing = null;
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const complete = (id, turn) => send({ method: "turn/completed", params: { threadId, turn: { id, ...turn } } });
const say = (turnId, name, phase, text) => {
  const item = { id: `${name}-${turnId}`, type: "agentMessage", phase };
  send({ method: "item/started", params: { threadId, turnId, item: { ...item, text: "" } } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: item.id, delta: text } });
  send({ method: "item/completed", params: { threadId, turnId, item: { ...item, text } } });
};
const message = "This content was flagged for possible cybersecurity risk. If this seems wrong, try rephrasing your request.";
const REFUSAL = { code: "provider_policy_refusal", message, providerFailure: { schema: "paperclip.provider-failure.v1", provider: "pi_rpc", phase: "turn",
  category: "invalid_request", providerCode: "provider_policy_refusal", retryability: "requires_action", message } };
/** The report on the contract that this turn names: a person's message makes a new revision of it. */
const result = (input) => ({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "The store room is counted.",
  completionClaim: { contractRevision: input.match(/\\"completion(?:Contract)?\\":\{\\"revision\\":\\"([^"\\]+)/)?.[1] ?? "1", objectiveSatisfied: true, criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
  evidence: [], verification: [], artifacts: [], attentionRequests: [] });

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (id === "finish" && !method && finishing) {
    const turnId = finishing;
    finishing = null;
    say(turnId, "answer", "final_answer", "I counted them: twelve.");
    complete(turnId, { status: "completed" });
  } else if (method === "initialize") send({ id, result: { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "fixture" } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    model = params?.model ?? model;
    send({ id, result: { model, thread: { id: threadId, sessionId: threadId, cwd: params?.cwd } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === "turn/start") {
    const turnId = randomUUID(), input = JSON.stringify(params?.input ?? ""), mark = path.join(folder, `${threadId}.declined`);
    const declined = String(model).includes("claude") ? model === "gateway/claude-opus-5-5" && input.includes("DECLINED-BY-BOTH") : input.includes("DECLINED-TEXT") || existsSync(mark);
    if (declined) writeFileSync(mark, "");
    appendFileSync(path.join(folder, "turns.log"), `${JSON.stringify({ threadId, model, declined })}\n`);
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    if (declined) {
      say(turnId, "note", "commentary", "I looked at the store room.");
      complete(turnId, { status: "failed", error: REFUSAL });
    } else {
      finishing = turnId;
      send({ id: "finish", method: "item/tool/call", params: { threadId, turnId, callId: `finish-${turnId}`, tool: "paperclip_finish", arguments: result(input) } });
    }
  } else if (id !== undefined && method) send({ id, result: {} });
});
