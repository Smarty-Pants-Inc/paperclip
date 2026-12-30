// A scripted Codex app-server behind the real Runner. It logs every text that enters its session.
// Its first task turn asks a question. Each later turn works until it is stopped. Text sent into a running turn is accepted at
// once and enters the session only when a Stop arrives; the report of that read follows the Stop, as real Codex can do.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (answer fixture)");
  process.exit(0);
}
// Each try of the flow names its own log, so a second try never reads the first one's.
const log = readFileSync(join(process.argv[2], "current"), "utf8");
const note = (kind, text) => appendFileSync(log, `${JSON.stringify({ kind, text })}\n`);
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
let threadId = randomUUID();
let turnId = null;
let waiting = [];
const event = (method, details) => send({ method, params: { threadId, turnId, ...details } });
const item = (value) => {
  event("item/started", { item: value });
  event("item/completed", { item: value });
};
const end = (status) => {
  const ended = turnId;
  turnId = null;
  send({ method: "turn/completed", params: { threadId, turn: { id: ended, status } } });
};
const ask = () => send({ id: "ask", method: "item/tool/call", params: { threadId, turnId, callId: "ask", tool: "request_human_input", arguments: {
  idempotencyKey: `club-${threadId}`, interactionKind: "questions", title: "One club", prompt: "Which club should the letter go to?",
  continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "club", prompt: "Which club should the letter go to?",
    selectionMode: "single", required: true, options: [{ id: "garden", label: "Garden club" }, { id: "chess", label: "Chess club" }] }] },
} } });

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  const reply = (result) => send({ id, result });
  const text = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, sessionId: threadId, turns: [], status: { type: turnId ? "active" : "idle" } } });
  else if (method === "thread/turns/list") reply({ data: turnId ? [{ id: turnId, status: "inProgress" }] : [], nextCursor: null });
  else if (method === "thread/items/list") reply({ data: [], nextCursor: null, backwardsCursor: null });
  else if (method === "turn/start") {
    turnId = randomUUID();
    reply({ turn: { id: turnId, status: "inProgress" } });
    event("turn/started", { turn: { id: turnId, status: "inProgress" } });
    item({ id: `${turnId}:opening`, type: "userMessage", content: [] });
    if (text.includes("Respond only with hello")) {
      item({ id: randomUUID(), type: "agentMessage", phase: "final_answer", text: "hello" });
      return end("completed");
    }
    const first = !existsSync(log);
    note("opening", text);
    if (first) ask();
    else item({ id: randomUUID(), type: "agentMessage", phase: "commentary", text: "Writing the letter now." });
  } else if (method === "turn/steer") {
    waiting.push(text);
    note("accepted", text);
    reply({ turnId });
  } else if (method === "turn/interrupt") {
    reply({});
    if (!turnId) return;
    for (const read of waiting.splice(0)) {
      note("read", read);
      item({ id: randomUUID(), type: "userMessage", content: [{ type: "text", text: read }] });
    }
    end("interrupted");
  } else if (id != null) reply({});
});
