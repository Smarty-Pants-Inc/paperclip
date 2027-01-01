#!/usr/bin/env node
// Scripted Codex app-server provider for the "a card answer while the agent works" browser journey. The server, runner and page
// run every step; only the model is this script. Its first task turn asks a question on a card. Each later turn says it
// is working and stays open until it is interrupted. Text sent into a running turn is accepted once the journey has
// written "take" into its gate folder, and is never read.
// It writes one line per turn and per text sent into a turn into the file the gate folder names in "current".
import { appendFileSync, existsSync, readFileSync, watch } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (card-answer fixture)"); process.exit(0); }
const gate = process.env.CARD_ANSWER_GATE;
if (!gate) throw new Error("CARD_ANSWER_GATE must name the journey's gate folder");
let threadId = randomUUID();
let turnId = null;
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const log = () => readFileSync(join(gate, "current"), "utf8");
const note = (kind, text) => appendFileSync(log(), `${JSON.stringify({ kind, text })}\n`);
const event = (method, details) => send({ method, params: { threadId, turnId, ...details } });
const item = (value) => { event("item/started", { item: value }); event("item/completed", { item: value }); };
/** Resolves when the journey writes the file: an event, not a timer. */
function written(name) {
  const file = join(gate, name);
  return new Promise((resolve) => {
    const watcher = watch(gate, () => { if (existsSync(file)) { watcher.close(); resolve(); } });
    if (existsSync(file)) { watcher.close(); resolve(); }
  });
}
const end = (status) => {
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status } } });
  turnId = null;
};
const ask = () => send({ id: "ask", method: "item/tool/call", params: { threadId, turnId, callId: "ask", tool: "request_human_input", arguments: {
  idempotencyKey: `club-${threadId}`, interactionKind: "questions", title: "One club", prompt: "Which club should the letter go to?",
  continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "club", prompt: "Which club should the letter go to?",
    selectionMode: "single", required: true, options: [{ id: "garden", label: "Garden club" }, { id: "chess", label: "Chess club" }] }] },
} } });

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) {
    // The card is saved. Where the server lets the turn go on after its question, the agent ends it here.
    if (id === "ask" && turnId) {
      item({ id: randomUUID(), type: "agentMessage", phase: "final_answer", text: "Which club? I have asked on a card." });
      end("completed");
    }
    return;
  }
  const reply = (result) => send({ id, result });
  const text = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    reply({ model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, sessionId: threadId, turns: [], status: { type: turnId ? "active" : "idle" } } });
  else if (method === "thread/turns/list") reply({ data: turnId ? [{ id: turnId, status: "inProgress" }] : [], nextCursor: null });
  else if (method === "thread/items/list") reply({ data: [], nextCursor: null, backwardsCursor: null });
  else if (method === "turn/start") {
    turnId = randomUUID();
    reply({ turn: { id: turnId, status: "inProgress" } });
    event("turn/started", { turn: { id: turnId, status: "inProgress" } });
    item({ id: `${turnId}:opening`, type: "userMessage", content: [] });
    // The server's own check of a new agent asks for one word.
    if (text.includes("Respond only with hello")) {
      item({ id: randomUUID(), type: "agentMessage", phase: "final_answer", text: "hello" });
      return end("completed");
    }
    const first = !existsSync(log());
    note("opening", text);
    if (first) ask();
    else item({ id: randomUUID(), type: "agentMessage", phase: "commentary", text: "Writing the letter now." });
  } else if (method === "turn/steer") {
    note("sent", text);
    void written("take").then(() => reply({ turnId }));
  } else if (method === "turn/interrupt") {
    reply({});
    if (turnId) end("interrupted");
  } else if (id != null) reply({});
});
