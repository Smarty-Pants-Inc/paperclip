#!/usr/bin/env node
// Deterministic Codex app-server provider for the "a question doesn't cut the reply off" browser journey.
// The production server, Runner and page run every step; the model and Pi's driver are replaced by this script, which keeps the Pi driver's
// attribution rule: the opening is heard as `<turn>:input:opening`, a steered message as `<turn>:input:<commentId>`, and the final's `answers`
// names the steered messages it answers.
// The turn that is opened by ONE takes TWO, THREE and FOUR in, puts up a question with the real card tool, and then writes one answer for the four.
// QUESTION-ANSWERED-IN-THE-TURN in ONE: it writes that answer only once the person has answered the card. The turn that is opened by FIVE waits for
// the card's answer in the same way. Every other turn answers at once what it was started with.
// The script has no board access and writes no file. What it can't know from the protocol it asks the journey for on a loopback address
// (CHAT_QUESTION_LOOKUP): the id and name of a steered message, what opened the running turn, and whether the card is answered.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (chat-question-keeps-turn fixture)"); process.exit(0); }
const lookup = process.env.CHAT_QUESTION_LOOKUP ?? "";
const HANG_GUARD_MS = 60_000;
let threadId = `chat-question-${randomUUID()}`, turn = null, asked = false, calls = 0;
const pending = new Map();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
/** The journey answers when it knows; `wait` asks it to hold the answer until the thing has happened. */
const ask = (path, query = {}) => fetch(`${lookup}/${path}?${new URLSearchParams(query)}`, { signal: AbortSignal.timeout(HANG_GUARD_MS) }).then((response) => response.json()).catch(() => ({}));
const item = (current, method, value) => send({ method, params: { threadId, turnId: current.id, item: value } });
const say = (current, id, text, phase, extra = {}) => {
  item(current, "item/started", { id, type: "agentMessage", phase, text: "" });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId: current.id, itemId: id, delta: text } });
  item(current, "item/completed", { id, type: "agentMessage", phase, text, ...extra });
};
const heard = (current, id) => { for (const method of ["item/started", "item/completed"]) item(current, method, { id, type: "userMessage", content: [] }); };
const callTool = (current, tool, args) => new Promise((resolve, reject) => {
  const id = `tool-${++calls}-${current.id.slice(0, 6)}`;
  pending.set(id, { resolve, reject });
  send({ id, method: "item/tool/call", params: { threadId, turnId: current.id, callId: id, tool, arguments: args } });
});
const live = (current) => turn === current;

async function takeIn(current) {
  while (live(current) && current.steers.length < 3) await new Promise((resolve) => { current.steered = resolve; });
  for (const steer of current.steers) heard(current, `${current.id}:input:${steer.id}`);
}

async function play(current) {
  say(current, `${current.id}:m0`, "Working on it.", "commentary");
  if (current.names.includes("ONE") && !asked) {
    await takeIn(current);
    if (!live(current)) return;
    asked = true;
    await callTool(current, "request_human_input", { idempotencyKey: `colour-${current.id}`, interactionKind: "questions", title: "Which colour?", prompt: "Which colour for the gate?",
      continuationPolicy: "wake_assignee", payload: { version: 1, questions: [{ id: "q1", prompt: "Which colour for the gate?", selectionMode: "single", required: true,
        options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } });
    if (current.input.includes("QUESTION-ANSWERED-IN-THE-TURN")) await ask("card-answered");
  } else if (current.names.includes("FIVE")) await ask("card-answered");
  if (!live(current)) return;
  const names = [...current.names, ...current.steers.map((steer) => steer.name)];
  say(current, `${current.id}:m1`, `Answer for ${names.join(" and ") || "nothing"}.`, "final_answer", { answers: current.steers.map((steer) => steer.id) });
  send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "completed" } } });
  turn = null;
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const { id, method, params, result, error } = JSON.parse(line);
  if (!method) {
    const call = pending.get(id);
    pending.delete(id);
    if (error) call?.reject(new Error(JSON.stringify(error))); else call?.resolve(result);
    return;
  }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) { threadId = params.threadId; asked = true; }
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "turn/start") {
    const input = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
    const current = { id: randomUUID(), input, names: [], steers: [], steered: () => {} };
    turn = current;
    send({ id, result: { turn: { id: current.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: current.id, status: "inProgress" } } });
    if (input.includes("Respond only with hello")) {
      say(current, `${current.id}:hello`, "hello", "final_answer", { answers: [] });
      send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "completed" } } });
      turn = null;
      return;
    }
    // The person's choice on a card comes as an answer in what the server hands to the model.
    current.names = [...((await ask("opened-by")).names ?? []), ...(/"interactionResponses":\[\{/.test(input) ? ["CARD"] : [])];
    heard(current, `${current.id}:input:opening`);
    void play(current).catch((failure) => { console.error(failure); process.exit(1); });
  } else if (method === "turn/steer") {
    const current = turn, text = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
    if (!current || params?.expectedTurnId !== current.id) { send({ id, error: { code: -32600, message: "no active turn to steer" } }); return; }
    current.steers.push(await ask("message", { text }));
    send({ id, result: { accepted: true } });
    current.steered();
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    const current = turn;
    if (!current) return;
    turn = null;
    current.steered();
    send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "interrupted" } } });
  } else if (id != null) send({ id, result: {} });
});
