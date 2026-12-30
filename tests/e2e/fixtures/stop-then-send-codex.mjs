#!/usr/bin/env node
// Scripted Codex app-server provider for the "stop, then send" browser journey. The server, runner and page run every
// step; only the model is this script. A reply says it is working and then stays open until it is interrupted.
// The journey's gate folder (STOP_SEND_GATE) makes a slow session start: while it holds a file named "hold", opening a
// session writes "opening" and answers only once the journey has written "release". It writes "turns.log", one line per reply.
import { appendFileSync, existsSync, watch, writeFileSync } from "node:fs";
import { randomUUID } from "node:crypto";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (stop-then-send fixture)"); process.exit(0); }
const gate = process.env.STOP_SEND_GATE;
if (!gate) throw new Error("STOP_SEND_GATE must name the journey's gate folder");
let threadId = `stop-then-send-${randomUUID()}`;
let turn = null;
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);

/** Resolves when the journey writes the file: an event, not a timer. */
function written(name) {
  const file = join(gate, name);
  return new Promise((resolve) => {
    const watcher = watch(gate, () => { if (existsSync(file)) { watcher.close(); resolve(); } });
    if (existsSync(file)) { watcher.close(); resolve(); }
  });
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (existsSync(join(gate, "hold"))) {
      writeFileSync(join(gate, "opening"), method);
      await written("release");
    }
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === "thread/turns/list" || method === "thread/items/list") send({ id, result: { data: [], nextCursor: null } });
  else if (method === "turn/start") {
    turn = randomUUID();
    send({ id, result: { turn: { id: turn, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turn, status: "inProgress" } } });
    // The server's own check of a new agent asks for one word; it is not one of the chat's replies.
    if (JSON.stringify(params?.input ?? "").includes("Respond only with hello")) {
      const hello = { id: `${turn}:hello`, type: "agentMessage", phase: "final_answer", text: "hello" };
      send({ method: "item/started", params: { threadId, turnId: turn, item: { ...hello, text: "" } } });
      send({ method: "item/completed", params: { threadId, turnId: turn, item: hello } });
      send({ method: "turn/completed", params: { threadId, turn: { id: turn, status: "completed" } } });
      turn = null;
      return;
    }
    const item = { id: `${turn}:message`, type: "agentMessage", phase: "commentary" };
    send({ method: "item/started", params: { threadId, turnId: turn, item: { ...item, text: "" } } });
    send({ method: "item/agentMessage/delta", params: { threadId, turnId: turn, itemId: item.id, delta: "Working on it." } });
    send({ method: "item/completed", params: { threadId, turnId: turn, item: { ...item, text: "Working on it." } } });
    appendFileSync(join(gate, "turns.log"), `${turn}\n`);
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    if (turn) send({ method: "turn/completed", params: { threadId, turn: { id: turn, status: "interrupted" } } });
    turn = null;
  } else if (id != null) send({ id, result: {} });
});
