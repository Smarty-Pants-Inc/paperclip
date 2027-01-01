#!/usr/bin/env node
// Scripted Codex app-server provider for the "creation cards keep their place" browser journey. Server, Runner and page run every step; only the
// model is this script. MAKE lets it run two scripts, as codemode does: each is one outer call, and inside it a real create_project or create_task.
// It then waits for the journey, which reads the open page, and answers. Every other message is answered at once.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (creation-cards fixture)"); process.exit(0); }
let threadId = `creation-cards-${randomUUID()}`, turn = null, calls = 0;
const pending = new Map();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const item = (current, method, value) => send({ method, params: { threadId, turnId: current.id, item: value } });
const say = (current, text, phase) => {
  const id = `${current.id}:m${++calls}`;
  item(current, "item/started", { id, type: "agentMessage", phase, text: "" });
  item(current, "item/completed", { id, type: "agentMessage", phase, text });
};
const callTool = (current, tool, args) => new Promise((resolve) => {
  const id = `tool-${++calls}-${current.id.slice(0, 6)}`;
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId: current.id, callId: id, tool, arguments: args } });
});
/** One script: the outer call starts first, ends last, and returns what the call inside it returned. */
const script = async (current, tool, args) => {
  const outer = { id: `script-${++calls}-${current.id.slice(0, 6)}`, type: "builtinToolCall", tool: "codemode" };
  item(current, "item/started", { ...outer, status: "inProgress" });
  const result = await callTool(current, tool, args);
  await fetch(`${process.env.CREATION_CARDS_JOURNEY}/inside?tool=${tool}`);
  item(current, "item/completed", { ...outer, status: "completed", output: `Script completed\n${JSON.stringify(result)}` });
};
const end = (current, status = "completed") => { turn = null; send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status } } }); };

async function play(current, input) {
  const name = /MAKE (\w+)/.exec(input.slice(input.lastIndexOf("MAKE ")))?.[1];
  if (current.makes && name) {
    say(current, "I make both now.", "commentary");
    await script(current, "create_project", { idempotencyKey: `project-${current.id}`, name: `Garden ${name}`, description: "Beans and peas." });
    await script(current, "create_task", { idempotencyKey: `task-${current.id}`, title: `Water ${name}`, status: "backlog" });
    say(current, "Both are made.", "commentary");
    await fetch(`${process.env.CREATION_CARDS_JOURNEY}/made`);
  }
  say(current, current.makes ? "The project and the task are ready." : "Noted.", "final_answer");
  end(current);
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const { id, method, params, result } = JSON.parse(line);
  if (!method) { pending.get(id)?.(result); pending.delete(id); return; }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "turn/start") {
    const input = (params?.input ?? []).map((part) => part.text ?? "").join("\n"), current = { id: randomUUID() };
    turn = current;
    send({ id, result: { turn: { id: current.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: current.id, status: "inProgress" } } });
    if (input.includes("Respond only with hello")) { say(current, "hello", "final_answer"); return end(current); }
    current.makes = (await (await fetch(`${process.env.CREATION_CARDS_JOURNEY}/newest`)).text()).includes("MAKE ");
    void play(current, input).catch((failure) => { console.error(failure); process.exit(1); });
  } else if (method === "turn/interrupt") { send({ id, result: {} }); if (turn) end(turn, "interrupted"); }
  else if (id != null) send({ id, result: {} });
});
