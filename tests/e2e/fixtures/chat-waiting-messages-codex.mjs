#!/usr/bin/env node
// Deterministic Codex app-server provider for the "waiting chat messages" browser journey. The production server, runner
// and page run every step; only the model and Pi's driver are replaced by this script. It keeps the Pi driver's
// attribution rule: the opening is read as `<turn>:input:opening`, a steered message as `<turn>:input:<commentId>`, and
// each final's `answers` names every message steered into the turn.
// Every turn works until the journey ends it, through files in CHAT_WAITING_DIR:
//   say         its text is published as one progress note (once per new text)
//   finish      removed by this script, which then writes the final "Answer <n>: ..." and completes the turn
//   steer.hold  while it exists, a steer is not accepted yet (the message stays unread)
//   start.hold  while it exists, thread/start and thread/resume are not answered (the session is still starting)
// It appends to `log` and writes its own and its Runner's process ids to `pids`. The Codex facade forwards no
// correlation id with a steer, so it asks the journey for the steered message's id at CHAT_WAITING_LOOKUP.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (chat-waiting-messages fixture)"); process.exit(0); }
const dir = process.env.CHAT_WAITING_DIR;
const lookup = process.env.CHAT_WAITING_LOOKUP ?? "";
const file = (name) => join(dir, name);
const note = (line) => appendFileSync(file("log"), `${line}\n`);
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const whenGone = (name, then) => existsSync(file(name)) ? setTimeout(() => whenGone(name, then), 100) : then();
const nextNumber = () => {
  const number = (Number(existsSync(file("turns")) && readFileSync(file("turns"), "utf8")) || 0) + 1;
  writeFileSync(file("turns"), String(number));
  return number;
};
let threadId = `chat-waiting-${randomUUID()}`;
let turn = null; // { id, number, steered: string[], said: string, poll }

const item = (turnId, id, text, phase, extra = {}) => {
  send({ method: "item/started", params: { threadId, turnId, item: { id, type: "agentMessage", phase, text: "" } } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: id, delta: text } });
  send({ method: "item/completed", params: { threadId, turnId, item: { id, type: "agentMessage", phase, text, ...extra } } });
};
const read = (turnId, id) => {
  for (const method of ["item/started", "item/completed"])
    send({ method, params: { threadId, turnId, item: { id: `${turnId}:input:${id}`, type: "userMessage", content: [] } } });
};
const end = (current, status) => {
  clearInterval(current.poll);
  if (turn === current) turn = null;
  send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status } } });
  if (current.number) note(`turn ${current.number} done`);
};

createInterface({ input: process.stdin }).on("line", (line) => {
  const request = JSON.parse(line);
  const { id, method, params } = request;
  if (!method) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    writeFileSync(file("pids"), `${process.pid} ${process.ppid}`);
    whenGone("start.hold", () => send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } }));
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === "turn/start") {
    const hello = JSON.stringify(params?.input ?? "").includes("Respond only with hello");
    const current = turn = { id: randomUUID(), number: hello ? 0 : nextNumber(), steered: [], said: "", poll: null };
    send({ id, result: { turn: { id: current.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: current.id, status: "inProgress" } } });
    if (hello) {
      item(current.id, `answer-${current.id}`, "hello", "final_answer", { answers: [] });
      end(current, "completed");
      return;
    }
    read(current.id, "opening");
    item(current.id, `${current.id}:m0:b0`, `Reading the plan, part ${current.number}.`, "commentary");
    note(`turn ${current.number} held`);
    current.poll = setInterval(() => {
      if (turn !== current) return clearInterval(current.poll);
      if (existsSync(file("say"))) {
        const text = readFileSync(file("say"), "utf8");
        if (text && text !== current.said) { current.said = text; item(current.id, `${current.id}:say:${randomUUID()}`, text, "commentary"); }
      }
      if (existsSync(file("finish"))) {
        rmSync(file("finish"), { force: true });
        item(current.id, `${current.id}:final`, `Answer ${current.number}: the checklist is in order.`, "final_answer", { answers: current.steered });
        end(current, "completed");
      }
    }, 100);
  } else if (method === "turn/steer") {
    const current = turn;
    if (!current || params?.expectedTurnId !== current.id) { send({ id, error: { code: -32600, message: "no active turn to steer" } }); return; }
    note(`steer received in turn ${current.number}`);
    const text = (params?.input ?? []).map((part) => part.text ?? "").join("\n");
    whenGone("steer.hold", async () => {
      const answer = await fetch(`${lookup}?${new URLSearchParams({ text })}`, { signal: AbortSignal.timeout(5000) }).catch(() => null);
      const commentId = answer?.ok ? (await answer.json().catch(() => ({}))).id : null;
      if (turn !== current) { send({ id, error: { code: -32600, message: "turn ended" } }); return; }
      send({ id, result: { accepted: true } });
      if (commentId) { current.steered.push(commentId); read(current.id, commentId); }
      note(`steer read in turn ${current.number}`);
    });
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    if (turn) end(turn, "interrupted");
  } else if (id != null) send({ id, result: {} });
});
