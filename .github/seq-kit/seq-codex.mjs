#!/usr/bin/env node
// Stand-in model (Codex app-server protocol) for one whole chat sequence. It keeps the Pi driver's attribution rule: the opening is heard as
// `<turn>:input:opening`, a steered message as `<turn>:input:<commentId>`, and the final's `answers` names the steered messages.
// The first turn takes ONE and waits for TWO, THREE and FOUR, then puts up a question card with the real card tool, then writes one answer for all it was given.
// Every other turn works for SEQ_HOLD ms, takes what is steered into it and answers. The harness says which messages opened the running turn.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";
if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (sequence fixture)"); process.exit(0); }
const dir = process.env.SEQ_DIR, lookup = process.env.SEQ_LOOKUP, hold = +(process.env.SEQ_HOLD ?? 5000), cardWhile = process.env.SEQ_CARD_WHILE === "first";
let threadId = `seq-${randomUUID()}`, turn = null, seq = 0;
const pending = new Map();
const send = v => process.stdout.write(`${JSON.stringify(v)}\n`);
const log = v => appendFileSync(`${dir}/provider.log`, `${new Date().toISOString()} ${JSON.stringify(v)}\n`);
const ask = (path, q = {}) => fetch(`${lookup}${path}?${new URLSearchParams(q)}`).then(r => r.json()).catch(() => ({}));
const sleep = ms => new Promise(r => setTimeout(r, ms));
const message = (t, id, text, phase, extra = {}) => {
  send({ method: "item/started", params: { threadId, turnId: t, item: { id, type: "agentMessage", phase, text: "" } } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId: t, itemId: id, delta: text } });
  send({ method: "item/completed", params: { threadId, turnId: t, item: { id, type: "agentMessage", phase, text, ...extra } } });
};
const heard = (t, id) => { for (const method of ["item/started", "item/completed"]) send({ method, params: { threadId, turnId: t, item: { id, type: "userMessage", content: [] } } }); };
const tool = (cur, name, args) => new Promise((resolve, reject) => { const id = `tool-${++seq}-${cur.id.slice(0, 6)}`; pending.set(id, { resolve, reject });
  send({ id, method: "item/tool/call", params: { threadId, turnId: cur.id, callId: id, tool: name, arguments: args } }); });
const end = cur => { if (turn !== cur) return; send({ method: "turn/completed", params: { threadId, turn: { id: cur.id, status: "completed" } } }); turn = null; };
async function play(cur) {
  const live = () => turn === cur;
  message(cur.id, `${cur.id}:m0:b0`, "Working on it.", "commentary");
  const until = Date.now() + 25_000;
  const flag = `${dir}/asked-${(await ask("chat")).chat}`;
  if (cur.names.includes("ONE") && !existsSync(flag)) {
    while (live() && cur.steers.length < 3 && Date.now() < until) await sleep(50);
    if (!live()) return;
    for (const s of cur.steers) heard(cur.id, `${cur.id}:input:${s.id}`);
    cur.taken = cur.steers.length;
    writeFileSync(flag, "1");
    const made = await tool(cur, "request_human_input", { idempotencyKey: `colour-${cur.id}`, interactionKind: "questions", title: "Which colour?", prompt: "Which colour for the gate?", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "q1", prompt: "Which colour for the gate?", selectionMode: "single", required: true, options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } }).catch(e => ({ error: String(e) }));
    log({ card: JSON.stringify(made).slice(0, 900) });
    if (cardWhile) { const stop = Date.now() + 30_000; while (live() && !(await ask("card")).answered && Date.now() < stop) await sleep(100); await sleep(1500); }
    else await sleep(2500);
  } else await sleep(hold);
  if (!live()) return;
  for (const s of cur.steers.slice(cur.taken ?? 0)) heard(cur.id, `${cur.id}:input:${s.id}`);
  const names = [...cur.names, ...cur.steers.map(s => s.name)];
  message(cur.id, `${cur.id}:m1:b0`, `Answer for ${names.join(" and ") || "nothing"} (${cur.id.slice(0, 4)}).`, "final_answer", { answers: cur.steers.map(s => s.id) });
  log({ final: cur.id, names, steered: cur.steers.map(s => s.name) });
  end(cur);
}
createInterface({ input: process.stdin }).on("line", async line => {
  const { id, method, params, result, error } = JSON.parse(line);
  if (!method) { const p = pending.get(id); if (p) { pending.delete(id); error ? p.reject(new Error(JSON.stringify(error))) : p.resolve(result); } return; }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "turn/start") {
    const input = (params?.input ?? []).map(i => i.text ?? "").join("\n"), cur = { id: randomUUID(), steers: [], names: [], taken: 0 };
    turn = cur;
    send({ id, result: { turn: { id: cur.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: cur.id, status: "inProgress" } } });
    if (input.includes("Respond only with hello")) { setTimeout(() => { message(cur.id, `a-${cur.id}`, "hello", "final_answer", { answers: [] }); end(cur); }, 50); return; }
    const open = await ask("opening"); cur.names = open.names ?? [];
    log({ start: cur.id, run: open.run, names: cur.names, reason: open.reason, inputHasBlue: /Blue/.test(input), input: input.slice(-2500) });
    heard(cur.id, `${cur.id}:input:opening`);
    void play(cur);
  } else if (method === "turn/steer") {
    const cur = turn, text = (params?.input ?? []).map(i => i.text ?? "").join("\n");
    if (!cur || params?.expectedTurnId !== cur.id) { log({ refused: text.slice(0, 80) }); return send({ id, error: { code: -32600, message: "no active turn to steer" } }); }
    const found = await ask("comment", { text }); log({ steer: found.name ?? text.slice(0, 200), id: found.id });
    cur.steers.push({ id: found.id, name: found.name ?? "?" });
    send({ id, result: { accepted: true } });
  } else if (method === "turn/interrupt") { log({ interrupt: turn?.id }); send({ id, result: {} });
    if (turn) { const t = turn; turn = null; send({ method: "turn/completed", params: { threadId, turn: { id: t.id, status: "interrupted" } } }); }
  } else if (id != null) send({ id, result: {} });
});
