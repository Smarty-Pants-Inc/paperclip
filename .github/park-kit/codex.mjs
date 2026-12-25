#!/usr/bin/env node
// Stand-in for the ChatGPT program (Codex app-server protocol). It counts the turns of each conversation in a file, so its answer says itself which conversation it is and which turn.
import { randomUUID } from "node:crypto"; import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs"; import { createInterface } from "node:readline";
if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (step fixture)"); process.exit(0); }
const dir = process.env.STEP_DIR; let threadId = `step-${randomUUID()}`, turn = null, seq = 0, opened = "?", begun = false; const pending = new Map();
const send = v => process.stdout.write(`${JSON.stringify(v)}\n`), log = v => appendFileSync(`${dir}/provider.log`, `${JSON.stringify(v)}\n`), sleep = ms => new Promise(r => setTimeout(r, ms));
const message = (t, id, text, phase, extra = {}) => { send({ method: "item/started", params: { threadId, turnId: t, item: { id, type: "agentMessage", phase, text: "" } } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId: t, itemId: id, delta: text } }); send({ method: "item/completed", params: { threadId, turnId: t, item: { id, type: "agentMessage", phase, text, ...extra } } }); };
const tool = (cur, name, args) => new Promise((resolve, reject) => { const id = `tool-${++seq}-${cur.id.slice(0, 6)}`; pending.set(id, { resolve, reject }); send({ id, method: "item/tool/call", params: { threadId, turnId: cur.id, callId: id, tool: name, arguments: args } }); });
const end = (cur, status = "completed") => { if (turn !== cur) return; send({ method: "turn/completed", params: { threadId, turn: { id: cur.id, status } } }); turn = null; };
const ids = i => /optionIds[\\"]*\s*:\s*\[[\\"\s]*blue/.test(i), word = i => /(answer|answered|chose|selected|response|colour[^\n]{0,40}\?)[^\n{}\[\]]{0,80}\bBlue\b/i.test(i) && !/label[\\"]*\s*:\s*[\\"]*Blue/.test(i), said = i => /Blue, please\./.test(i);
const answered = i => ids(i) || word(i) || said(i), how = i => [ids(i) && "ids", word(i) && "word", said(i) && "message", /Blue/.test(i) && "Blue somewhere"].filter(Boolean).join("+") + " " + (/.{60}\bBlue\b.{20}/.exec(i.replace(/\s+/g, " "))?.[0] ?? "");
async function play(cur, input) {
  const f = `${dir}/thread-${threadId}`, n = (existsSync(f) ? +readFileSync(f, "utf8") : 0) + 1; writeFileSync(f, String(n));
  const line = input.split("\n").reverse().find(l => /MARK-[A-Z0-9]+-\d+/.test(l)) ?? "", word = /MARK-[A-Z0-9]+-\d+/.exec(line)?.[0] ?? "no mark", all = [...new Set(input.match(/MARK-[A-Z0-9]+-\d+/g) ?? [])];
  log({ at: Date.now(), turn: n, thread: threadId, opened, word, all, blue: answered(input), how: how(input), tail: input.slice(-700).replace(/\s+/g, " ") });
  message(cur.id, `${cur.id}:m0`, "Working on it.", "commentary");
  if (/SLOWLY/.test(line)) for (let i = 0; i < 40 && turn === cur; i++) await sleep(500); else await sleep(250);
  if (turn !== cur) return;
  const use = [...line.matchAll(/(MARK-[A-Z0-9]+-\d+) USE TOOLS ISSUE=([0-9a-f-]{36}) COMPANY=([0-9a-f-]{36})/g)].at(-1); if (use) { const [, word, issue, company] = use, out = {};
    const one = async (name, t, args) => { try { const r = JSON.stringify(await tool(cur, t, args)); out[name] = /"isError"\s*:\s*true|"success"\s*:\s*false|"error"\s*:|unauthorized|no longer active/i.test(r) ? `ERROR ${r.slice(0, 300)}` : "ok"; } catch (e) { out[name] = `ERROR ${String(e.message).slice(0, 300)}`; } };
    await one("read the task", "get_task_context", {});
    await one("comment", "call_api", { operationId: "POST /api/issues/{id}/comments", pathParams: { id: issue }, body: { body: `Note of ${word}` } });
    await one("document", "call_api", { operationId: "PUT /api/issues/{id}/documents/{key}", pathParams: { id: issue, key: `note-${word.toLowerCase()}` }, body: { title: `Note ${word}`, format: "markdown", body: `Written in ${word}` } });
    await one("new task", "call_api", { operationId: "POST /api/companies/{companyId}/issues", pathParams: { companyId: company }, body: { title: `Made by ${word}`, status: "backlog" } });
    await one("read comments", "call_api", { operationId: "GET /api/issues/{id}/comments", pathParams: { id: issue } });
    log({ tools: word, turnOfThread: n, opened, key: Boolean(process.env.PAPERCLIP_API_KEY), out }); }
  if (turn !== cur) return;
  if (/PUT UP A CARD/.test(line)) { await tool(cur, "request_human_input", { idempotencyKey: `colour-${cur.id}`, interactionKind: "questions", title: "Which colour?", prompt: "Which colour for the gate?", continuationPolicy: "wake_assignee",
    payload: { version: 1, questions: [{ id: "q1", prompt: "Which colour for the gate?", selectionMode: "single", required: true, options: [{ id: "red", label: "Red" }, { id: "blue", label: "Blue" }] }] } }).catch(e => log({ card: String(e) })); await sleep(1500); }
  if (turn !== cur) return;
  message(cur.id, `${cur.id}:m1`, `Reply to ${word}: turn ${n} of ${threadId.slice(5, 13)}${/Blue/.test(input) ? ", heard Blue" : ""}.`, "final_answer", { answers: cur.steers }); end(cur);
}
createInterface({ input: process.stdin }).on("line", line => { const { id, method, params, result, error } = JSON.parse(line);
  if (!method) { const p = pending.get(id); if (p) { pending.delete(id); error ? p.reject(new Error(JSON.stringify(error))) : p.resolve(result); } return; }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") { opened = method.slice(7); if (opened === "resume" && params?.threadId) threadId = params.threadId; else if (opened === "start" && begun) threadId = `step-${randomUUID()}`; begun = true; log({ [opened]: threadId }); send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } }); }
  else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "turn/start") { const input = (params?.input ?? []).map(i => i.text ?? "").join("\n"), cur = { id: randomUUID(), steers: [] }; turn = cur; send({ id, result: { turn: { id: cur.id, status: "inProgress" } } }); send({ method: "turn/started", params: { threadId, turn: { id: cur.id, status: "inProgress" } } });
    if (input.includes("Respond only with hello")) { setTimeout(() => { message(cur.id, `a-${cur.id}`, "hello", "final_answer", { answers: [] }); end(cur); }, 50); return; }
    for (const m of ["item/started", "item/completed"]) send({ method: m, params: { threadId, turnId: cur.id, item: { id: `${cur.id}:input:opening`, type: "userMessage", content: [] } } }); void play(cur, input); }
  else if (method === "turn/steer") { const input = (params?.input ?? []).map(i => i.text ?? "").join("\n"); if (!turn) return send({ id, error: { code: -32600, message: "no active turn to steer" } }); log({ at: Date.now(), turn: 0, thread: threadId, opened: "steer", word: /MARK-[A-Z0-9]+-\d+/.exec(input)?.[0] ?? "no mark", all: [...new Set(input.match(/MARK-[A-Z0-9]+-\d+/g) ?? [])], blue: answered(input), how: how(input) }); send({ id, result: { accepted: true } }); }
  else if (method === "turn/interrupt") { send({ id, result: {} }); if (turn) end(turn, "interrupted"); }
  else if (id != null) send({ id, result: {} }); });
