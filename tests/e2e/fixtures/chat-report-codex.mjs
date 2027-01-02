#!/usr/bin/env node
// Scripted Codex app-server provider for the "a message joins the report" browser journey. The server, runner and page
// run every step; only the model is this script. Like the Pi driver, it names on each final text the steered messages it
// heard since the last one. ONE makes it hand out a task. A turn that reports the finished task says it is working,
// waits for the journey's go, and then plays the case the journey names. Nothing here waits on a timer.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (chat report fixture)"); process.exit(0); }
const journey = process.env.CHAT_REPORT_JOURNEY_URL;
if (!journey) throw new Error("CHAT_REPORT_JOURNEY_URL must name the journey's own address");
let threadId = `chat-report-${randomUUID()}`, turn = null, calls = 0;
const pending = new Map();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const ask = async (route, query = {}) => (await fetch(`${journey}${route}?${new URLSearchParams(query)}`)).json();
const item = (turnId, value) => {
  for (const method of ["item/started", "item/completed"]) send({ method, params: { threadId, turnId, item: value } });
};
const say = (cur, id, text, phase, extra = {}) => item(cur.id, { id: `${cur.id}:${id}`, type: "agentMessage", phase, text, ...extra });
const tool = (cur, name, args) => new Promise((resolve) => {
  const id = `tool-${++calls}-${cur.id.slice(0, 6)}`;
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId: cur.id, callId: id, tool: name, arguments: args } });
});
const end = (cur, status = "completed") => {
  turn = null;
  send({ method: "turn/completed", params: { threadId, turn: { id: cur.id, status,
    ...(status === "failed" ? { error: { message: "the scripted model failed" } } : {}) } } });
};

async function play(cur) {
  /** The steered messages heard since the last final. */
  const take = () => cur.steers.splice(0).map((steer) => {
    item(cur.id, { id: `${cur.id}:input:${steer.id}`, type: "userMessage", content: [] });
    return steer;
  });
  const final = (number, names, steers) => say(cur, `final-${number}`,
    names.map((name) => name === "REPORT" ? `The ledgers are counted${cur.task ? `: ${cur.task}` : ""}.` : `Answer for ${name}.`).join(" "),
    "final_answer", { answers: steers.map((steer) => steer.id) });
  say(cur, "note", "Working on it.", "commentary");
  if (!cur.report) {
    if (cur.names.includes("ONE")) await tool(cur, "create_task", { idempotencyKey: `ledgers-${cur.id}`, title: "Count the ledgers", status: "backlog" });
    if (cur.names.includes("ONE") && (await ask("/second")).wanted) {
      await tool(cur, "create_task", { idempotencyKey: `crates-${cur.id}`, title: "Count the crates", status: "backlog" });
      await ask("/created"); // both are done before this turn ends, so that one turn reports both
    }
    const steers = take();
    final(1, [...cur.names, ...steers.map((steer) => steer.name)], steers);
    return end(cur);
  }
  const { mode, fail } = await ask("/go", { opening: cur.names.join(",") });
  if (fail) { take(); return end(cur, "failed"); }
  if (mode === "two" || mode === "reopen-two") { // the report first, then a text of its own for what joined
    final(1, ["REPORT", ...cur.names], []);
    if (!cur.steers.length) return end(cur);
    if (mode === "reopen-two") await ask("/reopen");
    const steers = take();
    final(2, steers.map((steer) => steer.name), steers);
    return end(cur);
  }
  const steers = take(), joined = steers.map((steer) => steer.name);
  if (mode === "deleted") await ask("/delete"); // the report's text is refused from here on
  if (mode === "pair") { // the message's answer, then each task in a text of its own; the second task is opened again before
    const { tasks } = await ask("/reopen");
    final(1, joined, steers);
    say(cur, "final-2", `The ledgers are counted: ${tasks[0]}.`, "final_answer", { answers: [] });
    say(cur, "final-3", `The crates are counted: ${tasks[1]}.`, "final_answer", { answers: [] });
    return end(cur);
  }
  if (mode === "note" && joined.length) { // one text answers the opening and what joined but names the joined one only; a note follows
    final(1, [...cur.names, ...joined], steers);
    say(cur, "final-2", "Those are today's figures.", "final_answer", { answers: [] });
    return end(cur);
  }
  if (mode === "reopen" && steers.length) await ask("/reopen");
  // "one": one text for the report and the message. "only": the model answers the messages and forgets the report.
  final(1, mode === "only" && joined.length ? [...cur.names, ...joined] : ["REPORT", ...cur.names, ...joined], steers);
  end(cur);
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const { id, method, params, result } = JSON.parse(line);
  if (!method) { pending.get(id)?.(result); pending.delete(id); return; }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    // A message that should open the report's turn is sent now: the server takes it in after the session is open.
    if (method === "thread/resume") await ask("/resume");
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "thread/turns/list" || method === "thread/items/list") send({ id, result: { data: [], nextCursor: null } });
  else if (method === "turn/start") {
    const input = (params?.input ?? []).map((entry) => entry.text ?? "").join("\n"), cur = { id: randomUUID(), steers: [] };
    turn = cur;
    send({ id, result: { turn: { id: cur.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: cur.id, status: "inProgress" } } });
    // The server's own check of a new agent asks for one word; it is not one of the chat's replies.
    if (input.includes("Respond only with hello")) { say(cur, "hello", "hello", "final_answer"); return end(cur); }
    const told = input.indexOf("Delegated work has completed");
    const opening = await ask("/opening", { told: String(told >= 0) });
    cur.report = opening.report;
    cur.names = cur.report ? (input.includes("THREE:") ? ["THREE"] : []) : opening.unanswered;
    cur.task = told >= 0 ? /identifier\\*":\s*\\*"([A-Z0-9]+-\d+)/.exec(input.slice(told))?.[1] : undefined;
    item(cur.id, { id: `${cur.id}:input:opening`, type: "userMessage", content: [] });
    void play(cur);
  } else if (method === "turn/steer") {
    const cur = turn, text = (params?.input ?? []).map((entry) => entry.text ?? "").join("\n");
    if (!cur || params?.expectedTurnId !== cur.id) return send({ id, error: { code: -32600, message: "no active turn to steer" } });
    const joined = await ask("/comment", { text });
    cur.steers.push(joined);
    // Only now does the journey know that this turn has the message.
    await ask("/heard", { name: joined.name });
    send({ id, result: { accepted: true } });
  } else if (method === "turn/interrupt") { send({ id, result: {} }); if (turn) end(turn, "interrupted"); }
  else if (id != null) send({ id, result: {} });
});
