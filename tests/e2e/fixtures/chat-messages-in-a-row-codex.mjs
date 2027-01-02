#!/usr/bin/env node
// Deterministic Codex app-server provider for the "messages sent in a row join one reply" browser spec.
// The production server, runner and page run every step; the model and Pi's driver are replaced by this script, which
// keeps the Pi driver's attribution rule: the opening is heard as `<turn>:input:opening`; a steered message enters the turn
// only at its next boundary, as `<turn>:input:<commentId>`; each final's `answers` names every steered message that
// entered since the previous final.
// The Codex facade does not forward a steer's correlation id to a provider, so the script asks the test harness for it: a loopback
// address (CHAT_ROWS_LOOKUP) that the spec serves. The harness looks the steered text up in the one chat it drives and answers with
// that message's id, or null. The script reads no comment itself, holds no board access, and writes no file.
// A turn opened by a message that carries CHAT-ROWS-ONE-FINAL works until it has taken in both KIWI and MANGO, then writes one
// final naming them. A turn opened by CHAT-ROWS-TWO-FINALS writes a final as soon as KIWI has entered, then stays in the run
// until MANGO has entered and writes a second final. A turn opened by CHAT-ROWS-FILE-FIRST hands over Spring.csv with the product's
// own register_deliverable tool and waits for KIWI. It answers the opening only if the steered text says that it is still open.
// CHAT-ROWS-FILE-NOBODY does the same, but its final names nobody; CHAT-ROWS-FILE-FAILS ends without a final. A turn opened by
// CHAT-ROWS-SERVER-LOST only works on: the test ends the server and the Runner under it. The product then goes on in the same run
// with a second turn, and that one makes the file, waits for KIWI and answers only KIWI. With CHAT-ROWS-SERVER-LOST-FAILS the second turn
// makes the file, too, and fails once KIWI waits; with CHAT-ROWS-SERVER-LOST-ANSWERED it answers the opening before that. Any other turn answers at once.
// CHAT_ROWS_HOLD_MS is only the longest a turn waits for the steers it expects.
import { createHash, randomUUID } from "node:crypto";
import { writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

const steerDelay = Number(process.env.CHAT_ROWS_STEER_DELAY_MS ?? 900);
const holdMs = Number(process.env.CHAT_ROWS_HOLD_MS ?? 25_000);
const lookup = process.env.CHAT_ROWS_LOOKUP ?? "";
if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (chat-messages-in-a-row fixture)"); process.exit(0); }
let threadId = `chat-rows-${randomUUID()}`;
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
const words = (text) => [...new Set(String(text).match(/\b(ALPHA|KIWI|MANGO)\b/g) ?? [])];
const message = (turnId, id, text, phase, extra = {}) => {
  send({ method: "item/started", params: { threadId, turnId, item: { id, type: "agentMessage", phase, text: "" } } });
  send({ method: "item/agentMessage/delta", params: { threadId, turnId, itemId: id, delta: text } });
  send({ method: "item/completed", params: { threadId, turnId, item: { id, type: "agentMessage", phase, text, ...extra } } });
};
const heard = (turnId, id) => {
  for (const method of ["item/started", "item/completed"]) send({ method, params: { threadId, turnId, item: { id, type: "userMessage", content: [] } } });
};

let turn = null; // { id, mode, opening, working, steers: [{ commentId, text }], taken: Set<string>, part, timer }
let cwd = process.cwd();
const pending = new Map(); // the product's answers to this script's tool calls
const tool = (turnId, name, args) => new Promise((resolve) => {
  const id = `tool-${randomUUID()}`;
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
async function handOverFile(current) {
  const bytes = Buffer.from("bed,plant\n1,beans\n");
  writeFileSync(join(cwd, "Spring.csv"), bytes);
  await tool(current.id, "register_deliverable", { idempotencyKey: `spring-${current.id}`, title: "Spring.csv", filename: "Spring.csv", contentType: "text/csv",
    byteSize: bytes.length, sha256: createHash("sha256").update(bytes).digest("hex"), contentRef: "Spring.csv" });
}
const FILE_MODES = { "file-first": "CHAT-ROWS-FILE-FIRST", "file-nobody": "CHAT-ROWS-FILE-NOBODY", "file-fails": "CHAT-ROWS-FILE-FAILS",
  "server-lost": "CHAT-ROWS-SERVER-LOST", "file-resumed": "The process running the previous turn was lost" };
const taken = (current) => new Set([...current.taken, ...current.steers.flatMap((steer) => words(steer.text))]);

function finalize(current) {
  if (turn !== current) return;
  clearTimeout(current.timer);
  const entered = current.steers.splice(0);
  for (const steer of entered) heard(current.id, `${current.id}:input:${steer.commentId}`);
  if (current.mode === "file-fails") { complete(current, { status: "failed", error: { message: "The scripted provider failed." } }); return; }
  if (current.mode === "file-nobody") { message(current.id, `${current.id}:m1:b0`, "One moment.", "final_answer", { answers: [] }); complete(current); return; }
  const openingToo = current.mode === "file-first" ? entered.some((steer) => steer.text.includes("[Paperclip note")) : (current.mode !== "file-resumed" || !entered.length || (current.both && entered.some((steer) => steer.text.includes("[Paperclip note"))));
  const read = [...new Set([...(current.part === 1 && openingToo ? current.opening : []), ...entered.flatMap((steer) => words(steer.text))])];
  for (const word of read) current.taken.add(word);
  const text = `Reply ${current.id.slice(0, 6)}${current.part > 1 ? `/${current.part}` : ""}: ${read.length ? read.join(" + ") : "(nothing named)"}`;
  message(current.id, `${current.id}:m${current.part}:b0`, text, "final_answer", { answers: entered.map((steer) => steer.commentId) });
  if (current.mode === "two-finals" && current.part === 1) {
    // Pi keeps the run going while its steering queue can still take input: wait for the second message.
    current.part = 2;
    current.timer = setTimeout(() => complete(current), holdMs);
    return;
  }
  complete(current);
}
function complete(current, end = { status: "completed" }) {
  if (turn !== current) return;
  clearTimeout(current.timer);
  current.working = false;
  send({ method: "turn/completed", params: { threadId, turn: { id: current.id, ...end } } });
  turn = null;
}
// A steer was accepted: decide whether the scripted turn has what it waits for.
function accepted(current) {
  if (current.mode === "one-final" && ["KIWI", "MANGO"].every((word) => taken(current).has(word))) finalize(current);
  if (current.mode in FILE_MODES && taken(current).has("KIWI")) finalize(current);
  if (current.mode === "two-finals" && current.part === 1 && taken(current).has("KIWI")) finalize(current);
  else if (current.mode === "two-finals" && current.part === 2 && taken(current).has("MANGO")) finalize(current);
}

async function ask(text) {
  const answer = await fetch(`${lookup}?${new URLSearchParams({ text })}`, { signal: AbortSignal.timeout(5000) }).catch(() => null);
  return answer?.ok ? await answer.json().catch(() => ({})) : {};
}
async function commentIdFor(text) {
  const { id } = await ask(text);
  return typeof id === "string" ? id : null;
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const request = JSON.parse(line);
  const { id, method } = request;
  if (!method) { pending.get(id)?.(request.result ?? request.error); pending.delete(id); return; }
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && request.params?.threadId) threadId = request.params.threadId;
    if (request.params?.cwd) cwd = request.params.cwd;
    send({ id, result: { model: request.params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [], status: { type: "idle" } } } });
  else if (method === "turn/start") {
    const input = JSON.stringify(request.params?.input ?? "");
    const hello = input.includes("Respond only with hello");
    const current = { id: randomUUID(),
      mode: input.includes("CHAT-ROWS-ONE-FINAL") ? "one-final" : input.includes("CHAT-ROWS-TWO-FINALS") ? "two-finals" : "short",
      opening: words(input), working: true, steers: [], taken: new Set(), part: 1, timer: null };
    turn = current;
    send({ id, result: { turn: { id: current.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: current.id, status: "inProgress" } } });
    if (hello) {
      setTimeout(() => { message(current.id, `answer-${current.id}`, "hello", "final_answer", { answers: [] });
        send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "completed" } } }); turn = null; }, 50);
      return;
    }
    heard(current.id, `${current.id}:input:opening`);
    setTimeout(() => message(current.id, `${current.id}:m0:b0`, "Working on it.", "commentary"), 50);
    const fileMode = Object.keys(FILE_MODES).findLast((mode) => input.includes(FILE_MODES[mode]));
    // A later turn that brings the opening back finds the file there and only answers.
    const asked = fileMode ? await ask("") : {};
    if (fileMode && !asked.filed) {
      current.mode = fileMode;
      // The resumed turn's input has no words of the opening: the test names them. SERVER-LOST-BOTH follows the line about the open message.
      if (fileMode === "file-resumed") { current.opening = words(asked.opening); current.both = /LOST-BOTH/.test(asked.opening); current.fails = /LOST-(FAILS|ANSWERED)/.test(asked.opening); current.answers = /LOST-ANSWERED/.test(asked.opening); }
      if (fileMode === "server-lost") return;
      void handOverFile(current).then(async () => {
        while (current.fails && turn === current && !(await ask("")).waiting) await new Promise((resolve) => setTimeout(resolve, 300));
        if (current.fails) setTimeout(() => {
          if (current.answers) message(current.id, `${current.id}:m1:b0`, `Reply ${current.id.slice(0, 6)}: ${current.opening.join(" + ")}`, "final_answer", { answers: [] });
          complete(current, { status: "failed", error: { message: "The scripted provider failed." } });
        }, 1500);
      });
    }
    current.timer = setTimeout(() => finalize(current), current.mode === "short" ? 1500 : holdMs);
  } else if (method === "turn/steer") {
    const current = turn;
    const text = (request.params?.input ?? []).map((item) => item.text ?? "").join("\n");
    if (!current || !current.working || request.params?.expectedTurnId !== current.id) {
      send({ id, error: { code: -32600, message: "no active turn to steer" } });
      return;
    }
    const commentId = await commentIdFor(text).catch(() => null);
    setTimeout(() => {
      if (turn !== current || !current.working) { send({ id, error: { code: -32600, message: "turn ended" } }); return; }
      current.steers.push({ commentId, text });
      send({ id, result: { accepted: true } });
      accepted(current);
    }, steerDelay);
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    if (turn) { send({ method: "turn/completed", params: { threadId, turn: { id: turn.id, status: "interrupted" } } }); turn = null; }
  } else if (id != null) send({ id, result: {} });
});
