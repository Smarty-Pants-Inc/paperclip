#!/usr/bin/env node
// Deterministic Codex app-server provider for the "messages sent in a row join one reply" browser spec.
// The production server, runner and page run every step; the model and Pi's driver are replaced by this script, which
// keeps the Pi driver's attribution rule: the opening is heard as `<turn>:input:opening`; a steered message enters the turn
// only at its next boundary, as `<turn>:input:<commentId>`; each final's `answers` names every steered message that
// entered since the previous final.
// The Codex facade does not forward a steer's correlation id to a provider, so the script asks the test harness for it: a loopback
// address (CHAT_ROWS_LOOKUP) that the spec serves. The harness looks the steered text up in the one chat it drives and answers with
// that message's id. The script needs it only when a final names the message, so a slow answer never holds back the steer, and it
// stops when there is no id: a made-up one would read as a message that nobody heard. It reads no comment itself, holds no board
// access, and writes no file.
// A turn opened by a message that carries CHAT-ROWS-ONE-FINAL works until it has taken in both KIWI and MANGO, then writes one
// final naming them. A turn opened by CHAT-ROWS-TWO-FINALS writes a final as soon as KIWI has entered, then stays in the run
// until MANGO has entered and writes a second final. A turn opened by CHAT-ROWS-SLOW-TO-CLOSE answers at once, then stays open for
// CHAT_ROWS_CLOSE_MS and takes nothing in any more: whoever writes now writes just as a reply ends. The next turn, opened by
// CHAT-ROWS-AFTER-A-REPLY, works until MANGO is in, too. Any other turn answers at once. CHAT_ROWS_HOLD_MS is only the longest a
// turn waits for the steers it expects.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

const steerDelay = Number(process.env.CHAT_ROWS_STEER_DELAY_MS ?? 900);
const holdMs = Number(process.env.CHAT_ROWS_HOLD_MS ?? 25_000);
const closeMs = Number(process.env.CHAT_ROWS_CLOSE_MS ?? 6_000);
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

let turn = null; // { id, mode, opening, working, steers: [{ commentId: Promise, text }], taken: Set<string>, part, timer, written: Promise }
const taken = (current) => new Set([...current.taken, ...current.steers.flatMap((steer) => words(steer.text))]);

function finalize(current) {
  if (turn !== current) return;
  clearTimeout(current.timer);
  const entered = current.steers.splice(0), part = current.part;
  const read = [...new Set([...(part === 1 ? current.opening : []), ...entered.flatMap((steer) => words(steer.text))])];
  for (const word of read) current.taken.add(word);
  const text = `Reply ${current.id.slice(0, 6)}${part > 1 ? `/${part}` : ""}: ${read.length ? read.join(" + ") : "(nothing named)"}`;
  current.written = current.written.then(async () => {
    const ids = await Promise.all(entered.map((steer) => steer.commentId));
    if (turn !== current) return;
    for (const id of ids) heard(current.id, `${current.id}:input:${id}`);
    message(current.id, `${current.id}:m${part}:b0`, text, "final_answer", { answers: ids });
  });
  // Pi keeps the run going while its steering queue can still take input: two finals wait for the second message.
  if (current.mode !== "two-finals" || part === 2) return close(current);
  current.part = 2;
  current.timer = setTimeout(() => close(current), holdMs);
}
// The turn takes nothing in any more, and it ends only when every final is written.
function close(current) {
  current.working = false;
  current.written = current.written.then(() => {
    if (current.mode === "slow-to-close") current.timer = setTimeout(() => complete(current), closeMs);
    else complete(current);
  });
}
function complete(current) {
  if (turn !== current) return;
  clearTimeout(current.timer);
  current.working = false;
  send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "completed" } } });
  turn = null;
}
// A steer was accepted: decide whether the scripted turn has what it waits for.
function accepted(current) {
  if (current.mode === "one-final" && ["KIWI", "MANGO"].every((word) => taken(current).has(word))) finalize(current);
  if (current.mode === "after-a-reply" && taken(current).has("MANGO")) finalize(current);
  if (current.mode === "two-finals" && current.part === 1 && taken(current).has("KIWI")) finalize(current);
  else if (current.mode === "two-finals" && current.part === 2 && taken(current).has("MANGO")) finalize(current);
}

async function commentIdFor(text) {
  const answer = await fetch(`${lookup}?${new URLSearchParams({ text })}`, { signal: AbortSignal.timeout(60_000) });
  const { id } = await answer.json();
  if (typeof id !== "string") throw new Error(`The test harness knows no message for the steered text: ${text.slice(0, 80)}`);
  return id;
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const request = JSON.parse(line);
  const { id, method } = request;
  if (!method) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && request.params?.threadId) threadId = request.params.threadId;
    send({ id, result: { model: request.params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, turns: [] } } });
  else if (method === "turn/start") {
    const input = JSON.stringify(request.params?.input ?? "");
    const hello = input.includes("Respond only with hello");
    const current = { id: randomUUID(),
      mode: input.includes("CHAT-ROWS-ONE-FINAL") ? "one-final" : input.includes("CHAT-ROWS-TWO-FINALS") ? "two-finals"
        : input.includes("CHAT-ROWS-AFTER-A-REPLY") ? "after-a-reply" : input.includes("CHAT-ROWS-SLOW-TO-CLOSE") ? "slow-to-close" : "short",
      opening: words(input), working: true, steers: [], taken: new Set(), part: 1, timer: null, written: Promise.resolve() };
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
    const atOnce = ["short", "slow-to-close"].includes(current.mode) || (current.mode === "after-a-reply" && current.opening.includes("MANGO"));
    current.timer = setTimeout(() => finalize(current), atOnce ? 1500 : holdMs);
  } else if (method === "turn/steer") {
    const current = turn;
    const text = (request.params?.input ?? []).map((item) => item.text ?? "").join("\n");
    if (!current || !current.working || request.params?.expectedTurnId !== current.id) {
      send({ id, error: { code: -32600, message: "no active turn to steer" } });
      return;
    }
    const steer = { commentId: commentIdFor(text), text };
    setTimeout(() => {
      if (turn !== current || !current.working) { send({ id, error: { code: -32600, message: "turn ended" } }); return; }
      current.steers.push(steer);
      send({ id, result: { accepted: true } });
      accepted(current);
    }, steerDelay);
  } else if (method === "turn/interrupt") {
    send({ id, result: {} });
    if (turn) { send({ method: "turn/completed", params: { threadId, turn: { id: turn.id, status: "interrupted" } } }); turn = null; }
  } else if (id != null) send({ id, result: {} });
});
