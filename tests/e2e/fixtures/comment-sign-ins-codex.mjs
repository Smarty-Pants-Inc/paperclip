#!/usr/bin/env node
// Scripted model for the comment-sign-ins journey. The server, Runner and pages are real; this stands in for the model
// only. It answers from the text its turn was given: which device the newest message came through, or that it can't tell;
// to HOW MANY, of how many messages it was told.
// It never says the label itself, and commands of its print the note in each turn (readTranscript), so the journey can
// search every stored copy for it.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (comment-sign-ins fixture)"); process.exit(0); }
let threadId = `sign-ins-${randomUUID()}`;
let turn = null;
const send = value => process.stdout.write(`${JSON.stringify(value)}\n`);
const textOf = input => {
  const text = (input ?? []).map(item => item.text ?? "").join("\n");
  try { const envelope = JSON.parse(text); return envelope.task?.prompt ?? envelope.events ?? text; } catch { return text; }
};
/** The device words the note puts beside the newest message it names. */
function device(text) {
  const note = text.split("[Paperclip note, not from the person: which of their sign-ins").at(1);
  const line = note?.split("\n").find(row => row.startsWith("- "));
  return !line ? null : /iPhone|Android/.test(line) ? "phone" : /API key/.test(line) ? "key" : /Connected app/.test(line) ? "app" : "computer";
}
const known = text => new Set((text.split("[Paperclip note, not from the person: which of their sign-ins").at(1) ?? "").match(/[0-9a-f]{8}-[0-9a-f-]{27}/g)).size;
/**
 * The agent reads its own transcript, and what a command prints is saved with the run. The Runner keeps the first 4,096
 * characters, so one copy ends inside the note's first line. Another one begins there, as `tail -c` prints it. And a helper
 * prints the whole note, which the Runner saves in pieces as they come, with the border between two of them in that line.
 */
const NOTE = "[Paperclip note, not from the person: which of their sign-ins", KEPT_OUTPUT = 4_096;
function readTranscript(current, text) {
  const note = text.includes(NOTE) ? NOTE + text.split(NOTE).at(-1) : null;
  if (!note) return;
  const print = (thread, turnId, command, output, pieces = []) => {
    const item = { id: `${turnId}:${command}`, type: "commandExecution", command, cwd: process.cwd(), status: "completed", exitCode: 0, aggregatedOutput: output };
    send({ method: "item/started", params: { threadId: thread, turnId, item: { ...item, status: "inProgress", exitCode: null, aggregatedOutput: null } } });
    for (const delta of pieces) send({ method: "item/commandExecution/outputDelta", params: { threadId: thread, turnId, itemId: item.id, delta } });
    send({ method: "item/completed", params: { threadId: thread, turnId, item } });
  };
  const end = note.indexOf(" UTC: message "), begin = note.indexOf("\n- ") + 3, helper = `helper-${current.id}`;
  print(threadId, current.id, "cat transcript", "x".repeat(KEPT_OUTPUT - end) + note);
  print(threadId, current.id, "tail transcript", note.slice(begin));
  send({ method: "thread/started", params: { thread: { id: helper, parentThreadId: threadId } } });
  print(helper, `turn-${helper}`, "helper's transcript", note, [note.slice(0, begin), note.slice(begin)]);
}
const answer = text => { if (text.split("Latest request from the user").at(-1).includes("HOW MANY")) return `I know it of ${known(text)}.`; const kind = device(text); return kind ? `That came through your ${kind}.` : "I can't tell which sign-in that came through."; };
function finish(current, words) {
  if (turn !== current) return;
  clearTimeout(current.timer);
  const item = { id: `${current.id}:final`, type: "agentMessage", phase: "final_answer", text: words };
  send({ method: "item/started", params: { threadId, turnId: current.id, item: { ...item, text: "" } } });
  send({ method: "item/completed", params: { threadId, turnId: current.id, item } });
  send({ method: "turn/completed", params: { threadId, turn: { id: current.id, status: "completed" } } });
  turn = null;
}

createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: threadId } } });
  else if (method === "thread/start" || method === "thread/resume") {
    if (method === "thread/resume" && params?.threadId) threadId = params.threadId;
    send({ id, result: { model: params?.model ?? "gpt-test", modelProvider: "openai", thread: { id: threadId, sessionId: threadId } } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, status: { type: "idle" }, turns: [] } } });
  else if (method === "turn/start") {
    const text = textOf(params?.input);
    const current = { id: randomUUID(), opening: answer(text), timer: null };
    turn = current;
    send({ id, result: { turn: { id: current.id, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: current.id, status: "inProgress" } } });
    readTranscript(current, text);
    if (text.includes("Respond only with hello")) finish(current, "hello");
    // A message with WAIT keeps the turn open for the one that is steered into it. An URGENT one follows such a turn, whose
    // words a new session still has in its history. The HOLD turns are the journey's last such ones.
    else if ((/\bWAIT\b/.test(text.split("Latest request from the user").at(-1)) && !text.includes("URGENT")) || text.includes("HOLD")) {
      const note = { id: `${current.id}:note`, type: "agentMessage", phase: "commentary", text: "Working on it." };
      send({ method: "item/started", params: { threadId, turnId: current.id, item: { ...note, text: "" } } });
      send({ method: "item/completed", params: { threadId, turnId: current.id, item: note } });
      current.timer = setTimeout(() => finish(current, "Nothing joined."), 60_000);
    } else setTimeout(() => finish(current, current.opening), 200);
  } else if (method === "turn/steer") {
    const current = turn;
    if (!current || params?.expectedTurnId !== current.id) { send({ id, error: { code: -32600, message: "no active turn to steer" } }); return; }
    send({ id, result: { accepted: true } });
    setTimeout(() => finish(current, `First: ${current.opening} Then: ${answer(textOf(params.input))}`), 200);
  } else if (method === "turn/interrupt") { send({ id, result: {} }); if (turn) finish(turn, "Stopped."); }
  else if (id != null) send({ id, result: {} });
});
