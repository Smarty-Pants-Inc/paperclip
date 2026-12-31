// Real Runner, scripted model. The test releases the turn after looking at the live note and card.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) { console.log("codex-cli 0.115.0 (note fixture)"); process.exit(0); }
const dir = readFileSync(join(process.argv[2], "current"), "utf8");
const { mode, notes } = JSON.parse(readFileSync(join(dir, "case.json"), "utf8"));
const send = value => process.stdout.write(JSON.stringify(value) + "\n");
let threadId = randomUUID(), turnId;
const event = (method, params) => send({ method, params: { threadId, turnId, ...params } });
const item = value => {
  event("item/started", { item: { ...value, text: "" } });
  event("item/completed", { item: value });
};
const hear = id => item({ id: `${turnId}:input:${id}`, type: "userMessage", content: [] });
const say = (text, phase = "commentary") => item({ type: "agentMessage", id: randomUUID(), text, phase });
const done = () => event("turn/completed", { turn: { id: turnId, status: "completed" } });
const call = (id, tool, args) => send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } });
function after(signal, next) {
  const path = join(dir, signal);
  const watcher = watch(dir, check);
  function check() {
    if (!existsSync(path)) return;
    watcher.close();
    next(readFileSync(path, "utf8"));
  }
  check();
}
function ask(index) {
  const seen = mode === "seen";
  const title = index === 2 ? "Choose a time" : "Garden visit";
  const prompt = index === 2 ? "Which time?" : "Which day?";
  const options = seen ? [{ id: "seen", label: "Seen" }] : index === 2 ?
    [{ id: "am", label: "Morning" }, { id: "pm", label: "Evening" }] :
    [{ id: "sat", label: "Saturday" }, { id: "sun", label: "Sunday" }];
  const confirmation = mode === "confirm";
  call("card-" + index, "request_human_input", {
    interactionKind: confirmation ? "confirmation" : "questions", idempotencyKey: "visit-" + index,
    title, prompt: confirmation ? "Book the visit?" : prompt, continuationPolicy: "wake_assignee",
    payload: confirmation ? { version: 1, prompt: "Book the visit?", acceptLabel: "Yes", rejectLabel: "No" }
      : { version: 1, questionSet: { schema: "paperclip.question_set.v1", questions: [
        { id: "visit-" + index, prompt, required: true, answerMode: "single_select", options },
      ] } },
  });
}
function start() {
  say(notes[0]);
  if (mode === "blocks") call("middle", "get_task_context", {});
  else after("ask", () => {
    // A card parks the turn, so the pair must be one batch of model calls.
    ask(1);
    if (mode === "pair") ask(2);
  });
}

createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params, result } = JSON.parse(line);
  const reply = result => send({ id, result });
  if (!method) {
    if (result?.success === false) writeFileSync(join(dir, "refused"), id);
    if (id === "middle") { say(notes[1]); after("ask", () => ask(1)); }
    else if (id !== "card-1" || mode !== "pair") after("end", done);
  } else if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? threadId;
    reply({ model: params.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    turnId = randomUUID();
    const turn = { id: turnId, status: "inProgress" };
    reply({ turn });
    event("turn/started", { turn });
    if (JSON.stringify(params.input).includes("Respond only with hello")) { say("hello", "final_answer"); done(); return; }
    hear("opening");
    if (existsSync(join(dir, "end"))) { say("Thank you.", "final_answer"); done(); }
    else if (mode === "plain") { say(notes[0], "final_answer"); done(); }
    else if (mode === "joined") say("Looking up the dates.");
    else start();
  } else if (method === "turn/steer") {
    reply({ accepted: true });
    after("input", input => { hear(input); start(); });
  } else if (id != null) reply({});
});
