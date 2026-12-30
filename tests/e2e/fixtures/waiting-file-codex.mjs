// The model for waiting-file-on-task.fork.journey.ts: only the external Codex command is scripted; the server, the
// Runner and the page are real. The first reply of a case works until the journey writes `end` into the case's folder;
// every later reply ends at once. It takes what is steered into it, unless the case holds a `refuse-steer` file.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (waiting-file fixture)");
  process.exit(0);
}
// The case is pinned once at launch, so a late event of this process never reaches the next case's log.
const dir = readFileSync(join(process.argv[2], "current"), "utf8");
const note = (step) => appendFileSync(join(dir, "provider.log"), `${Date.now()} ${step}\n`);
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
let threadId = randomUUID(), turn = null;

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  const reply = (result) => send({ id, result });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    const current = { id: randomUUID(), steered: [] };
    turn = current;
    const event = (name, details) => send({ method: name, params: { threadId, turnId: current.id, ...details } });
    const say = (text, phase, extra = {}) => {
      const item = { id: randomUUID(), type: "agentMessage", phase, text: "" };
      event("item/started", { item });
      event("item/agentMessage/delta", { itemId: item.id, delta: text });
      event("item/completed", { item: { ...item, text, ...extra } });
    };
    const heard = (inputId) => {
      const item = { id: inputId, type: "userMessage", content: [] };
      event("item/started", { item });
      event("item/completed", { item });
    };
    const end = (text) => {
      if (turn !== current) return;
      say(text, "final_answer", { answers: current.steered });
      event("turn/completed", { turn: { id: current.id, status: "completed" } });
      turn = null;
      note("turn/completed");
    };
    current.heard = heard;
    reply({ turn: { id: current.id, status: "inProgress" } });
    event("turn/started", { turn: { id: current.id, status: "inProgress" } });
    const input = JSON.stringify(params.input ?? []);
    if (input.includes("Respond only with hello")) return end("hello");
    note(`turn/start ${["song.zip", "picture.png", "notes.zip", "LATER"].filter((name) => input.includes(name)).join(" ")}`);
    heard(`${current.id}:input:opening`);
    const first = !existsSync(join(dir, "first-reply"));
    writeFileSync(join(dir, "first-reply"), "");
    say("Checking the plan now.", "commentary");
    if (!first) return end("Done with what waited.");
    // The journey's `end` file ends this reply.
    const poll = setInterval(() => {
      if (turn !== current) return clearInterval(poll);
      if (!existsSync(join(dir, "end"))) return;
      clearInterval(poll);
      end("The first reply is finished.");
    }, 100);
  } else if (method === "turn/steer") {
    const text = (params?.input ?? []).map((item) => item.text ?? "").join(" ");
    if (!turn || existsSync(join(dir, "refuse-steer"))) {
      note("turn/steer refused");
      return send({ id, error: { code: -32600, message: "no active turn to steer" } });
    }
    note(`turn/steer ${["song.zip", "picture.png", "LATER"].filter((name) => text.includes(name)).join(" ")}`);
    const inputId = randomUUID();
    turn.steered.push(inputId);
    reply({ accepted: true });
    turn.heard(inputId);
  } else if (method === "turn/interrupt") {
    note("turn/interrupt");
    reply({});
    if (turn) send({ method: "turn/completed", params: { threadId, turnId: turn.id, turn: { id: turn.id, status: "interrupted" } } });
    turn = null;
  } else if (id != null) reply({});
});
