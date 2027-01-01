// Hold a real Runner session at startup until released, then work until cancelled.
import { randomUUID } from "node:crypto";
import { appendFileSync, existsSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (placement fixture)");
  process.exit(0);
}
// Pin the case once at launch. A late event from this process can only append to its
// own log, never the next case's. Record method names and signals, not request bodies.
const dir = readFileSync(join(process.argv[2], "current"), "utf8");
const note = (step) => appendFileSync(join(dir, "provider.log"), `${Date.now()} ${step}\n`);
// A case can name made-up texts; the log then says which request brought one of them, and what a steer said in full. Of any
// other request it still says only the name.
const names = join(dir, "texts.json");
const noteTexts = (method, params) => {
  if (!existsSync(names)) return;
  const sent = JSON.stringify(params ?? {});
  for (const text of JSON.parse(readFileSync(names, "utf8"))) if (sent.includes(text)) note(`${method} brought: ${text}`);
  if (method === "turn/steer") note(`${method} input: ${JSON.stringify(params?.input)}`);
};
const signal = (name) => {
  note(name);
  writeFileSync(join(dir, name), "");
};
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
let threadId = randomUUID();
let turnId;

function start(reply) {
  const held = () => existsSync(join(dir, "hold"));
  if (!held()) return reply();
  const watcher = watch(dir, () => {
    if (held()) return;
    watcher.close();
    reply();
  });
  signal("starting");
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  note(method);
  noteTexts(method, params);
  const reply = (result) => send({ id, result });
  const event = (method, details) => send({ method, params: { threadId, turnId, ...details } });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    start(() => reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } }));
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    turnId = randomUUID();
    reply({ turn: { id: turnId, status: "inProgress" } });
    event("turn/started", { turn: { id: turnId, status: "inProgress" } });
    const probe = JSON.stringify(params.input).includes("Respond only with hello");
    const text = probe ? "hello" : "Checking the plan now.";
    const item = { id: randomUUID(), type: "agentMessage", phase: probe ? "final_answer" : "commentary", text: "" };
    event("item/started", { item });
    event("item/agentMessage/delta", { itemId: item.id, delta: text });
    event("item/completed", { item: { ...item, text } });
    // A case can ask for an answer that grows, ten pieces a second, until the turn is stopped.
    if (!probe && existsSync(join(dir, "grow"))) {
      const id = randomUUID(), turn = turnId;
      event("item/started", { item: { id, type: "agentMessage", phase: "final_answer", text: "" } });
      let piece = 0;
      const growing = setInterval(() => {
        if (turnId !== turn) return clearInterval(growing);
        piece += 1;
        event("item/agentMessage/delta", { itemId: id, delta: piece % 25 ? `word${piece} grows here ` : "\n\n" });
      }, 100);
    }
    if (probe) {
      event("turn/completed", { turn: { id: turnId, status: "completed" } });
      signal("verified");
    }
  } else if (method === "turn/steer") {
    reply({ accepted: true });
    const item = { id: randomUUID(), type: "userMessage", content: [] };
    event("item/started", { item });
    event("item/completed", { item });
  } else if (method === "turn/interrupt") {
    reply({});
    event("turn/completed", { turn: { id: turnId, status: "interrupted" } });
    turnId = undefined;
  } else if (id != null) reply({});
});
