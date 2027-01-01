// A scripted Codex for the live activity: a real Runner drives it, and it works through the turn a test wrote down in
// `turn.json`, each step at its own moment. Everything around it is the product.
// A turn is a list of { wait, think | command | read | say, for, output, pieces }: milliseconds, and made-up words.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, rmSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";
import { setTimeout as sleep } from "node:timers/promises";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (live activity fixture)");
  process.exit(0);
}
const dir = process.argv[2];
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
let threadId = randomUUID();
let turnId;

/** Waits while the test holds the start, to see what the page says before the turn begins. */
const released = () => new Promise((resolve) => {
  const held = () => existsSync(join(dir, "hold"));
  if (!held()) return resolve();
  const watcher = watch(dir, () => { if (!held()) { watcher.close(); resolve(); } });
  writeFileSync(join(dir, "starting"), "");
});

async function work(turn, event, current) {
  const going = () => turnId === current;
  const item = (details) => {
    const value = { id: randomUUID(), ...details };
    event("item/started", { item: value });
    return value;
  };
  for (const step of turn) {
    await sleep(step.wait ?? 0);
    if (!going()) return;
    if (step.think !== undefined) {
      const value = item({ type: "reasoning", summary: [], content: [] });
      await sleep(step.for ?? 0);
      if (!going()) return;
      if (step.think) event("item/reasoning/summaryTextDelta", { itemId: value.id, summaryIndex: 0, delta: step.think });
      event("item/completed", { item: { ...value, summary: step.think ? [step.think] : [] } });
    } else if (step.say !== undefined) {
      const value = item({ type: "agentMessage", phase: step.final ? "final_answer" : "commentary", text: "" });
      event("item/agentMessage/delta", { itemId: value.id, delta: step.say });
      await sleep(step.for ?? 0);
      event("item/completed", { item: { ...value, text: step.say } });
    } else {
      const command = step.command ?? `sed -n 1,80p ${step.read}`;
      const value = item({ type: "commandExecution", command, cwd: "/work", status: "inProgress",
        commandActions: step.read ? [{ type: "read", command, name: step.read.split("/").at(-1), path: step.read }] : [] });
      const began = Date.now();
      const finish = async () => {
        const pieces = step.pieces ?? 1;
        let text = "";
        for (let piece = 0; piece < pieces; piece += 1) {
          await sleep((step.for ?? 0) / pieces);
          if (!going()) return;
          const delta = (step.output ?? "").repeat(1);
          text += delta;
          event("item/commandExecution/outputDelta", { itemId: value.id, delta });
        }
        event("item/completed", { item: { ...value, status: "completed", aggregatedOutput: text, exitCode: 0, durationMs: Date.now() - began } });
      };
      // `beside`: the next step begins while this one goes on.
      if (step.beside) void finish(); else await finish();
    }
  }
  if (going()) event("turn/completed", { turn: { id: current, status: "completed" } });
}

createInterface({ input: process.stdin }).on("line", async (line) => {
  const { id, method, params } = JSON.parse(line);
  if (!method) return;
  const reply = (result) => send({ id, result });
  const event = (method, details) => send({ method, params: { threadId, turnId, ...details } });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    await released();
    reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    const current = turnId = randomUUID();
    reply({ turn: { id: turnId, status: "inProgress" } });
    event("turn/started", { turn: { id: turnId, status: "inProgress" } });
    const probe = JSON.stringify(params.input).includes("Respond only with hello");
    if (probe && existsSync(join(dir, "badprobe"))) process.exit(1);
    if (!probe && existsSync(join(dir, "crash"))) { rmSync(join(dir, "crash")); process.exit(1); }
    await work(probe ? [{ say: "hello", final: true }] : JSON.parse(readFileSync(join(dir, "turn.json"), "utf8")), event, current);
    if (probe) writeFileSync(join(dir, "verified"), "");
  } else if (method === "turn/steer") {
    reply({ accepted: true });
    const value = { id: randomUUID(), type: "userMessage", content: [] };
    event("item/started", { item: value });
    event("item/completed", { item: value });
  } else if (method === "turn/interrupt") {
    const stopped = turnId;
    turnId = undefined;
    reply({});
    send({ method: "turn/completed", params: { threadId, turnId: stopped, turn: { id: stopped, status: "interrupted" } } });
  } else if (id != null) reply({});
});
