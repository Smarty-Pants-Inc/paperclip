#!/usr/bin/env node
// Report only the sections in this turn's model input, never the prompt itself.
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (workspace fixture)");
  process.exit(0);
}

const send = message => process.stdout.write(JSON.stringify(message) + "\n");
let threadId = randomUUID();
for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  const reply = result => send({ id, result });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? threadId;
    reply({ model: params.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    const input = params.input.map(part => part.text).join("\n");
    const text = input.includes("Respond only with hello") ? "hello" :
      `chat=${input.includes("Chat mode directive:")} review=${input.includes("Requested quality review:")} proposals=${input.includes("Coordinator task proposals:")}`;
    const turn = { id: randomUUID(), status: "inProgress" };
    reply({ turn });
    send({ method: "turn/started", params: { threadId, turn } });
    const item = { id: randomUUID(), type: "agentMessage", phase: "final_answer", text };
    send({ method: "item/completed", params: { threadId, turnId: turn.id, item } });
    send({ method: "turn/completed", params: { threadId, turn: { ...turn, status: "completed" } } });
  } else if (id != null) reply({});
}
