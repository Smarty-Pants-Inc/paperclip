#!/usr/bin/env node
import { randomUUID } from "node:crypto";
import { createInterface } from "node:readline";

// Only the provider is scripted. A regular final drains the entered steer ids.
// Pi's interrupt ends the turn with a separate marker or the open text block,
// neither of which has an answers list.
let threadId = randomUUID(), turnId, mode;
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const event = (method, params) => send({ method, params: { threadId, turnId, ...params } });
const item = (id, type, fields = {}) => {
  const channel = fields.phase === "final_answer" ? "final" : "commentary";
  if (!id.endsWith(":stopped")) event("item/started", { itemId: id, item: { id, type, phase: fields.phase } });
  event("item/completed", { itemId: id, item: { id, type, channel, ...fields } });
};
const final = (id, text, answers) => item(turnId + ":" + id, "agentMessage", { phase: "final_answer", text, answers });
const end = () => event("turn/completed", { turn: { id: turnId, status: "completed" } });

for await (const line of createInterface({ input: process.stdin })) {
  const { id, method, params } = JSON.parse(line);
  const reply = result => send({ id, result });
  if (method === "initialize") reply({ user: { sessionId: threadId }, serverInfo: { name: "pi", version: "fixture" } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? threadId;
    reply({ thread: { id: threadId, sessionId: threadId, cwd: params.cwd }, model: params.model });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    const input = JSON.stringify(params.input);
    mode = input.match(/Ledger (separate|combined|partial|empty)/)?.[1];
    turnId = randomUUID();
    const turn = { id: turnId, status: "inProgress" };
    reply({ turn });
    event("turn/started", { turn });
    item(turnId + ":input:opening", "userMessage", { content: [] });
    if (input.includes("Check the next page")) {
      final("next", input.includes("Count the pears") ? "Pears repeated." : "Next page checked.", []);
      end();
    } else if (!mode) {
      final("hello", "hello", []);
      end();
    } else {
      item(turnId + ":note", "agentMessage", { phase: "commentary", text: "Checking the ledger." });
      if (mode === "separate" || mode === "partial") final("apples", "Seven apples.", []);
    }
  } else if (method === "turn/steer") {
    reply({ accepted: true });
    item(turnId + ":input:" + params.correlationId, "userMessage", { content: [] });
    if (mode === "separate") final("pears", "Five pears.", [params.correlationId]);
    if (mode === "combined") final("both", "Twelve pieces of fruit.", [params.correlationId]);
    if (mode === "separate" || mode === "combined") {
      item(turnId + ":more", "agentMessage", { phase: "commentary", text: "Checking the next row." });
    }
    if (mode === "partial") {
      event("item/started", { item: { id: turnId + ":pears", type: "agentMessage", phase: "final_answer" } });
      event("item/agentMessage/delta", { itemId: turnId + ":pears", delta: "Five pe" });
    }
  } else if (method === "turn/interrupt") {
    reply({});
    if (mode === "partial") event("item/completed", { item: { id: turnId + ":pears", type: "agentMessage", phase: "final_answer", text: "Five pe\n\nStopped." } });
    else final("stopped", "Stopped.");
    end();
  } else if (id != null) reply({});
}
