// Stand-in for the external provider. Finish turns one and three normally.
// On the second, send an item but refuse every interrupt and never send a terminal.
import { existsSync, readFileSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";

const [statePath, resultPath] = process.argv.slice(2);
const state = existsSync(statePath) ? JSON.parse(readFileSync(statePath, "utf8"))
  : { threadId: "april-thread", resumed: [], turns: {}, heard: [] };
for (const id of Object.keys(state.turns)) if (state.turns[id] === "inProgress") state.turns[id] = "interrupted";
const save = () => writeFileSync(statePath, JSON.stringify(state));
const send = value => process.stdout.write(`${JSON.stringify(value)}\n`);
let model;
let turnId;

createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params = {}, result } = JSON.parse(line);
  if (id === undefined) return;
  if (!method) {
    if (id !== `finish-${turnId}` || result?.success !== true) throw new Error("Unexpected tool response");
    state.turns[turnId] = "completed";
    save();
    send({ method: "turn/completed", params: { threadId: state.threadId, turn: { id: turnId, status: "completed" } } });
    return;
  }
  if (method === "thread/start" || method === "thread/resume") model = params.model ?? model;
  if (method === "initialize") {
    send({ id, result: { user: { sessionId: "april-session" } } });
  } else if (["thread/start", "thread/resume", "thread/read"].includes(method)) {
    if (method === "thread/resume") {
      state.resumed.push(params.threadId);
      save();
    }
    send({ id, result: {
      model, modelProvider: "fixture-no-provider",
      thread: {
        id: state.threadId, sessionId: "april-session",
        status: { type: Object.values(state.turns).includes("inProgress") ? "active" : "idle" },
        ...(params.includeTurns ? { turns: Object.entries(state.turns).map(([turnId, status]) => ({ id: turnId, status })) } : {}),
      },
    } });
  } else if (method === "thread/turns/list") {
    const turns = Object.entries(state.turns).map(([turnId, status]) => ({ id: turnId, status, items: [], itemsView: "notLoaded" }));
    if (params.sortDirection === "desc") turns.reverse();
    const offset = Number(params.cursor ?? 0);
    const limit = params.limit ?? 100;
    send({ id, result: { data: turns.slice(offset, offset + limit),
      nextCursor: offset + limit < turns.length ? String(offset + limit) : null } });
  } else if (method === "turn/start") {
    turnId = `turn-${state.heard.length + 1}`;
    state.heard.push(JSON.stringify(params.input).includes("Only April, please."));
    state.turns[turnId] = "inProgress";
    save();
    const turn = { id: turnId, status: "inProgress" };
    send({ id, result: { turn } });
    send({ method: "turn/started", params: { threadId: state.threadId, turn } });
    if (turnId === "turn-2") {
      send({ method: "item/completed", params: { threadId: state.threadId, turnId,
        item: { id: "before-stop", type: "agentMessage", text: "Reading April." } } });
      return;
    }
    send({ id: `finish-${turnId}`, method: "item/tool/call", params: {
      threadId: state.threadId, turnId, callId: `finish-${turnId}`, tool: "paperclip_finish",
      arguments: JSON.parse(readFileSync(resultPath, "utf8")),
    } });
  } else {
    send({ id, error: { code: -32601, message: "unsupported method" } });
  }
});
