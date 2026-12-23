// Credential-free, deterministic provider that streams its work in small pieces: the text of its messages and, from the
// commands of a helper it has started, their output (a Runner journals no output pieces of the main thread's commands). Each part of the work waits for a file, so a test decides what happens while no controller is attached.
// No network, model, tool execution, or user files are used by this fixture.
// Usage: node fake-streaming-codex-app-server.mjs <gateDirectory> <plan>, the plan as JSON:
//   { bytes, perItem, parts: [{ pieces, by }, ...], workTurn?, finish? }: part N of the turn's pieces is written once the file `part-N` is there, by
//   the main thread ("message"), by the helper's commands ("helper"), or by both in turn ("both"). `began-N` tells that it is.
//   The work is done in the first turn of the conversation, or in turn `workTurn`; every other turn is a short one.
//   With `finish`, the turn ends with a call of paperclip_finish with those arguments.
import { existsSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

const [gates, planArgument] = process.argv.slice(2);
const plan = JSON.parse(planArgument);
if (!gates || ![plan.bytes, plan.perItem, ...plan.parts.map(part => part.pieces)].every(value => Number.isInteger(value) && value > 0)) {
  throw new Error("streaming_fixture_invalid_arguments");
}
const threadId = "streaming-thread", helperId = "streaming-helper";
// The next run of a conversation starts this provider again: it knows its turns from before.
const saved = join(gates, "turns.json");
const turns = new Map(existsSync(saved) ? JSON.parse(readFileSync(saved, "utf8")) : []);
const setTurn = (turnId, status) => { turns.set(turnId, status); writeFileSync(saved, JSON.stringify([...turns])); };
const send = value => process.stdout.write(`${JSON.stringify(value)}\n`);
const opened = part => new Promise(resolve => {
  const watcher = watch(gates, () => { if (existsSync(join(gates, `part-${part}`))) done(); });
  const done = () => { watcher.close(); resolve(); };
  if (existsSync(join(gates, `part-${part}`))) done();
});

let finished = () => undefined;

async function work(turnId) {
  let piece = 0;
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "first-answer", type: "agentMessage", text: "Starting." } } });
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "start-helper", type: "collabAgentToolCall", tool: "spawnAgent",
    status: "completed", senderThreadId: threadId, receiverThreadIds: [helperId] } } });
  send({ method: "item/completed", params: { threadId: helperId, turnId: "helper-turn", item: { id: "helper-ready", type: "commandExecution",
    command: "pwd", cwd: "/workspace", commandActions: [], status: "completed", exitCode: 0, aggregatedOutput: "/workspace" } } });
  for (const [part, { pieces, by }] of plan.parts.entries()) {
    await opened(part);
    writeFileSync(join(gates, `began-${part}`), "");
    for (let left = pieces, index = 0; left > 0; index += 1) {
      const type = by === "message" || (by === "both" && index % 2 === 0) ? "agentMessage" : "commandExecution", id = `${type}-${part}-${index}`;
      const write = (method, body) => send({ method, params: { ...(type === "agentMessage" ? { threadId, turnId } : { threadId: helperId, turnId: "helper-turn" }), ...body } });
      const command = { command: "make check", cwd: "/workspace", commandActions: [] };
      write("item/started", { item: { id, type, ...(type === "agentMessage" ? { text: "" } : { ...command, status: "inProgress" }) } });
      let text = "";
      for (let count = Math.min(left, plan.perItem); count > 0; count -= 1, left -= 1) {
        const delta = `<${piece++}> `.padEnd(plan.bytes, "still at work ");
        text += delta;
        write(type === "agentMessage" ? "item/agentMessage/delta" : "item/commandExecution/outputDelta", { itemId: id, delta });
      }
      write("item/completed", { item: { id, type, ...(type === "agentMessage" ? { text }
        : { ...command, status: "completed", exitCode: 0, aggregatedOutput: text }) } });
    }
  }
  if (plan.finish) {
    const answered = new Promise(resolve => { finished = resolve; });
    send({ id: "finish-call", method: "item/tool/call", params: { threadId, turnId, callId: "finish-call", tool: "paperclip_finish", arguments: plan.finish } });
    await answered;
  }
  setTurn(turnId, "completed");
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
}

createInterface({ input: process.stdin }).on("close", () => process.exit(0)).on("line", line => {
  const { id, method, params = {} } = JSON.parse(line);
  if (!method && id === "finish-call") finished();
  if (!method || id === undefined) return;
  if (method === "initialize") send({ id, result: { user: { sessionId: "streaming-fixture" } } });
  else if (["thread/start", "thread/resume", "thread/read"].includes(method)) {
    send({ id, result: { model: "fixture-no-model", modelProvider: "fixture-no-provider", thread: { id: threadId, sessionId: "streaming-fixture",
      status: { type: [...turns.values()].includes("inProgress") ? "active" : "idle" },
      ...(params.includeTurns ? { turns: [...turns].map(([turnId, status]) => ({ id: turnId, status })) } : {}) } } });
  } else if (method === "thread/turns/list") {
    const listed = [...turns].map(([turnId, status]) => ({ id: turnId, status, items: [], itemsView: "notLoaded" }));
    if (params.sortDirection === "desc") listed.reverse();
    send({ id, result: { data: listed, nextCursor: null } });
  } else if (method === "turn/start") {
    const turnId = `streaming-turn-${turns.size + 1}`;
    setTurn(turnId, "inProgress");
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    if (turns.size === (plan.workTurn ?? 1)) void work(turnId);
    else {
      send({ method: "item/completed", params: { threadId, turnId, item: { id: `answer-${turns.size}`, type: "agentMessage", text: `This is turn ${turns.size} of the conversation.` } } });
      setTurn(turnId, "completed");
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
    }
  } else send({ id, error: { code: -32601, message: "streaming_fixture_unsupported_method" } });
});
