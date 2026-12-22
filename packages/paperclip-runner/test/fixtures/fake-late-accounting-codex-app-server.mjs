// Credential-free, deterministic provider that keeps reporting usage after one
// turn completed, so the Runner's completed-turn accounting never gets
// quiet. No network, model, tool execution, or user files are used.
// "working" instead keeps its first turn open until a second process resumes
// it, stays quiet for a while and then finishes it.
// Usage: node fake-late-accounting-codex-app-server.mjs <stateFile> <result|no-result|working> [resultFile] [turn]
// [turn] is the number of the turn this happens to; every other turn is ordinary.
import { readFileSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";

const LATE_USAGE_INTERVAL_MS = 5;
const LATE_USAGE_DURATION_MS = 300;
const RESUMED_TURN_QUIET_MS = 1_500;
const [statePath, mode, resultPath, turnNumber = "1"] = process.argv.slice(2);
if (!statePath || !["result", "no-result", "working"].includes(mode)) {
  throw new Error("late_accounting_fixture_invalid_arguments");
}
const LATE_TURN = `late-turn-${turnNumber}`;
let state;
try {
  state = JSON.parse(readFileSync(statePath, "utf8"));
} catch (error) {
  if (error.code !== "ENOENT") throw error;
  state = { threadId: "late-accounting-thread", processes: 0, resumed: [], turns: {} };
}
state.processes += 1;
const save = () => writeFileSync(statePath, JSON.stringify(state), { mode: 0o600 });
save();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
// The Runner ended: this process has no one left to report to.
process.stdout.on("error", () => process.exit(0));

const pending = new Map();
let model = "fixture-no-model";
const usage = (turnId, outputTokens) => send({
  method: "thread/tokenUsage/updated",
  params: {
    threadId: state.threadId, turnId,
    tokenUsage: { total: { inputTokens: 100, cachedInputTokens: 0, outputTokens, reasoningOutputTokens: 0 } },
  },
});

function complete(turnId) {
  send({
    method: "item/completed",
    params: { threadId: state.threadId, turnId, item: { id: `message-${turnId}`, type: "agentMessage", text: `Answer of ${turnId}.` } },
  });
  state.turns[turnId] = "completed";
  save();
  send({ method: "turn/completed", params: { threadId: state.threadId, turn: { id: turnId, status: "completed" } } });
  if (turnId !== LATE_TURN || mode === "working") return;
  const until = Date.now() + LATE_USAGE_DURATION_MS;
  let outputTokens = 10;
  const timer = setInterval(() => {
    usage(turnId, outputTokens += 1);
    if (Date.now() >= until) clearInterval(timer);
  }, LATE_USAGE_INTERVAL_MS);
}

function finish(turnId) {
  const requestId = `finish-${turnId}`;
  pending.set(requestId, turnId);
  send({ id: requestId, method: "item/tool/call", params: {
    threadId: state.threadId, turnId, callId: requestId, tool: "paperclip_finish",
    arguments: resultPath ? JSON.parse(readFileSync(resultPath, "utf8")) : {
      reportedWorkDisposition: "done", summary: `Result of ${turnId}.`,
      completionClaim: { contractRevision: "1", objectiveSatisfied: true,
        criteria: [{ criterionId: "checks", status: "satisfied", evidenceRefs: [] }], remainingWork: [] },
      evidence: [], verification: [], attentionRequests: [], artifacts: [],
    },
  } });
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  const { id, method, params = {} } = message;
  if (!method) {
    const turnId = pending.get(String(id));
    if (turnId === undefined) return;
    pending.delete(String(id));
    if (message.error || message.result?.success !== true) throw new Error("late_accounting_fixture_completion_rejected");
    complete(turnId);
    return;
  }
  if (id === undefined) return;
  if (method === "thread/start" || method === "thread/resume") model = params.model ?? model;
  if (method === "initialize") {
    send({ id, result: { user: { sessionId: "late-accounting-session" } } });
  } else if (["thread/start", "thread/resume", "thread/read"].includes(method)) {
    if (method === "thread/resume") {
      state.resumed.push(params.threadId);
      save();
      if (mode === "working" && state.turns[LATE_TURN] === "inProgress") setTimeout(() => finish(LATE_TURN), RESUMED_TURN_QUIET_MS);
    }
    send({ id, result: {
      model, modelProvider: "fixture-no-provider",
      thread: {
        id: state.threadId, sessionId: "late-accounting-session",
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
    const turnId = `late-turn-${Object.keys(state.turns).length + 1}`;
    state.turns[turnId] = "inProgress";
    save();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId: state.threadId, turn: { id: turnId, status: "inProgress" } } });
    if (turnId === LATE_TURN && mode === "no-result") {
      complete(turnId);
      return;
    }
    if (turnId !== LATE_TURN || mode !== "working") finish(turnId);
  } else {
    send({ id, error: { code: -32601, message: "late_accounting_fixture_unsupported_method" } });
  }
});
