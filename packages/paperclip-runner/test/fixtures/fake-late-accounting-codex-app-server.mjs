// Credential-free, deterministic provider that keeps reporting usage after one
// turn completed, so the Runner's completed-turn accounting never gets
// quiet. No network, model, tool execution, or user files are used.
// "working" instead keeps its first turn open until a second process resumes
// it, stays quiet for a while and then finishes it.
// Usage: node fake-late-accounting-codex-app-server.mjs <stateFile> <result|no-result|working|held|race|open-finish|open-step> [resultFile] [turn]
// "held" keeps the turn open as long as its process lives. No mode knows turn/interrupt.
// "open-finish" and "open-step" end their turn without waiting for the answer to its last call:
// paperclip_finish, or a tool "record_step".
// "race" holds its turn too, and ends it normally at the moment it refuses the second interrupt.
// [turn] is the number of the turn this happens to; every other turn is ordinary.
import { readFileSync, writeFileSync } from "node:fs";
import { createInterface } from "node:readline";

const LATE_USAGE_FIRST = 300;
const LATE_USAGE_INTERVAL_MS = 5;
const LATE_USAGE_DURATION_MS = 300;
const RESUMED_TURN_QUIET_MS = 1_500;
const [statePath, mode, resultPath, turnNumber = "1"] = process.argv.slice(2);
if (!statePath || !["result", "no-result", "working", "held", "race", "open-finish", "open-step"].includes(mode)) {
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
// A turn does not outlive the process that ran it, except where a test resumes it.
if (mode !== "working") for (const turnId of Object.keys(state.turns)) if (state.turns[turnId] === "inProgress") state.turns[turnId] = "interrupted";
state.processes += 1;
const save = () => writeFileSync(statePath, JSON.stringify(state), { mode: 0o600 });
save();
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
// The Runner ended: this process has no one left to report to.
process.stdout.on("error", () => process.exit(0));

const pending = new Map();
let resultGiven = false;
let interrupts = 0;
let model = "fixture-no-model";
const usage = (turnId, outputTokens) => ({
  method: "thread/tokenUsage/updated",
  params: {
    threadId: state.threadId, turnId,
    tokenUsage: { total: { inputTokens: 100, cachedInputTokens: 0, outputTokens, reasoningOutputTokens: 0 } },
  },
});

function say(turnId) {
  send({
    method: "item/completed",
    params: { threadId: state.threadId, turnId, item: { id: `message-${turnId}`, type: "agentMessage", text: `Answer of ${turnId}.` } },
  });
}

function complete(turnId, said = false) {
  if (!said) say(turnId);
  state.turns[turnId] = "completed";
  save();
  const completed = { method: "turn/completed", params: { threadId: state.threadId, turn: { id: turnId, status: "completed" } } };
  if (turnId !== LATE_TURN || ["working", "race"].includes(mode)) {
    send(completed);
    return;
  }
  // The first reports leave in one write with the completion, more than the
  // Runner takes for a completed turn (256). On a busy host the later ones can
  // come too far apart to keep its accounting from getting quiet.
  let outputTokens = 10;
  const first = Array.from({ length: LATE_USAGE_FIRST }, () => usage(turnId, outputTokens += 1));
  process.stdout.write([completed, ...first].map(value => `${JSON.stringify(value)}\n`).join(""));
  const until = Date.now() + LATE_USAGE_DURATION_MS;
  const timer = setInterval(() => {
    send(usage(turnId, outputTokens += 1));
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
    if (turnId === LATE_TURN && mode === "race") resultGiven = true;
    else complete(turnId);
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
    if (turnId === LATE_TURN && ["open-finish", "open-step"].includes(mode)) {
      say(turnId);
      if (mode === "open-finish") finish(turnId);
      else send({ id: `step-${turnId}`, method: "item/tool/call", params: {
        threadId: state.threadId, turnId, callId: `step-${turnId}`, tool: "record_step", arguments: { step: "one" } } });
      pending.clear();
      complete(turnId, true);
      return;
    }
    if (turnId !== LATE_TURN || !["working", "held"].includes(mode)) finish(turnId);
  } else {
    if (method === "turn/interrupt" && resultGiven && (interrupts += 1) === 2) complete(params.turnId);
    send({ id, error: { code: -32601, message: "late_accounting_fixture_unsupported_method" } });
  }
});
