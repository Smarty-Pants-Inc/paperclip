// A made-up Pi behind the Runner's Pi command: the process boundary. It sends the frames the installed Pi driver
// sends (thread, turn, text, tool and usage notifications) and writes Pi's own session file the way Pi does:
//
// - while a message streams, nothing of it is in the file;
// - a message that ends is appended once, whole;
// - a message that is cut off by a stop is appended once, with the text it had, as stopReason "aborted";
// - a turn/interrupt without the person's reason fences the driver first: no text frame follows it, and the message
//   gets no item/completed. The person's Stop is answered first and fences nothing: text goes on until Pi has cut the
//   message, which is then completed with "Stopped." at its end.
// - a steer waits in Pi's queue until the running command ends. The person's Stop hands back the ids of those still there; a cancel names none.
//
// The test steps it with files in its directory. A file named here is a step the made-up model waits for. plan.json also makes it refuse
// a steer (refuses), refuse the Stop (refusesStop), start the turn late (startsLate), end it late (stopEndsAfterMs) or only on a cancel (endsOnCancel, slowCancel), or
// hang (silent, endless), be frozen by the Stop (frozen), or take 5 s to exit in the middle of a turn (slowExit).
import { createHash } from "node:crypto";
import { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

export function runMadeUpPi(directory) {
  const plan = JSON.parse(readFileSync(join(directory, "plan.json"), "utf8"));
  const step = async name => { while (!existsSync(join(directory, name))) await new Promise(resolve => setTimeout(resolve, 5)); };
  const reached = name => writeFileSync(join(directory, name), "");
  const send = frame => process.stdout.write(`${JSON.stringify(frame)}\n`);
  let threadId = "", cwd = "", model = "", turnId = "", turns = 0, turnOfTask = 0, message = 0, streamed = "", fenced = false, sessionFile = "", turnFile = "";
  const pending = new Map();
  const steers = [];
  writeFileSync(join(directory, "runner-pid"), String(process.ppid));

  // Pi's session file, where the installed driver keeps it.
  const entry = value => appendFileSync(sessionFile, `${JSON.stringify({ id: `e${Date.now()}`, timestamp: new Date().toISOString(), ...value })}\n`);
  const assistant = (text, stopReason, extra = {}) => entry({ type: "message", message: { role: "assistant",
    content: [{ type: "text", text }], api: "made-up", provider: "made-up", model, stopReason, timestamp: Date.now(), ...extra } });
  function open(params, resume) {
    cwd = params.cwd; model = params.model;
    const root = join(process.env.PAPERCLIP_PI_RUNTIME_DIR, "pi-sessions",
      createHash("sha256").update(process.env.PAPERCLIP_NORMALIZED_SESSION_ID ?? "session").digest("hex"));
    sessionFile = join(root, "session.jsonl");
    turnFile = join(root, "turn.json");
    appendFileSync(join(directory, "opened.jsonl"), `${JSON.stringify({ method: resume ? "thread/resume" : "thread/start", sessionFile })}\n`);
    threadId = resume ? params.threadId : createHash("sha256").update(sessionFile).digest("hex").slice(0, 32);
    if (!existsSync(sessionFile)) {
      mkdirSync(root, { recursive: true });
      writeFileSync(sessionFile, `${JSON.stringify({ type: "session", version: 3, id: threadId, cwd })}\n`);
    }
    return { thread: { id: threadId, sessionId: threadId, cwd }, model };
  }

  const notify = (method, params) => send({ method, params: { threadId, turnId, ...params } });
  const itemId = () => `${turnId}:m${message}:b0`;
  function text(piece) {
    streamed += piece;
    const item = { id: itemId(), type: "agentMessage", text: piece, channel: "commentary", phase: "commentary" };
    notify("item/agentMessage/delta", { kind: "agentMessage", text: piece, channel: "commentary", itemId: itemId(), item, delta: piece });
  }
  function complete(value, channel) {
    notify("item/completed", { kind: "agentMessage", text: value, channel, itemId: itemId(),
      item: { id: itemId(), type: "agentMessage", text: value, channel, phase: channel === "final" ? "final_answer" : "commentary" } });
  }
  const usage = (input, output) => ({ inputTokens: input, outputTokens: output, cachedInputTokens: 0, cacheWriteTokens: 0,
    activeSeconds: 0, requests: message, reasoningTokens: 0, estimatedCostUsd: 0 });
  const command = (status, extra = {}) => ({ type: "commandExecution", command: "true", cwd, aggregatedOutput: "", id: `${turnId}:call`, tool: "bash", status, ...extra });
  // The installed driver keeps its last turn beside the conversation, so the next process can say what became of it.
  const recordTurn = (id, status) => writeFileSync(turnFile, JSON.stringify({ id, status, items: [] }));
  const ended = status => { const id = turnId; turnId = ""; recordTurn(id, status); send({ method: "turn/completed", params: { threadId, turnId: id, turn: { id, status } } }); };

  async function turn(prompt) {
    // One turn of the task has the plan's steps and its burst. Every other one answers at once with one other piece.
    const planned = plan.everyTurn || turnOfTask === plan.turn, burst = planned ? plan.burst : [], first = planned ? plan.first : plan.other;
    entry({ type: "message", message: { role: "user", content: [{ type: "text", text: prompt }], timestamp: Date.now() } });
    notify("turn/started", { turn: { id: turnId, status: "inProgress" } });
    const opening = { id: `${turnId}:input:opening`, type: "userMessage", content: [] };
    notify("item/started", { itemId: opening.id, item: opening });
    notify("item/completed", { itemId: opening.id, item: opening });
    // The first message: one piece of text, then a command.
    message = 1; streamed = "";
    text(first);
    notify("thread/tokenUsage/updated", { tokenUsage: { total: usage(10, 3), last: usage(10, 3), provider: "openai", upstreamProvider: "openai" } });
    complete(streamed, "commentary");
    assistant(streamed, "toolUse");
    notify("item/started", { itemId: `${turnId}:call`, item: command("inProgress") });
    if (planned) { reached("command-started"); if (!plan.everyTurn) await step("command-ends"); }
    entry({ type: "message", message: { role: "toolResult", toolCallId: `${turnId}:call`, toolName: "bash", content: [{ type: "text", text: "" }], isError: false } });
    notify("item/completed", { itemId: `${turnId}:call`, item: command("completed", { durationMs: 1 }) });
    // As in Pi, the steers that waited for the command's end enter the conversation now.
    for (const { commentId, text: steered } of steers.splice(0)) {
      const item = { id: `${turnId}:input:${commentId}`, type: "userMessage", content: [] };
      entry({ type: "message", message: { role: "user", content: [{ type: "text", text: steered }], timestamp: Date.now() } });
      notify("item/started", { itemId: item.id, item });
      notify("item/completed", { itemId: item.id, item });
    }
    // The second message: the burst.
    message = 2; streamed = "";
    for (const piece of burst) {
      if (plan.paceMs) await new Promise(resolve => setTimeout(resolve, plan.paceMs));
      if (fenced || !turnId) return;
      text(piece);
    }
    if (planned) { reached("burst-sent"); await step("answer-ends"); }
    if (fenced || !turnId) return;
    complete(streamed, "final");
    assistant(streamed, "stop");
    // The answer's structured result, through the completion tool, as Pi's MCP bridge asks for it.
    const id = `${turnId}:finish`;
    await new Promise(resolve => {
      pending.set(id, resolve);
      send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: "paperclip_finish",
        arguments: JSON.parse(readFileSync(join(directory, "result.json"), "utf8")) } });
    });
    ended("completed");
  }

  async function handle({ id, method, params = {} }) {
    if (method === "initialize") return { user: { sessionId: "pi" }, serverInfo: { name: "pi", version: "made-up" } };
    if (method === "thread/start") return open(params, false);
    if (method === "thread/resume") return open(params, true);
    if (method === "thread/read") {
      // As the installed driver: a turn recorded as running that this process does not run was lost with the old one, and it says so.
      let last = existsSync(turnFile) ? JSON.parse(readFileSync(turnFile, "utf8")) : null;
      if (last?.status === "inProgress" && last.id !== turnId) last = { ...last, status: "failed", error: { code: "provider_turn_lost_on_restore", recoverable: true,
        message: "The previous Pi turn was lost when its process stopped." } };
      appendFileSync(join(directory, "reads.jsonl"), `${JSON.stringify({ last, running: turnId || null })}\n`);
      return { thread: { id: threadId, cwd, turns: [...(last && last.id !== turnId ? [last] : []), ...(turnId ? [{ id: turnId, status: "inProgress" }] : [])] } };
    }
    if (method === "turn/start") {
      const prompt = (params.input ?? []).map(item => item.text ?? "").join("\n");
      const prompts = join(directory, "prompts.jsonl");
      appendFileSync(prompts, `${JSON.stringify(prompt)}\n`);
      turnOfTask = readFileSync(prompts, "utf8").trimEnd().split("\n").length;
      if (plan.startsLate && turnOfTask === plan.turn) { reached("turn-asked"); await step("turn-starts"); }
      turnId = `made-up-turn-${process.pid}-${++turns}`; fenced = false; recordTurn(turnId, "inProgress");
      send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
      void turn(prompt);
      return undefined;
    }
    if (method === "turn/steer") {
      // As the installed Pi: a steer waits in Pi's own queue until the running tool call ends. One that arrives while text streams stays there.
      const text = (params.input ?? []).map(item => item.text ?? "").join("\n");
      if (plan.refuses && text.includes(plan.refuses)) throw Object.assign(new Error("pi_steer_not_delivered: Pi is compacting this conversation; the message waits for the next turn"), { rpcCode: -32600 });
      steers.push({ commentId: params.correlationId, text });
      if (plan.answersSteerAfterInterrupt && text.includes(plan.answersSteerAfterInterrupt)) await step("interrupts");
      return { turnId };
    }
    if (method === "turn/interrupt") {
      appendFileSync(join(directory, "interrupts"), `${params.reason ?? ""}\n`);
      if (plan.silent) return undefined;
      if (plan.frozen) { process.kill(process.pid, "SIGSTOP"); return undefined; }
      if (params.reason === "person_stop" && plan.refusesStop) throw new Error("Pi stop refers to a stale, starting or inactive turn");
      if (params.reason === "person_stop") {
        send({ id, result: {} });
        if (plan.endless || plan.endsOnCancel) return undefined;
        if (plan.stopEndsAfterMs) await new Promise(resolve => setTimeout(resolve, plan.stopEndsAfterMs));
        // Not fenced: what the model wrote while the stop was on its way is still sent.
        for (const piece of plan.late) text(piece);
        assistant(streamed, "aborted", { errorMessage: "Request was aborted" });
        // The steers Pi had not taken in go back by their ids (the installed driver's pi_stop_returned_input). A cancel says nothing of them.
        const returned = steers.splice(0).map(({ commentId }) => ({ commentId }));
        if (returned.length) send({ method: "warning", params: { threadId, code: "pi_stop_returned_input", returned, message: "Your message went back to the input box" } });
        complete(`${streamed.trim()}\n\nStopped.`, "final");
        ended("completed");
        return undefined;
      }
      if (plan.endless) return { abort: { type: "response", command: "abort", success: true } };
      if (plan.slowCancel) { reached("cancel-asked"); await new Promise(resolve => setTimeout(resolve, 3_000)); }
      // The model wrote on while the stop was on its way here: these pieces are later than the cancel that sent it.
      for (const piece of plan.late) text(piece);
      fenced = true;
      assistant(streamed, "aborted", { errorMessage: "Request was aborted" });
      ended("cancelled");
      return { abort: { type: "response", command: "abort", success: true } };
    }
    throw Object.assign(new Error("Unsupported Pi proxy method"), { rpcCode: -32601 });
  }

  createInterface({ input: process.stdin }).on("line", line => {
    const frame = JSON.parse(line);
    if (!frame.method) { pending.get(frame.id)?.(); pending.delete(frame.id); return; }
    if (frame.id === undefined) return;
    void handle(frame).then(result => { if (result !== undefined) send({ id: frame.id, result }); },
      error => send({ id: frame.id, error: { code: error.rpcCode ?? -32000, message: error.message } }));
  }).on("close", () => { if (plan.slowExit && turnId) { reached("exit-asked"); setTimeout(() => process.exit(0), 5_000); } else process.exit(0); });
}
