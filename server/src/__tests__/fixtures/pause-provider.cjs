// Protocol gate in front of the outside model. The real Runner still drives the
// requests, the event stream, the semantic finish tool and thread resumption.
const { spawn } = require("node:child_process");
const { appendFileSync, existsSync, readFileSync, watch } = require("node:fs");
const { createInterface } = require("node:readline");
const file = name => __dirname + "/" + name;
const mode = readFileSync(file("scenario"), "utf8");
const model = spawn(file("model"), process.argv.slice(2), { stdio: ["pipe", "pipe", "inherit"] });
const send = frame => process.stdout.write(JSON.stringify(frame) + "\n");
const forward = line => model.stdin.write(line + "\n");
const release = (fn, name = "release") => {
  const watcher = watch(__dirname, check);
  function check() {
    if (!existsSync(file(name))) return;
    watcher.close();
    fn();
  }
  check();
};
const reported = mode.startsWith("reported"), reads = mode === "reported, read";
let finish, unheard;
// How Pi closes a turn: a stopped one with these words and no list, one that it finished with its answer and the messages it answered.
const close = (threadId, turnId, item) => {
  send({ method: "item/completed", params: { threadId, turnId, item: { type: "agentMessage", phase: "final_answer", ...item } } });
};
createInterface({ input: model.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (unheard !== undefined && (frame.id === unheard || frame.method === "turn/completed")) return;
  if (frame.method === "item/tool/call" && frame.params.tool === "paperclip_finish") {
    frame.params.arguments.summary = "The ledger balances.";
    if (reported) return release(() => send(frame), "message-taken");
  }
  // The semantic report is accepted already; only the ordinary end of
  // the provider turn races the interrupt. Runner cancels pending tools.
  if (frame.method === "turn/completed" && (["natural", "racing", "saving"].includes(mode) || reported)) {
    finish = () => send(frame);
    if (mode === "natural" || mode === "saving") release(finish);
    appendFileSync(file("ready"), "ready");
    return;
  }
  // Pi closes a person_stop with a short final and turn.completed, not turn.interrupted.
  if (frame.method === "turn/completed" && frame.params.turn.status === "interrupted") {
    close(frame.params.threadId, frame.params.turn.id, { id: frame.params.turn.id + ":stopped", text: "Stopped." });
    frame.params.turn.status = "completed";
  }
  send(frame);
});
const enters = params => {
  const commentId = readFileSync(file("message"), "utf8");
  for (const method of ["item/started", "item/completed"]) send({ method, params: {
    threadId: params.threadId, turnId: params.expectedTurnId,
    item: { id: params.expectedTurnId + ":input:" + commentId, type: "userMessage", content: [] },
  } });
};
createInterface({ input: process.stdin }).on("line", line => {
  const { method, id, params } = JSON.parse(line);
  if (method === "turn/steer" && mode === "steer") {
    appendFileSync(file("steering"), "S");
    release(() => {
      send({ id, result: { accepted: true } });
      enters(params);
    }, "receipt");
    return;
  }
  // Pi takes the message. It reads it at once, or has not read it when the Pause comes.
  if (method === "turn/steer" && reported) {
    send({ id, result: { accepted: true } });
    if (reads) enters(params);
    return appendFileSync(file("message-taken"), "M");
  }
  if (method !== "turn/interrupt" || params.reason !== "person_stop") return forward(line);
  appendFileSync(file("interrupts"), "I");
  const refuse = () => send({ id, error: { code: -32001, message: "No live turn" } });
  if (mode === "racing") { finish(); return refuse(); }
  // Pi refuses while it saves a turn that it is ending.
  if (mode === "refused" || mode === "saving") return refuse();
  // Pi takes the interrupt and has finished by itself before it works.
  if (mode === "answered") {
    unheard = id;
    forward(line);
    send({ id, result: { accepted: true } });
    close(params.threadId, params.turnId, { id: "answer", text: "The ledger balances.", answers: [] });
    return send({ method: "turn/completed", params: { threadId: params.threadId, turn: { id: params.turnId, status: "completed", items: [] } } });
  }
  if (reported) {
    send({ id, result: { accepted: true } });
    return release(() => cut(params), mode === "reported, early Resume" ? "release" : "ready");
  }
  if (mode === "hung") return send({ id, result: { accepted: true } });
  if (mode === "blocked" || mode === "handoff") return release(mode === "handoff" ? refuse : () => forward(line));
  forward(line);
});
// Pi ends a turn that had reported its task as done, and hands back what it has not read.
function cut({ threadId, turnId }) {
  if (!reads) send({ method: "warning", params: { threadId, turnId, code: "pi_stop_returned_input",
    message: "Your message went back to the input box", returned: [{ commentId: readFileSync(file("message"), "utf8") }] } });
  close(threadId, turnId, { id: turnId + ":stopped", text: "Stopped." });
  finish();
}
process.stdin.on("end", () => model.stdin.end());
model.on("exit", code => process.exit(code ?? 1));
