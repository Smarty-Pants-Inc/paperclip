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
let finish;
createInterface({ input: model.stdout }).on("line", line => {
  const frame = JSON.parse(line);
  if (frame.method === "item/tool/call" && frame.params.tool === "paperclip_finish") {
    frame.params.arguments.summary = "The ledger balances.";
  }
  // The semantic report is accepted already; only the ordinary end of
  // the provider turn races the interrupt. Runner cancels pending tools.
  if (frame.method === "turn/completed" && (mode === "natural" || mode === "racing")) {
    finish = () => send(frame);
    if (mode === "natural") release(finish);
    appendFileSync(file("ready"), "ready");
    return;
  }
  // Pi closes a person_stop with a short final and turn.completed, not turn.interrupted.
  if (frame.method === "turn/completed" && frame.params.turn.status === "interrupted") {
    frame.params.turn.status = "completed";
  }
  send(frame);
});
createInterface({ input: process.stdin }).on("line", line => {
  const { method, id, params } = JSON.parse(line);
  if (method === "turn/steer" && mode === "steer") {
    appendFileSync(file("steering"), "S");
    release(() => {
      send({ id, result: { accepted: true } });
      const commentId = readFileSync(file("message"), "utf8");
      for (const method of ["item/started", "item/completed"]) send({ method, params: {
        threadId: params.threadId, turnId: params.expectedTurnId,
        item: { id: params.expectedTurnId + ":input:" + commentId, type: "userMessage", content: [] },
      } });
    }, "receipt");
    return;
  }
  if (method !== "turn/interrupt" || params.reason !== "person_stop") return forward(line);
  appendFileSync(file("interrupts"), "I");
  const refuse = () => send({ id, error: { code: -32001, message: "No live turn" } });
  if (mode === "racing") { finish(); return refuse(); }
  if (mode === "refused") return refuse();
  if (mode === "hung") return send({ id, result: { accepted: true } });
  if (mode === "blocked" || mode === "handoff") return release(mode === "handoff" ? refuse : () => forward(line));
  forward(line);
});
process.stdin.on("end", () => model.stdin.end());
model.on("exit", code => process.exit(code ?? 1));
