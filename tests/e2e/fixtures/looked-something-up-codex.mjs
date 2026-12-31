// A scripted Codex for a real Runner: the Runner, the tool authority, the saved files and the run log are the product's
// own. Only the model is replaced. Each turn plays the steps that the journey wrote to `<root>/script.json`.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (look-up fixture)");
  process.exit(0);
}
const root = process.argv[2];
const send = (value) => process.stdout.write(`${JSON.stringify(value)}\n`);
let threadId = randomUUID();
let turnId, calls = 0;
const pending = new Map();
let native = false;
// Some providers also report their own call of a tool; a turn with `native` does, and the two reports make one row.
const call = (tool, args) => new Promise((resolve) => {
  const id = `call-${turnId}-${++calls}`;
  const item = { type: "dynamicToolCall", id: `${id}-own`, server: "paperclip", tool, arguments: args };
  if (native) send({ method: "item/started", params: { threadId, turnId, item: { ...item, status: "inProgress" } } });
  pending.set(id, (result) => {
    if (native) send({ method: "item/completed", params: { threadId, turnId, item: { ...item,
      status: result.success === false ? "failed" : "completed", success: result.success, contentItems: result.contentItems } } });
    resolve(result);
  });
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } });
});

// The journey lets a held turn go on by writing the file it waits for.
function released(name) {
  const file = join(root, name);
  writeFileSync(join(root, `${name}.reached`), "");
  if (existsSync(file)) return Promise.resolve();
  return new Promise((resolve) => {
    const watcher = watch(root, () => {
      if (!existsSync(file)) return;
      watcher.close();
      resolve();
    });
  });
}

function answerOf(response) {
  for (const item of response?.contentItems ?? []) {
    try { const parsed = JSON.parse(item.text); return parsed.value ?? parsed; } catch { /* not JSON */ }
  }
  return response;
}

function say(text, phase) {
  const item = { id: randomUUID(), type: "agentMessage", phase, text };
  send({ method: "item/started", params: { threadId, turnId, item: { ...item, text: "" } } });
  send({ method: "item/completed", params: { threadId, turnId, item } });
}

async function play() {
  const script = JSON.parse(readFileSync(join(root, "script.json"), "utf8"));
  native = Boolean(script.native);
  const saved = {};
  let files = 0;
  for (const step of script.steps) {
    if (step.say) say(step.say, "commentary");
    else if (step.think) {
      const id = randomUUID();
      send({ method: "item/started", params: { threadId, turnId, item: { type: "reasoning", id, summary: [], content: [] } } });
      send({ method: "item/reasoning/summaryTextDelta", params: { threadId, turnId, itemId: id, summaryIndex: 0, delta: step.think } });
      send({ method: "item/completed", params: { threadId, turnId, item: { type: "reasoning", id, summary: [step.think], content: [] } } });
    }
    else if (step.hold) await released(step.hold);
    else {
      let [tool, args] = [step.tool, step.args];
      if (step.download) {
        // The name of an earlier save, or the identity of a real file.
        const file = typeof step.download === "string" ? saved[step.download] : step.download;
        if (!file) throw new Error(`No saved answer named ${step.download}`);
        // `wrongHash` makes the download fail after the answer was saved.
        [tool, args] = ["download_artifact", { artifactId: file.artifactId, byteSize: file.byteSize, sha256: step.wrongHash ? "0".repeat(64) : file.sha256,
          destination: `lookup-${turnId}-${++files}.json` }];
      }
      const response = await call(tool, args);
      const answer = answerOf(response);
      const artifact = answer?.artifact ?? answer?.result?.artifact;
      if (step.as && artifact) saved[step.as] = artifact;
    }
  }
  await call("paperclip_finish", { schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: script.answer,
    completionClaim: { contractRevision: completionContract.revision, objectiveSatisfied: true,
      criteria: completionContract.criterionIds.map((criterionId) => ({ criterionId, status: "satisfied", evidenceRefs: ["fixture:look-up"] })), remainingWork: [] },
    evidence: [{ ref: "fixture:look-up" }], verification: [{ commandOrCheck: "Fixture outcome", status: "passed" }], attentionRequests: [], artifacts: [] });
  say(script.answer, "final_answer");
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
}

let completionContract = { revision: "1", criterionIds: ["objective"] };
function readContract(params) {
  for (const part of params?.input ?? []) {
    try {
      const outer = JSON.parse(part.text);
      const envelope = typeof outer.message === "string" ? JSON.parse(outer.message) : outer;
      const contract = envelope.task?.completionContract ?? envelope.completionContract;
      if (contract?.revision && contract.criteria) completionContract = { revision: contract.revision, criterionIds: contract.criteria.map((c) => c.id) };
    } catch { /* ordinary text */ }
  }
}

createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  const { id, method, params } = message;
  if (!method) {
    pending.get(id)?.(message.result ?? { success: false, error: message.error });
    pending.delete(id);
    return;
  }
  const reply = (result) => send({ id, result });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    if (params?.completionContract) completionContract = params.completionContract;
    reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, status: { type: "idle" }, turns: [] } });
  else if (method === "turn/start") {
    turnId = randomUUID();
    calls = 0;
    readContract(params);
    reply({ turn: { id: turnId, status: "inProgress" } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    if (JSON.stringify(params.input).includes("Respond only with hello")) {
      say("hello", "final_answer");
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
      return;
    }
    setTimeout(() => void play().catch((error) => {
      process.stderr.write(`Look-up fixture: ${error.message}\n`);
      send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "failed", error: { message: error.message } } } });
    }), 50);
  } else if (id != null) reply({});
});
