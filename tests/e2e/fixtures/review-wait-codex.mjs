// Scripted Codex for chat-review-wait-answer.fork.journey.ts. The test names what the next turn reports in
// <dir>/mode: "review" asks a person to review, "wait" ends the turn to wait for the next message.
import { randomUUID } from "node:crypto";
import { appendFileSync, readFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

if (process.argv.includes("--version")) {
  console.log("codex-cli 0.115.0 (review-wait fixture)");
  process.exit(0);
}
const dir = process.argv[2];
const note = (line) => appendFileSync(join(dir, "provider.log"), `${line}\n`);
const mode = () => { try { return readFileSync(join(dir, "mode"), "utf8").trim(); } catch { return "final"; } };
const send = (value) => process.stdout.write(JSON.stringify(value) + "\n");
const ANSWERS = {
  review: "The draft of the ledger summary is ready. Please review it before I send it.",
  wait: "There are six inkwells. I will wait for your next message.",
  final: "Codex completed the fake turn.",
};
let threadId = randomUUID();
let turnId;
let turn;

const event = (method, details) => send({ method, params: { threadId, turnId, ...details } });
const finish = () => {
  event("turn/completed", { turn: { id: turnId, status: "completed" } });
};
// A made-up task has one default criterion. A later message raises the contract's revision; the refusal names it,
// and the report is sent once more with it, as an agent does.
const report = (id = "report", revision = "1") => {
  const criteria = ["objective"];
  const review = turn === "review";
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: "paperclip_finish", arguments: {
    schema: "paperclip.run_result.v1",
    reportedWorkDisposition: review ? "needs_review" : "yielded",
    summary: ANSWERS[turn],
    completionClaim: { contractRevision: revision, objectiveSatisfied: review,
      criteria: criteria.map((criterionId) => ({ criterionId, status: review ? "satisfied" : "unknown", evidenceRefs: [] })),
      remainingWork: review ? [] : [{ description: "Answer the next message", blocksCompletion: true }] },
    ...(review ? {} : { continuation: { kind: "response_wake", summary: "Wait for the next message.",
      idempotencyKey: `wait-${turnId}` } }),
    evidence: [], verification: [], artifacts: [],
    attentionRequests: review ? [{ kind: "review", ownerClass: "human", summary: "Review the summary before it is sent." }] : [],
  } } });
};
createInterface({ input: process.stdin }).on("line", (line) => {
  const message = JSON.parse(line);
  const { id, method, params } = message;
  if (!method) {
    if (id !== "report" && id !== "report-again") return;
    note(`${id} success=${message.result?.success}`);
    const required = /This turn requires "(\d+)"/.exec(JSON.stringify(message).replaceAll("\\", ""))?.[1];
    if (id === "report" && message.result?.success !== true && required) return report("report-again", required);
    return finish();
  }
  const reply = (result) => send({ id, result });
  if (method === "initialize") reply({ user: { sessionId: threadId } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params?.threadId ?? threadId;
    reply({ model: params?.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
  } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
  else if (method === "turn/start") {
    turnId = randomUUID();
    turn = JSON.stringify(params.input).includes("Respond only with hello") ? "probe" : mode();
    note(`turn ${turn}`);
    reply({ turn: { id: turnId, status: "inProgress" } });
    event("turn/started", { turn: { id: turnId, status: "inProgress" } });
    const opening = { id: randomUUID(), type: "userMessage", content: [] };
    event("item/started", { item: opening });
    event("item/completed", { item: opening });
    if (turn === "probe" || turn === "final") {
      const item = { id: randomUUID(), type: "agentMessage", status: "completed", phase: "final_answer",
        text: turn === "probe" ? "hello" : ANSWERS.final };
      event("item/started", { item });
      event("item/completed", { item });
      return finish();
    }
    report();
  } else if (method === "turn/interrupt") {
    reply({});
    event("turn/completed", { turn: { id: turnId, status: "interrupted" } });
  } else if (id != null) reply({});
});
