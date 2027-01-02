// Script only the model. The real Runner handles steering and the accepted response wake.
import { randomUUID } from "node:crypto";
import { existsSync, readFileSync, watch, writeFileSync } from "node:fs";
import { join } from "node:path";
import { createInterface } from "node:readline";

export function run(dir, { first, second, mode }) {
  let threadId = randomUUID(), turnId, part = 0;
  const send = value => process.stdout.write(JSON.stringify(value) + "\n");
  const event = (method, params) => send({ method, params: { threadId, turnId, ...params } });
  const item = value => {
    event("item/started", { item: { ...value, text: "" } });
    event("item/completed", { item: value });
  };
  const hear = id => item({ id: `${turnId}:input:${id}`, type: "userMessage", content: [] });
  const answer = (text, answers = []) => item({ id: `${turnId}:m${++part}:b0`, type: "agentMessage", phase: "final_answer", text, answers });
  const done = () => event("turn/completed", { turn: { id: turnId, status: "completed" } });
  const call = (tool, args) => send({ id: tool, method: "item/tool/call", params: { threadId, turnId, callId: tool, tool, arguments: args } });
  const after = (name, next) => {
    const path = join(dir, name);
    const watcher = watch(dir, take);
    function take() {
      if (!existsSync(path)) return;
      watcher.close();
      next(readFileSync(path, "utf8"));
    }
    take();
  };
  const save = taskId => call("comment_on_task", { taskId, body: second });
  const finish = () => call("paperclip_finish", {
    schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: mode === "same" ? first : second,
    continuation: { kind: "response_wake", idempotencyKey: "next-message", summary: "Wait for the next message." },
    completionClaim: { contractRevision: "1", objectiveSatisfied: true, remainingWork: [],
      criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["fixture:opening-times"] }] },
    evidence: [{ ref: "fixture:opening-times" }], verification: [], attentionRequests: [], artifacts: [],
  });
  createInterface({ input: process.stdin }).on("line", line => {
    const { id, method, params, result } = JSON.parse(line);
    const reply = result => send({ id, result });
    if (!method) {
      if (result?.success === false) writeFileSync(join(dir, "refused"), id);
      if (id === "paperclip_finish") done();
      if (id === "comment_on_task" && mode !== "link") finish();
    } else if (method === "initialize") reply({ user: { sessionId: threadId } });
    else if (method === "thread/start" || method === "thread/resume") {
      threadId = params.threadId ?? threadId;
      reply({ model: params.model, modelProvider: "fixture", thread: { id: threadId, sessionId: threadId } });
    } else if (method === "thread/read") reply({ thread: { id: threadId, turns: [] } });
    else if (method === "turn/start") {
      turnId = randomUUID();
      const turn = { id: turnId, status: "inProgress" };
      reply({ turn });
      event("turn/started", { turn });
      if (JSON.stringify(params.input).includes("Respond only with hello")) { answer("hello"); done(); return; }
      hear("opening");
      // Chat can give an unanswered input a new run. Keep that model quiet until both reads of
      // the original run have finished: a second authoring of the first answer would mask a UI bug.
      if (existsSync(join(dir, "input"))) after("read", () => { answer("Follow-up received."); done(); });
      else if (mode === "only") finish();
      else if (mode === "persisted") after("task", save);
      else {
        answer(first);
        if (mode === "link") after("task", save);
      }
    } else if (method === "turn/steer") {
      reply({ accepted: true });
      // Like the messages-in-a-row driver, use the actual comment id (not sent by the Codex facade).
      after("input", data => {
        const { input, taskId } = JSON.parse(data);
        hear(input);
        if (mode === "twice") { answer(first, [input]); done(); }
        else if (mode === "silent") done();
        else if (["saved", "late", "deleted"].includes(mode)) save(taskId);
        else finish();
      });
    } else if (id != null) reply({});
  });
}
