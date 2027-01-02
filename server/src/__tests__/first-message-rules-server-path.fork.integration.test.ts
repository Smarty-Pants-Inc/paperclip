import { afterAll, beforeAll, describe, expect } from "vitest";
import { randomUUID } from "node:crypto";
import { chmodSync, existsSync, readFileSync, writeFileSync } from "node:fs";
import path from "node:path";
import { defaultCapabilityRunnerdBinary } from "../vendor/paperclip-runner/index.js";
import { fakeCodexAppServer, realProcessIt } from "./helpers/native-restart.js";
import { startServer, terminal, until, type Server } from "./helpers/real-server.fork.js";

// Fork. The real server as its own process, with the real runner daemon. Only the provider is scripted. Avery works
// through the server's HTTP routes, and the test reads what the provider received and what Avery can open afterwards:
// - the first message of a run holds the task rules, on a new session and on one that stays warm between two messages;
// - an agent that reports a file it did not register is told the register_deliverable call, and that call works with the
//   agent's own path; for a name that the tool refuses, the agent gets the general advice and no call;
// - what the agent wrote behind a question mark does not come back to the provider.

const FILE_RULE = "When the requested result is a file, use register_deliverable before paperclip_finish.";
const CSV = "month,total\nmarch,42\n";
// A plain name that a command can take for an option, and one that register_deliverable refuses.
const NAME = "-march.csv", BROKEN = "./out/ma\nrch.csv";
const MADE_UP_KEY = "made-up-key-7f3a", CITED = `./${NAME}?token=${MADE_UP_KEY}`;

/** The fixture, that logs each turn's message. In a turn about march.csv it acts as an agent: it writes the file,
 * reports it unregistered, follows the refusal to the letter, and reports again. */
function scriptProvider(dir: string) {
  writeFileSync(path.join(dir, "codex"), `#!${process.execPath}
const { execFileSync, spawn } = require("node:child_process");
const { appendFileSync, mkdirSync, writeFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)};
const child = spawn(${JSON.stringify(fakeCodexAppServer)}, ["--state-file", dir + "/state.json", "--durable-turn-ids", ...process.argv.slice(2)],
  { stdio: ["pipe", "pipe", "inherit"] });
const send = (line) => process.stdout.write(line + "\\n");
const answers = new Map();
let cwd = "", threadId = "", task = null, held = null, calls = 0;
async function act(turnId) {
  const call = (tool, args) => new Promise((resolve) => {
    const id = "scripted-" + process.pid + "-" + ++calls;
    answers.set(id, (result) => { let { text } = result.contentItems[0];
      try { text = JSON.parse(text).contentItems[0].text; } catch { /* the answer itself */ }
      const answer = { tool, success: result.success, text };
      appendFileSync(dir + "/answers.jsonl", JSON.stringify(answer) + "\\n"); resolve(answer); });
    send(JSON.stringify({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool, arguments: args } }));
  });
  const { revision, criteria } = task.completionContract;
  const finish = (ref) => call("paperclip_finish", { reportedWorkDisposition: "done", summary: "The file is ready.",
    completionClaim: { contractRevision: revision, objectiveSatisfied: true, remainingWork: [],
      criteria: criteria.map(({ id }) => ({ criterionId: id, status: "satisfied", evidenceRefs: [] })) },
    evidence: [], verification: [], attentionRequests: [], artifacts: [{ kind: "file", ref }] });
  mkdirSync(cwd + "/out", { recursive: true });
  for (const name of [${JSON.stringify(BROKEN)}, ${JSON.stringify(NAME)}]) writeFileSync(cwd + "/" + name, ${JSON.stringify(CSV)});
  await finish(${JSON.stringify(BROKEN)});
  const refusal = (await finish(${JSON.stringify(CITED)})).text;
  const told = /Run: (.+?)\\. Call register_deliverable with (\\{.+?\\})\\. /.exec(refusal);
  if (!told) return;
  const [command, args] = [told[1], told[2]].map(text => text.replaceAll("<path>", ${JSON.stringify(NAME)}));
  const [bytes, sha256] = execFileSync("sh", ["-c", command], { cwd, encoding: "utf8" }).split(/\\s+/);
  const registered = await call("register_deliverable", JSON.parse(args.replaceAll("<bytes>", bytes).replaceAll("<sha256>", sha256)));
  const [attachment] = /[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}/.exec(registered.text.slice(registered.text.indexOf("attachmentId"))) ?? [];
  await finish("deliverable:" + attachment);
}
createInterface({ input: child.stdout }).on("line", (line) => {
  if (held) { held.push(line); return; }
  send(line);
  const frame = JSON.parse(line);
  threadId = frame.result?.thread?.id ?? threadId;
  if (frame.method !== "turn/started" || !task) return;
  held = [];
  void act(frame.params.turn.id).finally(() => { const rest = held; held = task = null; rest.forEach(send); });
});
createInterface({ input: process.stdin }).on("line", (line) => {
  const frame = JSON.parse(line);
  if (answers.has(frame.id)) { answers.get(frame.id)(frame.result); answers.delete(frame.id); return; }
  if (frame.method === "thread/start" || frame.method === "thread/resume") cwd = frame.params.cwd;
  if (frame.method === "turn/start") {
    const text = frame.params.input.map((part) => part.text ?? "").join("");
    appendFileSync(dir + "/turns.jsonl", JSON.stringify(text) + "\\n");
    if (text.includes("march.csv")) task = JSON.parse(text);
  }
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`);
  chmodSync(path.join(dir, "codex"), 0o755);
}

describe("the first message of a run holds the task rules, on the real server (fork)", () => {
  let server: Server | null = null;
  beforeAll(async () => {
    if (!existsSync(defaultCapabilityRunnerdBinary()) || !existsSync(fakeCodexAppServer)) return;
    server = await startServer();
    scriptProvider(server.providerDir);
  }, 600_000);
  afterAll(async () => { await server?.stop(); }, 120_000);

  const saved = (name: string) => {
    const file = path.join(server!.providerDir, name);
    return existsSync(file) ? readFileSync(file, "utf8").trim().split("\n").map(line => JSON.parse(line)) : [];
  };
  const rules = (message: string) => (JSON.parse(message) as { constraints?: string[] }).constraints ?? [];
  const settled = (issueId: string, runs: number) => until(`${runs} finished runs`, async () => {
    const rows = await server!.avery<Array<{ runId: string; status: string; startedAt: string }>>("list task runs", "GET", `/api/issues/${issueId}/runs`);
    return rows.length >= runs && rows.every(row => terminal.includes(row.status)) ? rows : null;
  }, 240_000);

  realProcessIt("a task's run has the rules, and the refusal of an unregistered file gives the call that delivers it", async () => {
    const { avery, agents, companyId } = server!;
    const { id } = await avery("create task", "POST", `/api/companies/${companyId}/issues`, { title: "Export March",
      description: "Export the March total as a CSV file named march.csv.", assigneeAgentId: agents.perTurn, status: "todo" });
    await settled(id, 1);
    const answers = saved("answers.jsonl");
    process.stdout.write(`OBS ${JSON.stringify({ rules: rules(saved("turns.jsonl")[0]), answers })}\n`);
    expect(rules(saved("turns.jsonl")[0])).toContainEqual(expect.stringContaining(FILE_RULE));
    expect(JSON.stringify(answers)).not.toContain(MADE_UP_KEY);
    expect(answers.map(answer => [answer.tool, answer.success])).toEqual([["paperclip_finish", false], ["paperclip_finish", false],
      ["register_deliverable", true], ["paperclip_finish", true]]);
    expect(answers[0].text).toContain("workspace-only file");
    expect(answers[0].text).not.toContain("Run: ");
    expect(answers[1].text).toContain(`"filename":"${NAME}"`);
    const [file] = await avery<Array<{ originalFilename: string; contentType: string; contentPath: string }>>("list files", "GET", `/api/issues/${id}/attachments`);
    expect(file).toMatchObject({ originalFilename: NAME, contentType: "text/csv", byteSize: CSV.length });
    await until("the task to be done", async () => (await avery("read task", "GET", `/api/issues/${id}`)).status === "done");
  }, 600_000);

  realProcessIt("a chat with an agent that stays warm has the rules of its own run in every message", async () => {
    const { avery, agents, companyId } = server!;
    const before = saved("turns.jsonl").length;
    const { id } = await avery("open chat", "POST", `/api/companies/${companyId}/chats/${agents.warm}`, {});
    const say = (body: string) => avery("send message", "POST", `/api/issues/${id}/comments`, { body, clientRequestId: randomUUID() });
    await say("How was March?");
    await settled(id, 1);
    // The run that an answered question starts gets one rule more, about that answer.
    const question = await avery("ask", "POST", `/api/issues/${id}/interactions`, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "month", prompt: "Which month?", selectionMode: "single", required: true,
        options: [{ id: "april", label: "April" }, { id: "may", label: "May" }] }] } });
    await avery("answer", "POST", `/api/issues/${id}/interactions/${question.id}/respond`, { answers: [{ questionId: "month", optionIds: ["april"] }] });
    await settled(id, 2);
    await say("Thank you.");
    const runs = await settled(id, 3);
    // Each later run attached directly to the session that the first one had opened.
    const direct = await Promise.all(runs.map(async run => {
      const events = await avery<Array<{ payload: { span?: string; fastPathHit?: boolean } | null }>>("read events", "GET", `/api/heartbeat-runs/${run.runId}/events?limit=1000`);
      return { startedAt: run.startedAt, hit: events.find(event => event.payload?.span === "native.controller.backend_setup")?.payload?.fastPathHit };
    }));
    const hits = direct.sort((a, b) => a.startedAt.localeCompare(b.startedAt)).map(run => run.hit);
    const messages = saved("turns.jsonl").slice(before);
    const answered = messages.map(message => rules(message).some(rule => rule.includes("already authoritatively answered")));
    process.stdout.write(`OBS ${JSON.stringify({ attachedDirectly: hits, rules: messages.map(message => rules(message).length), ruleAboutTheAnswer: answered })}\n`);
    expect(hits).toEqual([false, true, true]);
    expect(messages).toHaveLength(3);
    for (const message of messages) expect(rules(message)).toContainEqual(expect.stringContaining(FILE_RULE));
    expect(answered).toEqual([false, true, false]);
  }, 600_000);
});
