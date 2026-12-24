import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";
import { json } from "node:stream/consumers";
import { nativeBinaries, startServer, until, type Json, type Server } from "./helpers/moved-task-server.js";

// A person's answer to a question that a model asks in its turn, from the person's own HTTP request to the model's process.
// The real server runs as its own process, with the real runner daemon. Only the model is made up. For Codex it is a process
// that speaks Codex's protocol, asks the question that the test gives it, keeps its turn open, and logs each answer that it
// gets. For ACPX it is Anthropic's HTTP API, and the real Claude agent asks its question and reads the answer.
// The secret value is made up at run time. It is a company secret in the agent's environment, and one question has it as its id.
const runner = path.resolve(import.meta.dirname, "../../../packages/paperclip-runner"), target = path.join(runner, "runner/target");
const fakeCodex = ["release", "debug"].map(build => path.join(target, build, "fake-codex-app-server")).find(file => existsSync(file));

/** A process that finds the file ASK takes it and asks its questions. Without that file it is the plain fixture. */
const model = (dir: string) => `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync, readFileSync, renameSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)}, mine = dir + "/ask-" + process.pid;
let ask = null, threadId = null;
try { renameSync(dir + "/ASK", mine); ask = JSON.parse(readFileSync(mine, "utf8")); } catch {}
const child = spawn(${JSON.stringify(fakeCodex)}, ["--state-file", dir + "/state-" + process.pid + ".json", "--durable-turn-ids",
  ...(ask ? ["--hold-turn"] : []), ...process.argv.slice(2)], { stdio: ["pipe", "pipe", "inherit"] });
const parse = (line) => { try { return JSON.parse(line) ?? {}; } catch { return {}; } };
createInterface({ input: child.stdout }).on("line", (line) => {
  process.stdout.write(line + "\\n");
  const frame = parse(line);
  if (frame.result && frame.result.thread) threadId = frame.result.thread.id;
  if (ask && frame.method === "turn/started") process.stdout.write(JSON.stringify({ id: "ask", method: "item/tool/requestUserInput",
    params: { threadId, turnId: frame.params.turn.id, itemId: "ask", isBlocking: true, questions: ask.questions } }) + "\\n");
});
createInterface({ input: process.stdin }).on("line", (line) => {
  const frame = parse(line);
  if (frame.id === "ask" && !frame.method) appendFileSync(dir + "/answers.log", JSON.stringify({ task: ask.task, answers: (frame.result || {}).answers }) + "\\n");
  else child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
child.on("exit", (code) => process.exit(code ?? 0));
`;

/** Anthropic's messages API. Its model asks one question with the agent's own question tool. It keeps each result it gets back. */
function claudeModel() {
  const results: string[] = [];
  const question = { question: "What is the story?", header: "Story", multiSelect: false,
    options: [{ label: "Short", description: "A short one." }, { label: "Long", description: "A long one." }] };
  const api = createServer(async (request, response) => {
    if (request.method !== "POST" || !request.url?.startsWith("/v1/messages") || request.url.includes("count_tokens")) {
      response.setHeader("content-type", "application/json").end(JSON.stringify({ data: [], has_more: false, input_tokens: 1 }));
      return;
    }
    const body = await json(request) as Json;
    const content = (body.messages as Json[]).findLast(message => message.role === "user")?.content;
    const result = Array.isArray(content) ? content.find((part: Json) => part.type === "tool_result") : undefined;
    if (result) results.push([result.content].flat().map((part: Json | string) => typeof part === "string" ? part : part.text ?? "").join(""));
    const asks = !result && (body.tools as Json[] | undefined)?.some(tool => tool.name === "AskUserQuestion");
    const message = { id: `msg_${randomBytes(6).toString("hex")}`, type: "message", role: "assistant", model: body.model, stop_sequence: null };
    if (!body.stream) {
      response.setHeader("content-type", "application/json").end(JSON.stringify({ ...message, content: [{ type: "text", text: "Done." }],
        stop_reason: "end_turn", usage: { input_tokens: 1, output_tokens: 1 } }));
      return;
    }
    const frames = [
      { type: "message_start", message: { ...message, content: [], stop_reason: null, usage: { input_tokens: 1, output_tokens: 0 } } },
      { type: "content_block_start", index: 0, content_block: asks ? { type: "tool_use", id: "toolu_ask", name: "AskUserQuestion", input: {} } : { type: "text", text: "" } },
      { type: "content_block_delta", index: 0, delta: asks ? { type: "input_json_delta", partial_json: JSON.stringify({ questions: [question] }) } : { type: "text_delta", text: "Done." } },
      { type: "content_block_stop", index: 0 },
      { type: "message_delta", delta: { stop_reason: asks ? "tool_use" : "end_turn", stop_sequence: null }, usage: { output_tokens: 1 } },
      { type: "message_stop" },
    ];
    response.setHeader("content-type", "text/event-stream").end(frames.map(frame => `event: ${frame.type}\ndata: ${JSON.stringify(frame)}\n\n`).join(""));
  });
  return { api, results };
}

describe.skipIf(!nativeBinaries)("a person's answer on its way to the model that asked", () => {
  let server: Server, dir: string, companyId: string;
  const claude = claudeModel();
  const registered = `made_up_${randomBytes(9).toString("hex")}`;
  const tasks: Record<"fieldNames" | "tooLong" | "secretId" | "toClaude", { id: string; card: Json }> = {} as never;

  async function agent(name: string, adapterConfig: Json) {
    const { api } = server;
    const { id } = await api<Json>("create agent", "POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "paperclip_runner", adapterConfig,
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true, maxConcurrentRuns: 3 } } });
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await api<Json>("read agent", "GET", `/agents/${id}`)).status), 300_000);
    return id as string;
  }
  /** Assigns a task whose run asks a question, and waits for the card that the person sees. The made-up Codex asks for these ids. */
  async function ask(agentId: string, title: string, ids: string[] = []) {
    const { api } = server;
    const { id } = await api<Json>("create task", "POST", `/companies/${companyId}/issues`, { title, status: "todo" });
    if (ids.length > 0) writeFileSync(path.join(dir, "ASK"), JSON.stringify({ task: id, questions: ids.map(question => ({ id: question, header: "Part", question: "What is it?", options: null })) }));
    await api("assign", "PATCH", `/issues/${id}`, { assigneeAgentId: agentId });
    const card = await until("the question card", async () =>
      (await api<Json[]>("read cards", "GET", `/issues/${id}/interactions`)).find(entry => entry.kind === "ask_user_questions"))
      .catch(async (error: Error) => {
        const [last] = await api<Json[]>("read runs", "GET", `/issues/${id}/runs`);
        const run = last && await api<Json>("read run", "GET", `/heartbeat-runs/${last.runId}`);
        throw new Error(`${error.message}; its last run: ${run ? `${run.status}, ${run.errorCode}, ${run.error}` : "none"}`);
      });
    return { id: id as string, card };
  }
  const answer = ({ id, card }: { id: string; card: Json }, text: string) => server.api("answer", "POST", `/issues/${id}/interactions/${card.id}/respond`,
    // Claude's form has its choices in one question and the person's own words in the next one.
    { answers: (card.payload.questions as Json[]).filter(question => question.allowOther).map(question => ({ questionId: question.id, optionIds: [], otherText: text })) });

  /** Every answer that the model's process got for a task. When a run is cancelled, its open question is closed with no answers. */
  const received = (id: string) => (existsSync(path.join(dir, "answers.log")) ? readFileSync(path.join(dir, "answers.log"), "utf8").trim().split("\n") : [])
    .map(line => JSON.parse(line) as Json).filter(entry => entry.task === id && Object.keys(entry.answers ?? {}).length > 0).map(entry => entry.answers);
  const notices = async (id: string) => (await server.api<Json[]>("read comments", "GET", `/issues/${id}/comments`)).filter(comment => comment.authorType === "system");
  const runs = async (id: string) => (await server.api<Json[]>("read runs", "GET", `/issues/${id}/runs`)).map(run => run.status as string);
  const refused = ({ id }: { id: string }) => until("the notice and the end of the run", async () =>
    (await notices(id)).length > 0 && (await runs(id)).every(status => status === "cancelled"));

  beforeAll(async () => {
    // The Claude agent runs in the Runner's sidecar. The CI lane with the Runner's programs does not build that.
    execFileSync(process.execPath, ["scripts/build-verified-provider-entrypoints.mjs"], { cwd: runner, stdio: "pipe", timeout: 300_000 });
    dir = mkdtempSync(path.join(os.tmpdir(), "answer-model-"));
    const command = path.join(dir, "codex");
    writeFileSync(command, model(dir));
    chmodSync(command, 0o755);
    server = await startServer({ PAPERCLIP_STOP_CODEX_COMMAND: command, HEARTBEAT_SCHEDULER_INTERVAL_MS: "1000" });
    const { api } = server;
    companyId = (await api<Json>("create company", "POST", "/companies", { name: "Answers" })).id;
    const secret = await api<Json>("create secret", "POST", `/companies/${companyId}/secrets`, { name: "made-up", value: registered });
    const codex = await agent("Codex", { provider: "codex", model: "test-model", lifecycleMode: "per_turn", env: { MADE_UP: { type: "secret_ref", secretId: secret.id, version: "latest" } } });
    await new Promise<void>(resolve => claude.api.listen(0, "127.0.0.1", resolve));
    const acpx = await agent("Claude", { provider: "acpx", acpxAgent: "claude", model: "claude-sonnet-5-5",
      env: { ANTHROPIC_BASE_URL: `http://127.0.0.1:${(claude.api.address() as AddressInfo).port}`, ANTHROPIC_API_KEY: "made-up-fixture-key" } });
    // The questions wait side by side, so that the bounded retries of the two refused answers run at the same time.
    tasks.fieldNames = await ask(codex, "Ids like field names", ["answers", "options", "metadata"]);
    tasks.tooLong = await ask(codex, "A long answer", ["story"]);
    tasks.secretId = await ask(codex, "An id with a secret value", [registered]);
    tasks.toClaude = await ask(acpx, "A long answer to Claude");
    await answer(tasks.fieldNames, "Blue");
    await answer(tasks.toClaude, "x".repeat(4_500));
    await answer(tasks.tooLong, "x".repeat(4_500));
    await answer(tasks.secretId, "Blue");
  }, 900_000);
  afterAll(async () => { await server?.stop(); claude.api.closeAllConnections(); claude.api.close(); if (dir) rmSync(dir, { recursive: true, force: true }); }, 120_000);

  it("reaches the model once when the question ids are field names", async () => {
    await until("the answer", async () => received(tasks.fieldNames.id).length > 0);
    // The two refused answers have used all their tries by then, so a second delivery of this one would show.
    await refused(tasks.tooLong);
    const blue = { answers: ["Blue"] };
    expect(received(tasks.fieldNames.id)).toEqual([{ answers: blue, options: blue, metadata: blue }]);
    expect(await notices(tasks.fieldNames.id)).toEqual([]);
    expect(await runs(tasks.fieldNames.id)).toEqual(["running"]);
  }, 400_000);

  it("reaches an ACPX agent whole when it is longer than Codex's limit", async () => {
    await until("the answer", async () => claude.results.length > 0);
    await refused(tasks.tooLong);
    expect(claude.results).toEqual([expect.stringMatching(/(?<!x)x{4500}(?!x)/)]);
    expect(await notices(tasks.toClaude.id)).toEqual([]);
  }, 400_000);

  it("is not sent to Codex over its 4,000-byte limit: the person is told once, and the run that waited ends", async () => {
    await refused(tasks.tooLong);
    expect(received(tasks.tooLong.id)).toEqual([]);
    expect(await notices(tasks.tooLong.id)).toMatchObject([{ presentation: { title: "Answer not sent" }, body: expect.stringContaining("Send a shorter answer as a message.") }]);
  }, 400_000);

  it("is not sent when the question's id is a secret value: the notice gives a next step and does not show the id", async () => {
    await refused(tasks.secretId);
    expect(received(tasks.secretId.id)).toEqual([]);
    const [notice, ...more] = await notices(tasks.secretId.id);
    expect(more).toEqual([]);
    expect(notice).toMatchObject({ presentation: { title: "Answer not sent" }, body: expect.stringContaining("Send your answer again as a message") });
    expect(notice!.body).not.toContain(registered);
    // The fault is in the id. The notice must not say that the server could not read its record of secret values.
    expect(notice!.body).not.toMatch(/could not be read|repaired/);
  }, 400_000);
});
