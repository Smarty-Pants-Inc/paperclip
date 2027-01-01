import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";

// An agent that sends `$(cat file)` after the file is gone sends the shell's error line. The real server runs as its own
// process, with the real runner daemon, and a native run sends such lines with its own Paperclip tools. Only the model is
// made up: a process that speaks Codex's protocol, makes the tool calls of a list and keeps the answers.
const repoRoot = path.resolve(import.meta.dirname, "../../..");
const target = path.join(repoRoot, "packages/paperclip-runner/runner/target");
const runnerd = process.env.PAPERCLIP_RUNNER_BINARY
  ?? ["release", "debug"].map(build => path.join(target, build, "paperclip-runnerd")).find(file => existsSync(file));
type Json = Record<string, any>;

const FINAL = "cat: final-answer.md: No such file or directory";
const model = (dir: string) => `#!${process.execPath}
const { appendFileSync, existsSync, readFileSync, renameSync } = require("node:fs");
const { createInterface } = require("node:readline");
const dir = ${JSON.stringify(dir)}, threadId = "thread-" + process.pid;
const send = (value) => process.stdout.write(JSON.stringify(value) + "\\n");
const turns = [];
let calls = [], index = 0;
function next() {
  const turnId = turns.at(-1).id;
  if (index < calls.length) {
    const { name, tool, arguments: input } = calls[index];
    return send({ id: "call:" + name, method: "item/tool/call", params: { threadId, turnId, callId: name, tool, arguments: input } });
  }
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "final-" + turnId, type: "agentMessage", text: ${JSON.stringify(FINAL)} } } });
  turns.at(-1).status = "completed";
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
}
createInterface({ input: process.stdin }).on("line", (line) => {
  const { id, method, params = {}, result, error } = JSON.parse(line);
  if (!method) {
    if (!String(id).startsWith("call:")) return;
    appendFileSync(dir + "/answers.log", JSON.stringify({ name: String(id).slice(5), answer: result ?? error }) + "\\n");
    index += 1;
    return next();
  }
  if (id === undefined) return;
  if (method === "initialize") return send({ id, result: { user: { sessionId: "made-up" } } });
  if (["thread/start", "thread/resume", "thread/read"].includes(method)) {
    return send({ id, result: { model: "test-model", modelProvider: "made-up", thread: { id: threadId, sessionId: "made-up", status: { type: "idle" }, turns } } });
  }
  if (method === "thread/turns/list") return send({ id, result: { data: turns.map(turn => ({ ...turn, items: [], itemsView: "notLoaded" })), nextCursor: null } });
  if (method !== "turn/start") return send({ id, error: { code: -32601, message: "not in this model" } });
  const text = JSON.stringify(params.input);
  appendFileSync(dir + "/turns.log", text + "\\n");
  const turn = { id: "turn-" + process.pid + "-" + turns.length, status: "inProgress" };
  turns.push(turn);
  send({ id, result: { turn } });
  send({ method: "turn/started", params: { threadId, turn } });
  if (text.includes("Send the report") && existsSync(dir + "/calls.json")) {
    renameSync(dir + "/calls.json", dir + "/calls.taken");
    calls = JSON.parse(readFileSync(dir + "/calls.taken", "utf8"));
    index = 0;
  }
  next();
});
`;

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const found = await check().catch(() => null);
    if (found) return found;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 200));
  }
}

const gone = (name: string) => `cat: ${name}.md: No such file or directory`;
const besides = (name: string) => `The file is missing on my side.\n\n${gone(name)}`;

describe.skipIf(!runnerd)("a text that is only a shell error", () => {
  let work: string, base: string, companyId: string;
  let child: ChildProcess | undefined, exited: Promise<void>;
  let own: Json, other: Json, answers: Record<string, string>, bodies: string[], runs: Json[];
  let explained: Json, trailing: Json, beforeTrailing: Json, channelled: Json;
  let quoted: Json;
  const rejected: Record<string, { id: string; before: Json }> = {};
  const quote = (name: string) => `note: The file is missing.\\n${gone(name)}`;
  const explanation = "Note: The report is missing.";

  async function api(method: string, url: string, body?: unknown): Promise<any> {
    const response = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    if (!response.ok) throw new Error(`${method} ${url}: ${response.status} ${text.slice(0, 200)}`);
    return text ? JSON.parse(text) : null;
  }
  const lines = (name: string) => existsSync(path.join(work, name)) ? readFileSync(path.join(work, name), "utf8").trim().split("\n") : [];
  const settled = (id: string) => until(`the runs of ${id} to end`, async () => {
    const found = await api("GET", `/issues/${id}/runs`) as Json[];
    return found.length > 0 && found.every(run => !["queued", "running"].includes(run.status)) && found;
  });
  const comments = async (id: string) => (await api("GET", `/issues/${id}/comments`) as Json[]).map(comment => comment.body as string);
  const apiAnswer = (name: string) => {
    const answer = JSON.parse(answers[name]);
    return JSON.parse(answer.contentItems[0].text).result;
  };
  const readerState = async (id: string) => {
    const { priority, description, kvLabels } = await api("GET", `/issues/${id}`);
    return {
      priority, description, kvLabels,
      comments: await comments(id),
      runs: (await api("GET", `/issues/${id}/runs`) as Json[]).map(({ runId, status }) => ({ runId, status })),
      activity: (await api("GET", `/issues/${id}/activity`) as Json[]).map(entry => entry.id).sort(),
    };
  };
  const agent = async (name: string) => {
    const { id } = await api("POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    await until(`setup of ${name}`, async () => !["paused", "pending_approval"].includes((await api("GET", `/agents/${id}`)).status), 300_000);
    return id as string;
  };

  beforeAll(async () => {
    work = mkdtempSync(path.join(os.tmpdir(), "shell-error-text-"));
    const command = path.join(work, "codex"), home = path.join(work, "home"), tmp = path.join(work, "tmp"), log = path.join(work, "server.log");
    mkdirSync(tmp);
    writeFileSync(command, model(work));
    chmodSync(command, 0o755);
    const probe = createServer();
    await new Promise<void>(resolve => probe.listen(0, "127.0.0.1", resolve));
    const port = (probe.address() as AddressInfo).port;
    await new Promise<void>(resolve => probe.close(() => resolve()));
    base = `http://127.0.0.1:${port}`;
    const secret = () => randomBytes(24).toString("hex");
    child = spawn(process.execPath, ["cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"], {
      cwd: repoRoot, detached: true, stdio: ["ignore", openSync(log, "a"), openSync(log, "a")],
      env: { ...process.env, NODE_ENV: "test", TMPDIR: tmp, PORT: String(port), PAPERCLIP_E2E_PORT: String(port), PAPERCLIP_HOME: home,
        PAPERCLIP_INSTANCE_ID: "shell-error-text", PAPERCLIP_CONFIG: path.join(home, "instances/shell-error-text/config.json"), PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base, PAPERCLIP_TELEMETRY_DISABLED: "1",
        PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
        PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(work, "codex-home"), OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: runnerd,
        NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` },
    });
    exited = new Promise<void>(resolve => child!.once("exit", () => resolve()));
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    const writer = await agent("Writer"), reader = await agent("Reader");

    const readerTask = async (title: string) => {
      const task = await api("POST", `/companies/${companyId}/issues`, { title, status: "todo", priority: "low", assigneeAgentId: reader });
      await settled(task.id);
      return task;
    };
    trailing = await readerTask("Check the attachment");
    // The run can finish before its last answer appears in the comments.
    await until("the reader's initial answer", async () => (await comments(trailing.id)).includes(FINAL));
    other = await readerTask("Read the report");
    explained = await readerTask("Read the explanation");
    beforeTrailing = await readerState(trailing.id);
    quoted = await api("POST", `/companies/${companyId}/issues`, { title: "Quoted errors", status: "backlog" });
    const file = await readerTask("Check the file ending in a newline");
    await until("the file reader's initial answer", async () => (await comments(file.id)).includes(FINAL));
    rejected["trailing-file"] = { id: file.id, before: await readerState(file.id) };
    for (const name of ["ordinary", "headless", "summary"]) {
      const { id } = await api("POST", `/companies/${companyId}/issues`, {
        title: `Edit via ${name} PATCH`, description: "Read the report first.", priority: "low", status: "backlog",
      });
      rejected[name] = { id, before: await readerState(id) };
    }
    await api("POST", `/companies/${companyId}/channels`, { path: "build" });
    channelled = await api("POST", `/companies/${companyId}/issues`, { title: "In a channel", status: "backlog", channel: "build" });
    expect(channelled.channelId).toBeTruthy();
    own = await api("POST", `/companies/${companyId}/issues`, { title: "Send the report", status: "backlog", assigneeAgentId: writer });
    const comment = { operationId: "POST /api/issues/{id}/comments", pathParams: { id: other.id } };
    const change = (id: string) => ({ operationId: "PATCH /api/issues/{id}", pathParams: { id } });
    const create = { operationId: "POST /api/companies/{companyId}/issues", pathParams: { companyId } };
    const calls = [
      { name: "report", tool: "report_progress", arguments: { body: gone("report"), idempotencyKey: "report" } },
      { name: "tool", tool: "comment_on_task", arguments: { taskId: other.id, body: `\n${gone("tool")}\n`, resume: true } },
      { name: "route", tool: "call_api", arguments: { ...comment, body: { body: "bash: line 1: ./report.sh: Permission denied", resume: true } } },
      // Without a field such as resume, a comment on a task in a channel takes a route of its own. So does a retry key or `text`.
      { name: "channel-tool", tool: "comment_on_task", arguments: { taskId: channelled.id, body: gone("channel-tool") } },
      { name: "keyed-route", tool: "call_api", arguments: { ...comment, body: { body: gone("keyed-route"), idempotencyKey: "keyed" } } },
      { name: "text-route", tool: "call_api", arguments: { ...comment, body: { text: `${gone("text-route")}\\n` } } },
      { name: "change", tool: "call_api", arguments: { ...change(other.id), body: { comment: gone("change"), priority: "high" } } },
      { name: "explained", tool: "call_api", arguments: { ...change(explained.id),
        body: { comment: `${explanation}\\n${gone("explained")}`, priority: "high", resume: true } } },
      { name: "trailing", tool: "call_api", arguments: { ...change(trailing.id),
        body: { comment: `${gone("trailing")}\\n`, priority: "high", resume: true } } },
      { name: "trailing-file", tool: "call_api", arguments: { ...change(rejected["trailing-file"].id),
        body: { comment: `${gone("trailing-file")}\\n\n`, priority: "high", resume: true } } },
      { name: "summary", tool: "call_api", arguments: { ...change(rejected.summary.id), body: { summary: gone("summary"), priority: "high" } } },
      { name: "quote", tool: "call_api", arguments: { ...change(quoted.id), body: { comment: quote("quote") } } },
      { name: "quote-file", tool: "call_api", arguments: { ...change(quoted.id), body: { comment: `${quote("quote-file")}\n` } } },
      { name: "ordinary", tool: "call_api", arguments: { ...change(rejected.ordinary.id),
        body: { description: gone("ordinary"), priority: "high", comment: "I changed the instructions." } } },
      { name: "headless", tool: "call_api", arguments: { ...change(rejected.headless.id),
        body: { description: gone("headless"), priority: "high", labels: { stage: "ready" } } } },
      { name: "task", tool: "create_task", arguments: { title: "Refused by the tool", description: gone("task"), status: "backlog", idempotencyKey: "task" } },
      { name: "task-route", tool: "call_api", arguments: { ...create, body: { title: "Refused by the route", description: gone("task-route"), status: "backlog" } } },
      { name: "child-route", tool: "call_api", arguments: { operationId: "POST /api/issues/{id}/children", pathParams: { id: own.id },
        body: { title: "Refused as a child", description: gone("child-route"), status: "backlog" } } },
      { name: "document", tool: "write_document", arguments: { key: "refused", title: "Refused", body: gone("document"), baseRevisionId: null, idempotencyKey: "document" } },
      { name: "document-route", tool: "write_task_document", arguments: { taskId: own.id, key: "refused-route", title: "Refused", body: gone("document-route"), baseRevisionId: null } },
      // The same retry key, now with a sentence of the agent's own.
      { name: "report-again", tool: "report_progress", arguments: { body: besides("report"), idempotencyKey: "report" } },
      { name: "one-line", tool: "report_progress", arguments: { body: `I got this: ${gone("one-line")}`, idempotencyKey: "one-line" } },
      { name: "written-break", tool: "report_progress", arguments: { body: `note: The file is missing.\\n${gone("written-break")}`, idempotencyKey: "written-break" } },
      { name: "sentence", tool: "report_progress", arguments: { body: "Blocked: the server answers: Permission denied", idempotencyKey: "sentence" } },
      { name: "channel-again", tool: "comment_on_task", arguments: { taskId: channelled.id, body: besides("channel-again") } },
      { name: "keyed-again", tool: "call_api", arguments: { ...comment, body: { body: besides("keyed-again"), idempotencyKey: "keyed" } } },
      { name: "tool-again", tool: "comment_on_task", arguments: { taskId: other.id, body: besides("tool-again"), resume: true } },
    ];
    writeFileSync(path.join(work, "calls.json"), JSON.stringify(calls));
    await api("PATCH", `/issues/${own.id}`, { status: "todo" });
    await until("the last answer", async () => lines("answers.log").length === calls.length);
    runs = await settled(own.id);
    // The reader's task is done, and each comment asks to resume it. The one that is saved starts the reader. A refused one
    // before it would be in that turn or an earlier one.
    await until("the reader's turn", async () => lines("turns.log").some(turn => turn.includes("tool-again.md")));
    answers = Object.fromEntries(lines("answers.log").map(line => JSON.parse(line)).map(({ name, answer }) => [name, JSON.stringify(answer)]));
    bodies = [...await comments(own.id), ...await comments(other.id), ...await comments(channelled.id)];
  }, 900_000);

  afterAll(async () => {
    if (child?.pid && child.exitCode === null && child.signalCode === null) {
      process.kill(-child.pid, "SIGTERM");
      await exited;
    }
    if (process.env.KEEP === "1") return;
    execFileSync("chmod", ["-R", "u+rwX", work]);
    rmSync(work, { recursive: true, force: true });
  }, 120_000);

  it.each(["report", "tool", "route", "channel-tool", "keyed-route", "text-route", "change", "task", "task-route", "child-route", "document", "document-route"])("is refused, and the run is told: %s", (name) => {
    expect(answers[name]).toContain("Nothing was saved. This text is only a shell error");
  });

  it("is not saved, changes nothing and wakes nobody", async () => {
    expect.soft(bodies.filter(body => /^\s*(cat|bash): /.test(body) && body !== FINAL)).toEqual([]);
    expect.soft((await api("GET", `/issues/${other.id}`)).priority).toBe("low");
    expect.soft((await api("GET", `/companies/${companyId}/issues`) as Json[]).map(issue => issue.title).filter(title => title.startsWith("Refused"))).toEqual([]);
    expect.soft((await api("GET", `/issues/${own.id}/documents`) as Json[]).map(document => document.key)).toEqual([]);
    expect.soft(lines("turns.log").filter(turn => /cat: (tool|change)\.md|report\.sh/.test(turn))).toEqual([]);
  });

  it("saves an explanation separated by an escaped newline and wakes the reader", async () => {
    expect.soft(apiAnswer("explained").status).toBe(200);
    expect.soft(await comments(explained.id)).toContain(`${explanation}\n${gone("explained")}`);
    expect.soft((await api("GET", `/issues/${explained.id}`)).priority).toBe("high");
    await settled(explained.id);
    expect(lines("turns.log").some(turn => turn.includes("explained.md"))).toBe(true);
  });

  it("refuses a shell error with a trailing escaped newline without changing the task or waking the reader", async () => {
    const result = apiAnswer("trailing");
    expect.soft(result.status).toBe(422);
    expect.soft(result.data.code).toBe("text_is_shell_error");
    expect.soft(await readerState(trailing.id)).toEqual(beforeTrailing);
    expect(lines("turns.log").some(turn => turn.includes("trailing.md"))).toBe(false);
  });

  it.each(["trailing-file", "summary"])("refuses %s before changing priority or waking the reader", async name => {
    expect.soft(apiAnswer(name)).toMatchObject({ status: 422, data: { code: "text_is_shell_error" } });
    expect(await readerState(rejected[name].id)).toEqual(rejected[name].before);
  });

  it.each(["quote", "quote-file"])("accepts an explanation before an escaped line break: %s", async name => {
    expect(apiAnswer(name).status).toBe(200);
    const saved = (await comments(quoted.id)).find(body => body.includes(gone(name)));
    expect(saved?.replace("\\n", "\n").trim()).toBe(quote(name).replace("\\n", "\n"));
  });

  it.each(["ordinary", "headless"])("rejects the whole %s PATCH when an agent replaces a description with an error", async name => {
    expect.soft(apiAnswer(name)).toMatchObject({ status: 422, data: { code: "text_is_shell_error" } });
    expect(await readerState(rejected[name].id)).toEqual(rejected[name].before);
  });

  it("goes through with a sentence beside it", () => {
    expect(bodies).toEqual(expect.arrayContaining([besides("report"), `I got this: ${gone("one-line")}`, besides("tool-again"),
      `note: The file is missing.\\n${gone("written-break")}`, "Blocked: the server answers: Permission denied", besides("channel-again"), besides("keyed-again")]));
  });

  it("does not keep a run from ending when it is the run's last answer", () => {
    expect(runs.map(run => run.status)).toEqual(["succeeded"]);
  });

  it.each(["ordinary", "headless"])("allows a person to replace the description via %s PATCH", async name => {
    const { id } = await api("POST", `/companies/${companyId}/issues`, { title: `Person editing via ${name} PATCH`, description: "First draft", status: "backlog" });
    const description = gone("person-edit");
    const labels = name === "headless" ? { labels: { stage: "ready" } } : {};
    await api("PATCH", `/issues/${id}`, { description, comment: gone("person-comment"), ...labels });
    const saved = await api("GET", `/issues/${id}`);
    expect(saved.description).toBe(description);
    if (name === "headless") expect(saved.kvLabels.stage).toBe("ready");
    expect(await comments(id)).toEqual(name === "headless" ? [] : [gone("person-comment")]);
  });

  it("goes through from a person", async () => {
    await api("POST", `/issues/${other.id}/comments`, { body: gone("person") });
    await api("PATCH", `/issues/${other.id}`, { comment: gone("person-change") });
    await api("POST", `/issues/${other.id}/comments`, { body: gone("person-keyed"), idempotencyKey: "person" });
    expect(await comments(other.id)).toEqual(expect.arrayContaining([gone("person"), gone("person-change"), gone("person-keyed")]));
    expect(await api("POST", `/companies/${companyId}/issues`, { title: "By a person", description: gone("person-task"), status: "backlog" })).toMatchObject({ description: gone("person-task") });
  });
});
