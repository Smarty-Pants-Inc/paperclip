import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes, randomUUID } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";

// Fork. The real server as its own process, with its own disposable database and the real Runner, driven through its HTTP
// routes. Only the AI provider's program is a stand-in: the repository's deterministic Codex fixture.
// A person points an agent at an instruction file that is not there and gives it a task. The task starts once, one notice
// says why, and neither recovery nor Retry starts it again before the file is back.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const target = path.join(repoRoot, "packages/paperclip-runner/runner/target");
const binary = (name: string) => ["release", "debug"].map(build => path.join(target, build, name)).find(file => existsSync(file));
const runnerd = process.env.PAPERCLIP_RUNNER_BINARY ?? binary("paperclip-runnerd"), fakeCodex = binary("fake-codex-app-server");
type Json = Record<string, any>;
const whereToRestore = "The agent's Instructions page names the file. Restore it there or, if the agent's instructions are in a folder outside Paperclip, in that folder. Then press Retry.";

/** The provider's command: the fixture with a state file for each working directory. */
const provider = (dir: string) => `#!${process.execPath}
const { spawn } = require("node:child_process");
const state = require("node:crypto").createHash("sha256").update(process.cwd()).digest("hex").slice(0, 16);
const child = spawn(${JSON.stringify(fakeCodex)}, ["--state-file", ${JSON.stringify(dir)} + "/state-" + state + ".json", "--durable-turn-ids",
  ...process.argv.slice(2)], { stdio: "inherit" });
child.on("exit", (code) => process.exit(code ?? 0));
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

describe.skipIf(!runnerd || !fakeCodex)("an agent whose instruction file is missing, on a real server process", () => {
  let work: string, base: string, companyId: string;
  let child: ChildProcess | undefined, exited: Promise<void>;

  async function call(method: string, url: string, body?: unknown): Promise<{ status: number; body: any }> {
    const response = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    return { status: response.status, body: text ? JSON.parse(text) : null };
  }
  async function api(method: string, url: string, body?: unknown): Promise<any> {
    const reply = await call(method, url, body);
    if (reply.status >= 300) throw new Error(`${method} ${url}: ${reply.status} ${JSON.stringify(reply.body).slice(0, 200)}`);
    return reply.body;
  }

  /** A new agent with the AGENTS.md that every new agent gets. */
  async function newAgent(name: string): Promise<Json> {
    const { id } = await api("POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
    return await until(`${name}'s setup`, async () => {
      const agent = await api("GET", `/agents/${id}`);
      return !["paused", "pending_approval"].includes(agent.status) && agent;
    }, 300_000);
  }
  const give = (agentId: string, title: string) => api("POST", `/companies/${companyId}/issues`, { title, status: "todo", assigneeAgentId: agentId });
  const runsOf = async (agentId: string): Promise<Json[]> => ((await api("GET", `/companies/${companyId}/heartbeat-runs?agentId=${agentId}`)) as Json[])
    .sort((a, b) => a.createdAt.localeCompare(b.createdAt));

  beforeAll(async () => {
    work = mkdtempSync(path.join(os.tmpdir(), "missing-instruction-entry-"));
    const command = path.join(work, "codex"), home = path.join(work, "home"), tmp = path.join(work, "tmp"), log = path.join(work, "server.log");
    mkdirSync(tmp);
    writeFileSync(command, provider(work));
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
        PAPERCLIP_INSTANCE_ID: "missing-entry", PAPERCLIP_CONFIG: path.join(home, "instances/missing-entry/config.json"), PAPERCLIP_E2E_BUILD_UI: "0",
        SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base, PAPERCLIP_TELEMETRY_DISABLED: "1",
        PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
        PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(work, "codex-home"), OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: runnerd,
        NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` },
    });
    exited = new Promise<void>(resolve => child!.once("exit", () => resolve()));
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
  }, 330_000);

  afterAll(async () => {
    if (child?.pid && child.exitCode === null && child.signalCode === null) {
      process.kill(-child.pid, "SIGTERM");
      await exited;
    }
    execFileSync("chmod", ["-R", "u+rwX", work]);
    rmSync(work, { recursive: true, force: true });
  }, 120_000);

  it.each([
    { where: "its own folder", external: false },
    { where: "an external folder", external: true },
  ])("gets its task started once, and again only when the file is back ($where)", async ({ external }) => {
    const agent = await newAgent(external ? "Scout" : "Relay");
    const folder = external ? path.join(work, "guides") : agent.adapterConfig.instructionsRootPath as string;
    if (external) {
      mkdirSync(folder);
      writeFileSync(path.join(folder, "NOTES.md"), "Another file.\n");
    }
    await api("PATCH", `/agents/${agent.id}/instructions-path`, { path: path.join(folder, "GUIDE.md") });
    const task = await give(agent.id, "Write the report");
    const card = async () => (await api("GET", `/issues/${task.id}`)).activeRecoveryAction as Json | null;

    // Either the card for the person, or a second start: whichever the server comes to first.
    await until("the server to settle the failed start", async () => {
      const runs = await runsOf(agent.id);
      return runs.length > 1 || (runs[0]?.status === "failed" && await card());
    });
    // Another agent's whole task, from its start to its end, gives recovery the time to act.
    const other = await newAgent(external ? "Second helper" : "Helper");
    await give(other.id, "Read the notes");
    await until("another agent's task to run", async () => (await runsOf(other.id)).some(run => run.status === "succeeded"));

    const [failed, ...again] = await runsOf(agent.id);
    expect(again.map(run => run.contextSnapshot?.wakeReason)).toEqual([]);
    expect(failed).toMatchObject({ status: "failed", errorCode: "configuration_incomplete", error: "Configured instruction entry is missing" });
    expect(await card()).toMatchObject({ cause: "configuration_incomplete", ownerType: "board",
      nextAction: whereToRestore });
    expect(((await api("GET", `/issues/${task.id}/comments`)) as Json[]).map(comment => comment.body))
      .toEqual(["The agent did not start because its instruction file is missing."]);
    expect(await api("GET", `/agents/${agent.id}/instructions-bundle`)).toMatchObject({ entryFile: "GUIDE.md" });

    // Neither Retry starts the same failure again. A longer time limit repairs nothing, and neither does an empty folder.
    const pressRetry = () => call("POST", `/issues/${task.id}/retry`, { idempotencyKey: randomUUID(), observedRunId: failed!.id });
    const restoreCard = async () => call("POST", `/issues/${task.id}/recovery-actions/resolve`,
      { actionId: (await card())!.id, outcome: "restored", sourceIssueStatus: "todo" });
    const changes: Array<() => unknown> = [() => undefined,
      () => api("PATCH", `/agents/${agent.id}`, { adapterConfig: { timeoutSec: 900 } }),
      ...(external ? [() => rmSync(path.join(folder, "NOTES.md")), () => rmSync(folder, { recursive: true })] : [])];
    for (const change of changes) {
      await change();
      for (const press of [pressRetry, restoreCard]) {
        expect(await press()).toMatchObject({ status: 409, body: { details: { code: "instruction_entry_missing" },
          error: `The agent's instruction file is still missing. ${whereToRestore}` } });
      }
      expect(await runsOf(agent.id)).toHaveLength(1);
    }

    if (external) {
      mkdirSync(folder);
      writeFileSync(path.join(folder, "GUIDE.md"), "Read this first.\n");
    } else await api("PUT", `/agents/${agent.id}/instructions-bundle/file`, { path: "GUIDE.md", content: "Read this first.\n", baseRevisionId: null });
    const restored = await (external ? pressRetry() : restoreCard());
    expect(restored.status, JSON.stringify(restored.body)).toBe(external ? 202 : 200);
    await until("the task to run with its file", async () => (await runsOf(agent.id)).some(run => run.status === "succeeded"));
    expect((await runsOf(agent.id)).map(run => run.status)).toEqual(["failed", "succeeded"]);
    expect(await card()).toBeNull();
  }, 600_000);
});
