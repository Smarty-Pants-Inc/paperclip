import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { randomBytes } from "node:crypto";
import { chmodSync, existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer, type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";

// What the model of a native run gets at the start of its turn when a person's review comments hold a secret value that an
// earlier run of the task registered, and a limit cuts that value. The real server runs as its own process, with the real
// runner daemon. The person writes through the HTTP routes. Only the model is made up: a process that speaks Codex's
// protocol and keeps each turn's text. The value is made up at run time, and it is a company secret in the agent's environment.
const repoRoot = path.resolve(import.meta.dirname, "../../..");
const target = path.join(repoRoot, "packages/paperclip-runner/runner/target");
const binary = (name: string) => ["release", "debug"].map(build => path.join(target, build, name)).find(file => existsSync(file));
const runnerd = process.env.PAPERCLIP_RUNNER_BINARY ?? binary("paperclip-runnerd"), fakeCodex = binary("fake-codex-app-server");

const COMMENT_LIMIT = 1_200, QUOTE_LIMIT = 500;
/** The value starts with letters that no other text here holds, so the first characters of a cut value show. */
const START = "Xv9";
const value = `${START}${randomBytes(18).toString("hex")}`;
type Json = Record<string, any>;

const model = (dir: string) => `#!${process.execPath}
const { spawn } = require("node:child_process");
const { appendFileSync } = require("node:fs");
const { createInterface } = require("node:readline");
const child = spawn(${JSON.stringify(fakeCodex)}, ["--state-file", ${JSON.stringify(dir)} + "/state-" + process.pid + ".json", "--durable-turn-ids",
  ...process.argv.slice(2)], { stdio: ["pipe", "inherit", "inherit"] });
createInterface({ input: process.stdin }).on("line", (line) => {
  let frame = {}; try { frame = JSON.parse(line) ?? {}; } catch {}
  if (frame.method === "turn/start") appendFileSync(${JSON.stringify(path.join(dir, "turns.log"))}, JSON.stringify(frame.params.input) + "\\n");
  child.stdin.write(line + "\\n");
});
process.stdin.on("end", () => child.stdin.end());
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

describe.skipIf(!runnerd || !fakeCodex)("secret values in the review comments that a native run opens with", () => {
  let work: string, base: string, companyId: string, agentId: string;
  let child: ChildProcess | undefined, exited: Promise<void>;
  const openings: Record<string, string[]> = {};

  async function api(method: string, url: string, body?: unknown): Promise<any> {
    const response = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    if (!response.ok) throw new Error(`${method} ${url}: ${response.status} ${text.slice(0, 200)}`);
    return text ? JSON.parse(text) : null;
  }
  const turns = () => existsSync(path.join(work, "turns.log")) ? readFileSync(path.join(work, "turns.log"), "utf8").trim().split("\n") : [];

  /** A task whose first run registers the value. Then a person reviews its documents and comments, which starts the next run. */
  async function reviewed(title: string, workMode: string, keys: string[]) {
    const { id } = await api("POST", `/companies/${companyId}/issues`, { title, status: "todo", workMode });
    await api("PATCH", `/issues/${id}`, { assigneeAgentId: agentId });
    await until(`the first turn of ${title}`, async () => turns().some(turn => turn.includes(title)));
    await until(`the runs of ${title} to end`, async () => ((await api("GET", `/issues/${id}/runs`)) as Json[]).every(run => !["queued", "running"].includes(run.status)));
    const words = (length: number) => "a ".repeat(length).slice(0, length).replace(/ $/, "b");
    /** Seven characters of the value fit before the limit. */
    const cutAt = (limit: number, start: string) => `${start}${words(limit - 8 - start.length)} ${value} and the rest`;
    for (const key of keys) {
      const quote = cutAt(QUOTE_LIMIT, "");
      const document = await api("PUT", `/issues/${id}/documents/${key}`, { title: key, format: "markdown", body: quote });
      await api("POST", `/issues/${id}/documents/${key}/annotations`, { baseRevisionId: document.latestRevisionId, baseRevisionNumber: document.latestRevisionNumber,
        body: cutAt(COMMENT_LIMIT, `REVIEW-OF-${key} `), selector: { quote: { exact: quote, prefix: "", suffix: "" },
          position: { normalizedStart: 0, normalizedEnd: quote.length, markdownStart: 0, markdownEnd: quote.length } } });
    }
    await api("POST", `/issues/${id}/comments`, { body: `Please read my review of ${title}.` });
    openings[workMode] = await until(`the turn that opens with the review of ${title}`, async () => {
      const found = turns().filter(turn => turn.includes(title) && keys.every(key => turn.includes(`REVIEW-OF-${key}`)));
      return found.length > 0 && found;
    });
  }

  beforeAll(async () => {
    work = mkdtempSync(path.join(os.tmpdir(), "review-opening-"));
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
        PAPERCLIP_INSTANCE_ID: "review-opening", PAPERCLIP_CONFIG: path.join(home, "instances/review-opening/config.json"), PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false",
        PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base, PAPERCLIP_TELEMETRY_DISABLED: "1",
        PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
        PAPERCLIP_STOP_CODEX_COMMAND: command, CODEX_HOME: path.join(work, "codex-home"), OPENAI_API_KEY: "made-up-fixture-key", PAPERCLIP_RUNNER_BINARY: runnerd,
        NODE_OPTIONS: `${process.env.NODE_OPTIONS ?? ""} --import=${path.join(repoRoot, "tests/e2e/fixtures/composer-stop-codex-loader.mjs")}` },
    });
    exited = new Promise<void>(resolve => child!.once("exit", () => resolve()));
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    companyId = (await api("POST", "/companies", { name: "Made-up company" })).id;
    const stored = await api("POST", `/companies/${companyId}/secrets`, { name: "made-up", value });
    agentId = (await api("POST", `/companies/${companyId}/agents`, { name: "Planner", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "test-model", lifecycleMode: "per_turn", env: { MADE_UP: { type: "secret_ref", secretId: stored.id, version: "latest" } } },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })).id;
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await api("GET", `/agents/${agentId}`)).status), 300_000);
    await reviewed("Ship the work", "standard", ["plan", "notes"]);
    await reviewed("Plan the work", "planning", ["plan"]);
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

  it.each([["the wake of a task", "standard"], ["the pinned plan review of a planning task", "planning"]])("leaves no part of a value at a cut: %s", (_name, workMode) => {
    expect(openings[workMode]!.length).toBeGreaterThan(0);
    for (const opening of openings[workMode]!) expect(opening.split(START).slice(1).map(rest => START + rest.slice(0, 6))).toEqual([]);
  });
});
