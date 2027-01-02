// Fork. Each run on a managed AI connection registers the connection's web address beside its key. So a question card whose
// choice id is a word of the address's host name was hidden from agents, its answer was not sent, and the person was asked to
// send it again. An id that is only a piece of that host name now passes, if the address is an address and nowhere a secret: the
// run says where it registers the value. The address itself stays masked in text.
// Black box. The real server runs as its own process on a real database, and everything goes over HTTP: a person makes the
// connections, the secrets, the agents and the tasks; each task's first run asks one question and ends; the person answers; the
// server starts the next run. That run writes down what it was given and which cards it can list.
// Stand-ins stand only for what is outside the product: the `claude` command, Pi behind the real Runner, the sandbox's provider, its
// object storage, and an outside secrets store. No model is called, and all values are made up.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer as createHttpServer } from "node:http";
import net from "node:net";
import os from "node:os";
import path from "node:path";
import { sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { createDb } from "@paperclipai/db";
import { sha256DirectoryTree } from "../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../services/native-runtime/remote-provider-pack-verification.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../vendor/paperclip-runner/index.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { writeLoopbackSandboxPlugin } from "./helpers/loopback-sandbox-plugin.js";
import { createMaintenanceS3Boundary } from "./helpers/maintenance/s3-boundary.js";

const WORD = "harborlight";
const HOST = `gateway.${WORD}.example`;
const IN_PATH = "lanterndesk";
const ADDRESS = `https://${HOST}/${IN_PATH}/api`;
const OTHER_ADDRESS = "https://gateway.cornerlamp.example/api";
const KEY = "mnbvcxzlkjhgfdsapoiumnbvcxzl";
const runnerBuilt = existsSync(defaultCapabilityRunnerdBinary());
const nativeIt = runnerBuilt ? it : it.skip;
const CASE_MS = 240_000;

async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 120_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 250));
  }
}

/** What both agents do with a task. `call` makes one request of the run to the server. The first run of a task makes the requests in
 * <task>.asks.json, the question last. The next one writes down what it was given. */
const AGENT = (dir: string) => `
const fs = require("node:fs");
const file = (task, name) => ${JSON.stringify(dir)} + "/" + task + "." + name + ".json";
const save = (task, name, value) => { fs.writeFileSync(file(task, name) + ".part", JSON.stringify(value)); fs.renameSync(file(task, name) + ".part", file(task, name)); };
async function work(task, given, address, call) {
  if (!fs.existsSync(file(task, "asked"))) {
    let last;
    for (const [operation, pathParams, body] of JSON.parse(fs.readFileSync(file(task, "asks"), "utf8"))) last = await call(operation, pathParams, body);
    save(task, "asked", { id: last.id, address });
    return "asked";
  }
  save(task, "next", { given, address, cards: await call("GET /api/issues/{id}/interactions", { id: task }) });
  return "read";
}
`;

/** The `claude` command. Without a task (the server's own check of the command) it only says hello. */
const CLAUDE = (dir: string) => `#!${process.execPath}
${AGENT(dir)}
const { PAPERCLIP_TASK_ID: task, PAPERCLIP_RUN_ID: runId, PAPERCLIP_API_KEY: token, PAPERCLIP_WAKE_PAYLOAD_JSON: wake, ANTHROPIC_BASE_URL: address } = process.env;
if (process.argv.includes("--version")) { console.log("99.0.0 (Claude Code)"); process.exit(0); }
(async () => {
  let prompt = "";
  for await (const chunk of process.stdin) prompt += chunk;
  const call = async (operation, pathParams, body) => {
    const [method, route] = operation.split(" ");
    const res = await fetch(fs.readFileSync(${JSON.stringify(path.join(dir, "base"))}, "utf8") + route.replace("{id}", pathParams?.id), { method,
      headers: { "content-type": "application/json", authorization: "Bearer " + token, "x-paperclip-run-id": runId }, body: body && JSON.stringify(body) });
    if (!res.ok) throw new Error(res.status + " " + await res.text());
    return res.json();
  };
  if (task && await work(task, prompt + "\\n" + (wake || ""), address, call) === "read") await call("PATCH /api/issues/{id}", { id: task }, { status: "done" });
  const session = { session_id: "00000000-0000-4000-8000-000000000001" };
  console.log(JSON.stringify({ type: "system", subtype: "init", model: "stand-in", ...session }));
  console.log(JSON.stringify({ type: "result", subtype: "success", is_error: false, result: "hello", total_cost_usd: 0, usage: { input_tokens: 1, output_tokens: 1 }, ...session }));
})().catch(error => { fs.appendFileSync(${JSON.stringify(path.join(dir, "stand-in.log"))}, error.stack + "\\n"); process.exit(1); });
`;

/** Pi, as the Runner's driver starts it. It asks and reads through the run's own Paperclip tools. In the server's own check it only says hello. */
const PI = (dir: string) => `
${AGENT(dir)}
const { randomUUID } = require("node:crypto");
const log = text => fs.appendFileSync(${JSON.stringify(path.join(dir, "stand-in.log"))}, text + "\\n");
const send = frame => process.stdout.write(JSON.stringify(frame) + "\\n");
let threadId, turnId = null, last = null;
const pending = new Map();
const tool = (name, args) => new Promise(resolve => {
  const id = "tool-" + randomUUID();
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
const call = async (operationId, pathParams, body) => {
  const answer = await tool("call_api", { operationId, ...(pathParams ? { pathParams } : {}), ...(body ? { body } : {}) });
  const text = answer.contentItems.map(item => item.text).join("");
  const { result } = JSON.parse(text);
  if (!result?.ok) throw new Error(operationId + ": " + text);
  return result.data;
};
async function turn(text) {
  const task = fs.readdirSync(${JSON.stringify(dir)}).filter(name => name.endsWith(".asks.json")).map(name => name.slice(0, 36)).find(id => text.includes(id));
  const say = text => send({ method: "item/completed", params: { threadId, turnId, item: { id: randomUUID(), type: "agentMessage", text } } });
  if (!task) return say("hello");
  if (await work(task, text, process.env.PAPERCLIP_AI_PROVIDER_URL, call) === "asked") return say("The question is asked.");
  const [, contractRevision, criterionId] = /"completionContract":\\{"revision":"([^"]+)".*?"criteria":\\[\\{"id":"([^"]+)"/s.exec(text);
  const answer = await tool("paperclip_finish", { schema: "paperclip.run_result.v1", summary: "The answer is read.", reportedWorkDisposition: "done", evidence: [],
    verification: [], artifacts: [], attentionRequests: [], completionClaim: { contractRevision, objectiveSatisfied: true, remainingWork: [], criteria: [{ criterionId, status: "satisfied", evidenceRefs: [] }] } });
  if (!answer.success) log("finish: " + JSON.stringify(answer));
}
require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params, result, error } = JSON.parse(line);
  if (!method) { pending.get(id)?.(result ?? { success: false, contentItems: [{ text: JSON.stringify(error) }] }); pending.delete(id); }
  else if (method === "initialize") send({ id, result: { user: { sessionId: "stand-in" }, serverInfo: { name: "stand-in", version: "1" } } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = params.threadId ?? randomUUID();
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params.cwd }, model: params.model, modelProvider: "stand-in" } });
  } else if (method === "thread/read") send({ id, result: { thread: { id: threadId, sessionId: threadId, turns: [last, turnId && { id: turnId, status: "inProgress" }].filter(Boolean) } } });
  else if (method === "turn/start") {
    turnId = randomUUID();
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    // Answer after the Runner has the turn/start response, as Pi does.
    setImmediate(() => turn(params.input.map(part => part.text ?? "").join("\\n")).catch(error => log(error.stack)).then(() => {
      last = { id: turnId, status: "completed", items: [] };
      turnId = null;
      send({ method: "turn/completed", params: { threadId, turn: { id: last.id, status: "completed" } } });
    }));
  } else if (id !== undefined) send({ id, result: {} });
}).on("close", () => process.exit(0));
`;

/** A sealed provider pack that serves Pi only. Its Pi is the program above. */
function sealPiPack(root: string, program: string) {
  const sha256 = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
  const file = (name: string, text: string) => {
    mkdirSync(path.dirname(path.join(root, name)), { recursive: true });
    writeFileSync(path.join(root, name), text, { mode: 0o755 });
    return { path: name, sha256: sha256(text) };
  };
  const tree = (name: string) => ({ path: name, sha256: sha256DirectoryTree(path.join(root, name)) });
  file("dist/cli/pi-rpc-command.sh", `#!/bin/sh\nexec '${process.execPath}' '${program}'\n`);
  file("pi-resources/README.md", "No resources.\n");
  const artifacts = { nodeCommand: file("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`),
    productionLock: file("pnpm-lock.yaml", "lockfileVersion: '9.0'\n"), piProxy: file("dist/cli/pi-app-server-proxy.cjs", "// Not used.\n"),
    piExecutable: file("pi-runtime/cli.js", "// Not used.\n") };
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" }, runnerSourceRevision: "a".repeat(40),
    target: { platform: process.platform, architecture: process.arch }, distDigest: tree("dist").sha256, artifacts,
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") } };
  writeFileSync(path.join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha256(canonicalProviderPackJson(payload)) }));
  return root;
}

async function freePort(): Promise<number> {
  return await new Promise((resolve, reject) => {
    const probe = net.createServer().once("error", reject);
    probe.listen(0, "127.0.0.1", () => { const { port } = probe.address() as net.AddressInfo; probe.close(() => resolve(port)); });
  });
}

const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("a card whose choice id is a piece of an AI connection's address", () => {
  let dir = "", base = "", companyId = "", environmentId = "";
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>> | undefined, db: ReturnType<typeof createDb> | undefined, server: ChildProcess | undefined;
  const storage = createMaintenanceS3Boundary();
  /** A secrets store outside Paperclip, which only has a reference to it. It answers every read with the address. */
  const outsideStore = createHttpServer((_req, res) => { res.end(JSON.stringify({ ARN: "outside", Name: "outside", VersionId: "1", SecretString: ADDRESS })); });

  async function person<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const res = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json" }, body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await res.text();
    if (!res.ok) throw new Error(`${method} ${url} -> ${res.status} ${text.slice(0, 400)}`);
    return (text ? JSON.parse(text) : null) as T;
  }

  beforeAll(async () => {
    dir = mkdtempSync(path.join(os.tmpdir(), "ai-address-"));
    for (const name of ["bin", "home", "work"]) mkdirSync(path.join(dir, name));
    writeFileSync(path.join(dir, "bin", "claude"), CLAUDE(dir), { mode: 0o755 });
    writeFileSync(path.join(dir, "pi.cjs"), PI(dir));
    database = await startEmbeddedPostgresTestDatabase("ai-address-");
    db = createDb(database.connectionString);
    for (const outside of [storage.server, outsideStore]) await new Promise<void>(resolve => outside.listen(0, "127.0.0.1", resolve));
    const portOf = (outside: net.Server) => (outside.address() as net.AddressInfo).port;
    const port = await freePort(), runnerPort = await freePort(), log = openSync(path.join(dir, "server.log"), "a"), root = path.resolve(import.meta.dirname, "../..");
    base = `http://127.0.0.1:${port}`;
    writeFileSync(path.join(dir, "base"), base);
    // The Runner of the sandbox, on a port that is free here.
    const native: Record<string, string> = runnerBuilt ? {
      NODE_EXTRA_CA_CERTS: await writeLoopbackSandboxPlugin(path.join(dir, "plugin"), path.join(dir, "boxes"), runnerPort),
      PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: path.join(dir, "runnerd"), PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: sealPiPack(path.join(dir, "pack"), path.join(dir, "pi.cjs")),
    } : {};
    if (runnerBuilt) execFileSync("cc", ["-x", "c", "-o", path.join(dir, "runnerd"), "-"], { input: `#include <string.h>\n#include <unistd.h>
      int main(int argc, char **argv) {
        for (int i = 1; i + 1 < argc; i++) if (strcmp(argv[i], "--listen-port") == 0) argv[i + 1] = "${runnerPort}";
        execv(${JSON.stringify(defaultCapabilityRunnerdBinary())}, argv);
        return 127;
      }` });
    server = spawn(process.execPath, [path.join(root, "node_modules/tsx/dist/cli.mjs"), "src/index.ts"], { cwd: root, detached: true, stdio: ["ignore", log, log],
      env: { PATH: `${path.join(dir, "bin")}:${process.env.PATH}`, HOME: path.join(dir, "home"), TMPDIR: process.env.TMPDIR, PORT: String(port), HOST: "127.0.0.1", NODE_ENV: "test",
        DATABASE_URL: database.connectionString, PAPERCLIP_HOME: path.join(dir, "home"), PAPERCLIP_PUBLIC_URL: base, PAPERCLIP_AGENT_JWT_SECRET: randomBytes(32).toString("hex"),
        PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomBytes(32).toString("hex"), PAPERCLIP_DECISION_SIGNING_SECRET: randomBytes(32).toString("hex"), BETTER_AUTH_SECRET: randomUUID(),
        PAPERCLIP_TELEMETRY_DISABLED: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_MIGRATION_PROMPT: "never",
        PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1", PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
        PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${portOf(storage.server)}`, PAPERCLIP_SECRETS_AWS_ENDPOINT: `http://127.0.0.1:${portOf(outsideStore)}`,
        AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: "made-up", AWS_SECRET_ACCESS_KEY: "made-up", ...native } });
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 240_000);
    companyId = (await person("POST", "/companies", { name: "Harbor" })).id;
    if (!runnerBuilt) return;
    await person("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await person("POST", "/plugins/install", { packageName: path.join(dir, "plugin"), isLocalPath: true });
    environmentId = (await person("POST", `/companies/${companyId}/environments`, { name: "Boxes", driver: "sandbox", config: { provider: "loopback" } })).id;
  }, 400_000);

  afterAll(async () => {
    if (server?.pid && server.exitCode === null) {
      const exited = new Promise(resolve => server!.once("exit", resolve));
      process.kill(-server.pid, "SIGTERM");
      await exited;
    }
    // A Runner outlives its server. Every one that is left has this folder in its command.
    if (dir) spawnSync("pkill", ["-KILL", "-f", dir]);
    for (const outside of [storage.server, outsideStore]) { outside.closeAllConnections(); outside.close(); }
    await db?.$client.end();
    await database?.cleanup();
    // The server keeps some of its folders read-only.
    if (dir) { execFileSync("chmod", ["-R", "u+w", dir]); rmSync(dir, { recursive: true, force: true }); }
  }, 60_000);

  type Connection = { connectionId: string; grantId: string };
  /** An AI connection to a gateway at this address. */
  const connect = (baseUrl: string, apiKey = KEY) => person<Connection>("POST", `/companies/${companyId}/ai-connections`, { provider: "anthropic", method: "api_key",
    name: `Gateway ${randomUUID()}`, ownership: "shared", allAgents: true, apiKey, routing: { kind: "gateway", protocol: "messages", baseUrl, auth: "bearer", models: [{ id: "stand-in" }] } });
  const binding = ({ connectionId, grantId }: Connection) => ({ runtimeConfig: { aiConnection: { provider: "anthropic", method: "api_key", mode: "shared", connectionId, grantId } } });
  const secret = async (body: object) => (await person("POST", `/companies/${companyId}/secrets`, { name: `Secret ${randomUUID()}`, ...body })).id as string;
  /** The agent's settings with these secrets. */
  const settings = (...secretIds: string[]) => ({ command: "claude", cwd: path.join(dir, "work"), model: "stand-in", engine: "cli",
    env: Object.fromEntries(secretIds.map((secretId, n) => [`OWN_SECRET_${n}`, { type: "secret_ref", secretId, version: "latest" }])) });
  async function agent(connection: Connection, runner: "claude" | "pi" = "claude", ...secretIds: string[]) {
    const { id } = await person("POST", `/companies/${companyId}/agents`, { name: `Worker ${randomUUID().slice(0, 8)}`, role: "engineer", ...binding(connection),
      ...(runner === "claude" ? { runner: "legacy", adapterType: "claude_local", adapterConfig: settings(...secretIds) }
        : { adapterType: "paperclip_runner", defaultEnvironmentId: environmentId, adapterConfig: { provider: "pi_rpc", model: "paperclip/stand-in", lifecycleMode: "per_turn", piRpcThinkingLevel: "low" } }) });
    // The server first tests the command itself, and tries again later if that fails.
    await until("the agent's setup", async () => (await person("GET", `/agents/${id}`)).lifecycleState === "ready");
    return id as string;
  }

  /** `told`: how many notices tell the person that the answer did not go to the agent. */
  const PASSES = { listed: true, given: true, withheld: false, told: 0, masked: true }, HIDDEN = { listed: false, given: false, withheld: true, told: 1, masked: true };
  /** The agent asks with choices of these ids, the person picks the first, and the agent's next run ends. `during` are requests that the
   * asking run makes before it asks, and `before` is what the person does before answering. */
  async function answered(assigneeAgentId: string, ids: string | string[], { during = [] as unknown[][], before = async (_task: string) => {}, address = ADDRESS } = {}) {
    const [optionId, ...others] = [ids].flat() as [string, ...string[]];
    const task = (await person("POST", `/companies/${companyId}/issues`, { title: `Hang it ${randomUUID()}`, status: "backlog", assigneeAgentId, workspaceSelection: { kind: "task_directory" } })).id as string;
    writeFileSync(path.join(dir, `${task}.asks.json`), JSON.stringify([...during, ["POST /api/issues/{id}/interactions", { id: task }, { kind: "ask_user_questions", continuationPolicy: "wake_assignee",
      payload: { version: 1, questions: [{ id: "which-one", prompt: `Which one should hang at ${address}?`, selectionMode: "single", required: true,
        options: [optionId, ...others, "none"].map(id => ({ id, label: "This one" })) }] } }]]));
    await person("PATCH", `/issues/${task}`, { status: "todo" });
    const ended = async <T>(name: string, count: number) => {
      const saved = await until(`what the ${name} run saves`, async () => JSON.parse(readFileSync(path.join(dir, `${task}.${name}.json`), "utf8")) as T);
      await until(`the end of the ${name} run`, async () => {
        const runs = (await person<{ id: string; status: string; contextSnapshot?: { issueId?: string } }[]>("GET", `/companies/${companyId}/heartbeat-runs?agentId=${assigneeAgentId}&limit=200`))
          .filter(run => run.contextSnapshot?.issueId === task);
        return runs.length >= count && runs.every(run => run.status === "succeeded") && (await person("GET", `/issues/${task}`)).executionRunId === null;
      });
      return saved;
    };
    const asked = await ended<{ id: string; address: string }>("asked", 1);
    await before(task);
    await person("POST", `/issues/${task}/interactions/${asked.id}/respond`, { answers: [{ questionId: "which-one", optionIds: [optionId] }] });
    const next = await ended<{ given: string; address: string; cards: { id: string }[] }>("next", 2);
    const comments = await person<{ authorType: string; presentation?: { title?: string } }[]>("GET", `/issues/${task}/comments`);
    const { address: nextAddress, ...read } = next;
    return { addresses: [asked.address, nextAddress], seen: { listed: read.cards.some(card => card.id === asked.id), given: read.given.includes(optionId), withheld: read.given.includes("An answer was withheld"),
      told: comments.filter(comment => comment.authorType === "system" && /^Answer not (sent|passed to the agent)$/.test(comment.presentation?.title ?? "")).length,
      masked: ![address, KEY].some(value => JSON.stringify([read, comments]).includes(value)) } };
  }

  describe("an address that is only an address", () => {
    let worker = "";
    beforeAll(async () => { worker = await agent(await connect(`${ADDRESS}/`)); }, CASE_MS);

    it("a word of the host name, and the whole host name: the card is listed and the answer arrives, with no notice to the person", async () => {
      // Saved with a slash at the end. The run is given the address without it.
      expect(await answered(worker, [WORD, HOST])).toEqual({ addresses: [ADDRESS, ADDRESS], seen: PASSES });
    }, CASE_MS);

    it("never-OK: a piece of the connection's key stays hidden and unsent", async () => {
      expect(await answered(worker, KEY.slice(4, 18))).toEqual({ addresses: [ADDRESS, ADDRESS], seen: HIDDEN });
    }, CASE_MS);

    it("never-OK: a piece of the address's path, or the whole address, stays hidden and unsent", async () => {
      expect((await answered(worker, IN_PATH)).seen).toEqual(HIDDEN);
      expect((await answered(worker, ADDRESS)).seen).toEqual(HIDDEN);
    }, CASE_MS);

    it("with a port and the word also in the path, only a word of the host name alone passes", async () => {
      const address = `https://gateway.${WORD}.example:8443/team-lanternroom/api`, ported = await agent(await connect(address));
      expect(await answered(ported, WORD, { address })).toEqual({ addresses: [address, address], seen: PASSES });
      expect((await answered(ported, "example:8443", { address })).seen).toEqual(HIDDEN);
      const twice = `https://gateway.${WORD}.example/team-${WORD}/api`;
      expect((await answered(await agent(await connect(twice)), WORD, { address: twice })).seen).toEqual(HIDDEN);
    }, 2 * CASE_MS);

    it("passes after the agent moved to another connection and the first one was removed", async () => {
      const first = await connect(ADDRESS), moved = await agent(first);
      const before = async () => {
        await person("PATCH", `/agents/${moved}`, binding(await connect(OTHER_ADDRESS)));
        await person("DELETE", `/tool-connections/${first.connectionId}`);
      };
      expect(await answered(moved, [WORD, "cornerlamp"], { before })).toEqual({ addresses: [ADDRESS, OTHER_ADDRESS], seen: PASSES });
    }, CASE_MS);

    nativeIt("with Pi behind the real Runner: a word of the host name arrives, a piece of the path doesn't", async () => {
      const pi = await agent(await connect(ADDRESS), "pi");
      expect(await answered(pi, WORD)).toEqual({ addresses: [ADDRESS, ADDRESS], seen: PASSES });
      expect(await answered(pi, IN_PATH)).toEqual({ addresses: [ADDRESS, ADDRESS], seen: HIDDEN });
    }, 2 * CASE_MS);
  });

  describe("never-OK: a word of an address that is a secret too stays hidden and unsent", () => {
    /** No saved secret of the company has the address as its value, as far as the server can tell. */
    const savedNowhere = async () => (await db!.execute<{ n: number }>(sql`select count(*)::int as n from company_secret_versions v join company_secrets s on s.id = v.secret_id
      where s.company_id = ${companyId} and v.value_sha256 = ${createHash("sha256").update(ADDRESS).digest("hex")}`))[0]!.n === 0;
    const both = { addresses: [ADDRESS, ADDRESS], seen: HIDDEN };

    it("the agent's own secret, which lies in an outside store", async () => {
      const store = await person("POST", `/companies/${companyId}/secret-provider-configs`, { provider: "aws_secrets_manager", displayName: "Outside", config: { region: "us-east-1" } });
      const own = await secret({ provider: "aws_secrets_manager", providerConfigId: store.id, managedMode: "external_reference", externalRef: "arn:aws:secretsmanager:us-east-1:123456789012:secret:outside" });
      expect(await answered(await agent(await connect(ADDRESS), "claude", own), WORD)).toEqual(both);
      expect(await savedNowhere()).toBe(true);
    }, CASE_MS);

    it("a secret that only an earlier run of the task had, and that was deleted since", async () => {
      const own = await secret({ value: ADDRESS }), changed = await agent(await connect(OTHER_ADDRESS), "claude", own);
      const before = async () => {
        await person("PATCH", `/agents/${changed}`, { adapterConfig: settings(), ...binding(await connect(ADDRESS)) });
        await person("DELETE", `/secrets/${own}`);
        expect(await savedNowhere()).toBe(true);
      };
      expect(await answered(changed, WORD, { before })).toEqual({ addresses: [OTHER_ADDRESS, ADDRESS], seen: HIDDEN });
    }, CASE_MS);

    it.each(["claude", ...(runnerBuilt ? ["pi" as const] : [])] as const)("a value that the run handed to a Paperclip tool as a secret (%s)", async runner => {
      const during = [["POST /api/agents/me/secret-proposals", undefined, { kind: "secret", name: `gateway/${randomUUID()}`, value: ADDRESS, justification: "The second gateway's key." }]];
      expect(await answered(await agent(await connect(ADDRESS), runner), WORD, { during })).toEqual(both);
      expect(await savedNowhere()).toBe(true);
    }, CASE_MS);

    it("a value that a run registered before the server told the two apart", async () => {
      // The run's registry as an earlier version of the server wrote it: the same entries, and nothing about where they come from.
      const before = async (task: string) => {
        const rows = await db!.execute(sql`update heartbeat_runs set context_snapshot = jsonb_set(context_snapshot, '{paperclipOutputSecretRedactions}',
          (select jsonb_agg(entry - 'aiAddress') from jsonb_array_elements(context_snapshot -> 'paperclipOutputSecretRedactions') entry))
          where company_id = ${companyId} and context_snapshot ->> 'issueId' = ${task} and context_snapshot -> 'paperclipOutputSecretRedactions' @> '[{"aiAddress": true}]' returning id`);
        expect(rows).toHaveLength(1);
      };
      expect(await answered(await agent(await connect(ADDRESS)), WORD, { before })).toEqual(both);
    }, CASE_MS);

    it("an address that carries a credential", async () => {
      const address = "https://gateway.lanternroom.example/v1?access=qwrtyplkjhgfdszxcvbn";
      expect((await answered(await agent(await connect(ADDRESS), "claude", await secret({ value: address })), "lanternroom", { address })).seen).toEqual(HIDDEN);
    }, CASE_MS);

    // The last one: from here on the company has the address saved as a secret.
    it("another connection's key, which no run of the task ever had", async () => {
      await connect(OTHER_ADDRESS, ADDRESS);
      expect(await answered(await agent(await connect(ADDRESS)), WORD)).toEqual(both);
    }, CASE_MS);
  });
});
