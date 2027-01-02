// Fork: a server of its own process that a test can kill or stop, with a real database, its real Runner, and three outside parts that
// are scripted here: the provider's program, sandboxes that are directories of this machine, and an object store that can hold a save back.
import { execFileSync, spawn, spawnSync, type ChildProcess } from "node:child_process";
import { createHash, randomBytes, randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { createServer, type RequestListener, type ServerResponse } from "node:http";
import { connect, createServer as createNetServer, type AddressInfo } from "node:net";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { createInterface } from "node:readline";
import { createServer as createTlsServer } from "node:tls";
import { fileURLToPath } from "node:url";
import { and, asc, eq } from "drizzle-orm";
import { expect } from "vitest";
import { agents, createDb, heartbeatRuns, issueComments, issues, nativeHarnessBackups, nativeRunFinalizations } from "@paperclipai/db";
import { sha256DirectoryTree } from "../../services/native-runtime/native-session-executor.js";
import { canonicalProviderPackJson } from "../../services/native-runtime/remote-provider-pack-verification.js";
import { defaultCapabilityRunnerdBinary, PROVIDER_PACK_COMPATIBILITY } from "../../vendor/paperclip-runner/index.js";
import { startEmbeddedPostgresTestDatabase } from "./embedded-postgres.js";
import { writeLoopbackSandboxPlugin } from "./loopback-sandbox-plugin.js";
import { createMaintenanceS3Boundary } from "./maintenance/s3-boundary.js";
import { waitForCondition } from "./native-restart.js";

const serverRoot = fileURLToPath(new URL("../../..", import.meta.url));
/** Hang guards, far above a normal step. */
const STEP_MS = 150_000, READY_MS = 180_000;
export type Provider = "codex" | "pi_rpc";
type Seen = { kind: "open" | "input" | "finish"; cwd: string; method?: string; threadId: string; text?: string; before?: string[] };

// The provider: it speaks the app-server frames that the Runner's Codex and Pi drivers share. It keeps a conversation where the real one
// keeps it, in the files that the Runner saves, so an older save is an older conversation. It records what it receives.
const standIn = (root: string) => `
const { appendFileSync, existsSync, mkdirSync, readFileSync, writeFileSync } = require("node:fs");
const { createHash, randomBytes, randomUUID } = require("node:crypto");
const { dirname, join } = require("node:path");
const { createInterface } = require("node:readline");
const root = ${JSON.stringify(root)};
const record = value => appendFileSync(root + "/provider.jsonl", JSON.stringify({ ...value, cwd: process.cwd() }) + "\\n");
const send = value => process.stdout.write(JSON.stringify(value) + "\\n");
if (process.argv[2] === "--version") { console.log("codex-cli 0.999.0"); process.exit(0); }
const session = process.env.PAPERCLIP_NORMALIZED_SESSION_ID;
const kept = process.env.PAPERCLIP_PI_RUNTIME_DIR
  ? join(process.env.PAPERCLIP_PI_RUNTIME_DIR, "pi-sessions", createHash("sha256").update(session).digest("hex")) : join(process.env.CODEX_HOME, "sessions");
const file = () => join(kept, threadId + ".json");
const turns = () => existsSync(file()) ? JSON.parse(readFileSync(file(), "utf8")) : null;
const keep = value => { mkdirSync(dirname(file()), { recursive: true }); writeFileSync(file(), JSON.stringify(value)); };
let threadId = null, turnId = null;
const pending = new Map();
const call = (name, args) => new Promise(resolve => {
  const id = "tool-" + randomUUID();
  pending.set(id, resolve);
  send({ id, method: "item/tool/call", params: { threadId, turnId, callId: id, tool: name, arguments: args } });
});
async function turn(input) {
  const text = (input ?? []).map(part => part.text ?? "").join("\\n");
  record({ kind: "input", threadId, text });
  // A message that an earlier start couldn't answer comes again with the next one, and each is a criterion of its own.
  const criteria = [...new Set([...text.matchAll(/"criterionIds":\\s*\\[([^\\]]*)\\]/g)].flatMap(match => JSON.parse("[" + match[1] + "]"))
    .concat([...text.matchAll(/\\{"id":"(pending_comment_\\d+)"/g)].map(match => match[1])))];
  await call("paperclip_finish", { schema: "paperclip.run_result.v1", summary: "The span is checked.", evidence: [], verification: [],
    artifacts: [], reportedWorkDisposition: "done", attentionRequests: [],
    completionClaim: { contractRevision: /"revision":\\s*"([^"]+)"/.exec(text)?.[1] ?? "1", objectiveSatisfied: true, remainingWork: [],
      criteria: (criteria.length ? criteria : ["objective"]).map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: [] })) } });
  record({ kind: "finish", threadId });
  while (existsSync(root + "/hold")) await new Promise(resolve => setTimeout(resolve, 50));
  send({ method: "item/completed", params: { threadId, turnId, item: { id: "answer-" + randomUUID(), type: "agentMessage", text: "Done." } } });
  const all = turns();
  all.at(-1).status = "completed";
  keep(all);
  const big = root + "/big";
  if (existsSync(big)) writeFileSync(join(kept, "big.jsonl"), randomBytes(Number(readFileSync(big, "utf8"))));
  send({ method: "turn/completed", params: { threadId, turn: { id: turnId, status: "completed" } } });
  turnId = null;
}
createInterface({ input: process.stdin }).on("line", line => {
  const message = JSON.parse(line), { id, method, params } = message;
  if (!method) {
    pending.get(id)?.(message.error ? { error: message.error } : message.result);
    pending.delete(id);
  } else if (method === "initialize") send({ id, result: { user: { sessionId: "stand-in" }, serverInfo: { name: "stand-in", version: "1" } } });
  else if (method === "thread/start" || method === "thread/resume") {
    threadId = method === "thread/resume" && params?.threadId ? params.threadId : randomUUID();
    record({ kind: "open", method, threadId, before: (turns() ?? []).map(entry => entry.marker) });
    if (method === "thread/start") keep([]);
    else if (!turns()) { send({ id, error: { code: -32600, message: "no rollout found for thread id " + threadId } }); return; }
    send({ id, result: { thread: { id: threadId, sessionId: threadId, cwd: params?.cwd }, model: params?.model ?? "stand-in", modelProvider: "stand-in" } });
  } else if (method === "thread/read") {
    send({ id, result: { thread: { id: threadId, sessionId: threadId, status: { type: turnId ? "active" : "idle" },
      turns: turns().map(({ id, status }) => ({ id, status, items: [] })) } } });
  } else if (method === "turn/start") {
    turnId = randomUUID();
    const text = (params?.input ?? []).map(part => part.text ?? "").join("\\n");
    keep([...turns(), { id: turnId, status: "inProgress", marker: [...text.matchAll(/say-([a-z]+)/g)].at(-1)?.[1] ?? "first" }]);
    send({ id, result: { turn: { id: turnId, status: "inProgress" } } });
    send({ method: "turn/started", params: { threadId, turn: { id: turnId, status: "inProgress" } } });
    // Answer after the Runner has the turn/start response, as a provider does.
    setImmediate(() => turn(params?.input));
  } else if (method === "turn/steer") {
    record({ kind: "input", threadId, text: (params?.input ?? []).map(part => part.text ?? "").join("\\n") });
    send({ id, result: { turnId } });
  } else if (method === "thread/goal/get") send({ id, result: { goal: null } });
  else if (id !== undefined) send({ id, result: {} });
}).on("close", () => process.kill(process.pid, "SIGKILL"));
`;

/** A sealed provider pack that serves Pi only. Its Pi driver is this program. */
async function sealPiPack(root: string, driver: string) {
  const sha256 = (text: string) => `sha256:${createHash("sha256").update(text).digest("hex")}`;
  const file = async (path: string, text: string) => {
    await mkdir(dirname(join(root, path)), { recursive: true });
    await writeFile(join(root, path), text, { mode: 0o755 });
    return { path, sha256: sha256(text) };
  };
  const tree = (path: string) => ({ path, sha256: sha256DirectoryTree(join(root, path)) });
  await file("dist/cli/pi-rpc-command.sh", `#!/bin/sh\nexec '${driver}'\n`);
  await file("pi-resources/README.md", "No resources.\n");
  const artifacts = { nodeCommand: await file("node_modules/node/bin/node", `#!/bin/sh\nexec '${process.execPath}' "$@"\n`),
    productionLock: await file("pnpm-lock.yaml", "lockfileVersion: '9.0'\n"),
    piProxy: await file("dist/cli/pi-app-server-proxy.cjs", "// The driver above has its own.\n"),
    piExecutable: await file("pi-runtime/cli.js", "// The driver above has its own.\n") };
  const payload = { compatibility: { pi_rpc: PROVIDER_PACK_COMPATIBILITY.pi_rpc }, pins: { nodeMinimum: "24.11.0" }, runnerSourceRevision: "a".repeat(40),
    target: { platform: process.platform, architecture: process.arch }, distDigest: tree("dist").sha256, artifacts,
    pi_rpc: { version: "fixture", runtime: tree("pi-runtime"), resources: tree("pi-resources") } };
  await writeFile(join(root, "provider-pack.json"), JSON.stringify({ schema: "paperclip-runner/remote-provider-pack/v1", payload,
    digest: sha256(canonicalProviderPackJson(payload)) }));
  return root;
}

async function freePort() {
  const reservation = createNetServer();
  await new Promise<void>(resolve => reservation.listen(0, "127.0.0.1", resolve));
  const { port } = reservation.address() as AddressInfo;
  await new Promise<void>(resolve => reservation.close(() => resolve()));
  return port;
}

/** The store. It knows uploads in parts, which the small test store doesn't, and can hold back one request of a conversation's save. */
function holdingStore() {
  const small = createMaintenanceS3Boundary(), rest = small.server.listeners("request")[0] as RequestListener;
  const parts = new Map<string, Map<number, Buffer>>(), whole = new Map<string, Buffer>();
  const etag = (bytes: Buffer) => `"${createHash("md5").update(bytes).digest("hex")}"`;
  const xml = (res: ServerResponse, body: string, status = 200) => res.writeHead(status, { "content-type": "application/xml" }).end(body);
  const serve: RequestListener = (req, res) => {
    const url = new URL(req.url!, "http://store"), id = url.searchParams.get("uploadId"), large = whole.get(url.pathname);
    if (req.method === "POST" && url.searchParams.has("uploads")) {
      const upload = randomUUID();
      parts.set(upload, new Map());
      return void xml(res, `<InitiateMultipartUploadResult><UploadId>${upload}</UploadId></InitiateMultipartUploadResult>`);
    }
    if (id && req.method === "DELETE") { parts.delete(id); return void res.writeHead(204).end(); }
    if (id) {
      const body: Buffer[] = [];
      req.on("data", chunk => body.push(chunk)).on("end", () => {
        const upload = parts.get(id);
        if (!upload) return void xml(res, "<Error><Code>NoSuchUpload</Code></Error>", 404);
        if (req.method === "PUT") {
          const bytes = Buffer.concat(body);
          upload.set(Number(url.searchParams.get("partNumber")), bytes);
          return void res.writeHead(200, { etag: etag(bytes) }).end();
        }
        const bytes = Buffer.concat([...upload].sort((a, b) => a[0] - b[0]).map(([, part]) => part));
        whole.set(url.pathname, bytes);
        parts.delete(id);
        xml(res, `<CompleteMultipartUploadResult><ETag>${etag(bytes)}</ETag></CompleteMultipartUploadResult>`);
      });
      return;
    }
    if (large && (req.method === "GET" || req.method === "HEAD")) {
      const range = /bytes=(\d+)-(\d*)/.exec(String(req.headers.range ?? "")), from = Number(range?.[1] ?? 0);
      const bytes = large.subarray(from, range?.[2] ? Number(range[2]) + 1 : undefined);
      res.writeHead(range ? 206 : 200, { etag: etag(large), "content-length": bytes.length,
        ...(range ? { "content-range": `bytes ${from}-${from + bytes.length - 1}/${large.length}` } : {}) });
      return void res.end(req.method === "HEAD" ? undefined : bytes);
    }
    rest(req, res);
  };
  let hold: { method: string; reached: () => void; until: Promise<unknown> } | undefined;
  const server = createServer((req, res) => {
    const held = hold;
    if (!held || req.method !== held.method || !req.url!.includes("/native-harness-backups/")) return void serve(req, res);
    hold = undefined;
    // Listen first: a body that arrives while nobody reads it stays in the socket.
    req.pause();
    held.reached();
    void held.until.then(() => { if (!req.destroyed) { serve(req, res); req.resume(); } });
  });
  return { server, errors: () => small.snapshot().errors,
    /** The next such request of a conversation's save waits until `until` ends. */
    holdNextSave(method: "PUT" | "GET", until: () => Promise<unknown> = () => new Promise(() => {})) {
      return new Promise<void>(resolve => {
        let start!: (value: unknown) => void;
        const started = new Promise<unknown>(done => { start = done; });
        hold = { method, reached: () => { resolve(); start(undefined); }, until: started.then(until) };
      });
    } };
}

export async function restartedServer(name: string) {
  const database = await startEmbeddedPostgresTestDatabase(`${name}-`), db = createDb(database.connectionString);
  const root = await mkdtemp(join(tmpdir(), `${name}-`)), store = holdingStore();
  await writeFile(join(root, "provider.jsonl"), "");
  await writeFile(join(root, "provider.cjs"), standIn(root));
  await writeFile(join(root, "provider"), `#!/bin/sh\nexec '${process.execPath}' '${join(root, "provider.cjs")}' "$@"\n`, { mode: 0o755 });
  const port = await freePort(), certificate = await writeLoopbackSandboxPlugin(join(root, "plugin"), join(root, "boxes"));
  // The server's public address: each sandbox's Runner calls it over TLS, before a restart and after it.
  const front = createTlsServer({ key: await readFile(join(root, "plugin", "ingress.key")), cert: await readFile(certificate) }, socket => {
    const back = connect(port, "127.0.0.1");
    socket.pipe(back).pipe(socket);
    socket.on("error", () => back.destroy());
    back.on("error", () => socket.destroy());
  });
  await new Promise<void>(resolve => front.listen(0, "127.0.0.1", resolve));
  await writeFile(join(root, "master.key"), randomBytes(32).toString("base64"), { mode: 0o600 });
  await new Promise<void>(resolve => store.server.listen(0, "127.0.0.1", resolve));
  const origin = `http://127.0.0.1:${port}`;
  await writeFile(join(root, "config.json"), JSON.stringify({
    $meta: { version: 1, updatedAt: new Date().toISOString(), source: "onboard" },
    database: { mode: "postgres", connectionString: database.connectionString, backup: { enabled: false, intervalMinutes: 60, dir: join(root, "backups") } },
    logging: { mode: "file", logDir: join(root, "logs") },
    server: { deploymentMode: "local_trusted", exposure: "private", bind: "loopback", host: "127.0.0.1", port, serveUi: false },
    auth: { baseUrlMode: "auto", disableSignUp: false },
    secrets: { provider: "local_encrypted", strictMode: false, localEncrypted: { keyFilePath: join(root, "master.key") } },
    telemetry: { enabled: false }, updates: { checkEnabled: false },
  }), { mode: 0o600 });
  // The next server process gets the same secrets, home, folders and port, as the same installation does.
  const env: NodeJS.ProcessEnv = {
    PATH: process.env.PATH, NODE_EXTRA_CA_CERTS: certificate, TMPDIR: process.env.TMPDIR, HOME: root, NODE_ENV: "test",
    PAPERCLIP_HOME: root, PAPERCLIP_CONFIG: join(root, "config.json"), PAPERCLIP_INSTANCE_ID: name,
    PAPERCLIP_RUNNER_STATE_DIR: join(root, "state"), CODEX_HOME: join(root, "codex"), OPENAI_API_KEY: "fixture-key",
    PAPERCLIP_RUNNER_PUBLIC_URL: `wss://127.0.0.1:${(front.address() as AddressInfo).port}`,
    PAPERCLIP_RUNNER_REMOTE_BINARY_PATH: defaultCapabilityRunnerdBinary(), PAPERCLIP_RUNNER_REMOTE_CODEX_PATH: join(root, "provider"),
    PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH: await sealPiPack(join(root, "pack"), join(root, "provider")),
    PAPERCLIP_STORAGE_PROVIDER: "s3", PAPERCLIP_STORAGE_S3_BUCKET: "maintenance-test", PAPERCLIP_STORAGE_S3_REGION: "us-east-1",
    PAPERCLIP_STORAGE_S3_ENDPOINT: `http://127.0.0.1:${(store.server.address() as AddressInfo).port}`, PAPERCLIP_STORAGE_S3_FORCE_PATH_STYLE: "true",
    AWS_EC2_METADATA_DISABLED: "true", AWS_ACCESS_KEY_ID: "fixture", AWS_SECRET_ACCESS_KEY: "fixture",
    DATABASE_URL: database.connectionString, PAPERCLIP_PUBLIC_URL: origin,
    PAPERCLIP_AGENT_JWT_SECRET: randomUUID(), PAPERCLIP_DECISION_SIGNING_SECRET: `${randomUUID()}${randomUUID()}`,
    PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: randomUUID(), BETTER_AUTH_SECRET: randomUUID(),
    PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false", PAPERCLIP_DB_BACKUP_ENABLED: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false",
    PAPERCLIP_MIGRATION_PROMPT: "never", PAPERCLIP_LOG_LEVEL: "info", HEARTBEAT_SCHEDULER_INTERVAL_MS: "10000",
  };

  type Server = { child: ChildProcess; exited: Promise<number | null>; output: string[]; ready: boolean };
  let server: Server | undefined;
  async function start(settings: NodeJS.ProcessEnv = {}) {
    const child = spawn(process.execPath, ["--import", join(serverRoot, "node_modules/tsx/dist/loader.mjs"), join(serverRoot, "src/index.ts")],
      { cwd: serverRoot, stdio: ["ignore", "pipe", "pipe"], env: { ...env, ...settings } });
    const output: string[] = [];
    const exited = new Promise<number | null>(resolve => { child.once("exit", resolve).once("error", () => resolve(null)); });
    // Owned from here on. A start that fails ends its server before the test goes on.
    const started: Server = server = { child, exited, output, ready: false };
    let timer: NodeJS.Timeout | undefined;
    await new Promise<void>((resolve, reject) => {
      timer = setTimeout(() => reject(new Error("The server was not ready by the deadline")), READY_MS);
      void exited.then(() => reject(new Error("The server exited before it was ready")));
      for (const stream of [child.stdout!, child.stderr!]) createInterface({ input: stream }).on("line", line => {
        output.push(line.slice(0, 600));
        if (output.length > 400) output.shift();
        if (line.includes("Server startup recovery complete")) { started.ready = true; resolve(); }
      });
    }).catch(async (error: Error) => {
      await kill();
      throw new Error(`${error.message}:\n${output.slice(-40).join("\n")}`);
    }).finally(() => clearTimeout(timer));
  }
  async function end(signal: NodeJS.Signals) {
    const target = server, since = Date.now();
    target?.child.kill(signal);
    const code = await target?.exited;
    server = undefined;
    return { code, ms: Date.now() - since, output: target?.output ?? [] };
  }
  const kill = () => end("SIGKILL");

  async function api<T = { id: string }>(method: string, path: string, body?: unknown): Promise<T> {
    const response = await fetch(`${origin}/api${path}`, { method, headers: { "content-type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path}: ${response.status} ${text.slice(0, 400)}`).toBe(true);
    return (text ? JSON.parse(text) : null) as T;
  }

  /** A task of its own company, whose agent works on this provider and in this kind of sandbox. */
  async function task(provider: Provider, sandbox: { reuseLease: boolean; lifecycle?: "per_turn" | "warm" }) {
    const companyId = (await api("POST", "/companies", { name: "Made-up company" })).id, lifecycleMode = sandbox.lifecycle ?? "per_turn";
    const environment = await api("POST", `/companies/${companyId}/environments`, { name: `Sandboxes ${companyId}`, driver: "sandbox",
      config: { provider: "loopback", reuseLease: sandbox.reuseLease, runnerLifecycleMode: lifecycleMode } });
    // Inserted, because the route first checks a new agent's provider account, and the scripted provider has none.
    const [agent] = await db.insert(agents).values({ companyId, name: "Worker", role: "engineer", status: "active", adapterType: "paperclip_runner",
      defaultEnvironmentId: environment.id, adapterConfig: { provider, lifecycleMode,
        ...(provider === "codex" ? { model: "test-model" } : { model: "example/model", piRpcThinkingLevel: "low" }) },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, permissions: {} }).returning({ id: agents.id });
    const issueId = (await api("POST", `/companies/${companyId}/issues`, { title: "Check the bridge", description: "Look at the first span.",
      status: "todo", priority: "medium", workspaceSelection: { kind: "task_directory" }, assigneeAgentId: agent!.id })).id;
    const runs = async () => (await db.select({ run: heartbeatRuns, phase: nativeRunFinalizations.phase, owner: nativeRunFinalizations.leaseOwner,
      holder: issues.executionRunId }).from(heartbeatRuns).innerJoin(issues, eq(issues.id, heartbeatRuns.issueId))
      .leftJoin(nativeRunFinalizations, eq(nativeRunFinalizations.runId, heartbeatRuns.id))
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.issueId, issueId))).orderBy(asc(heartbeatRuns.createdAt)));
    return {
      environmentId: environment.id, issueId, runs,
      log: async (runId: string) => (await api<{ content: string }>("GET", `/heartbeat-runs/${runId}/log?limitBytes=500000`)).content,
      /** What the provider received in this task's sandboxes. */
      received: async () => (await seen()).filter(entry => entry.cwd.includes(environment.id)),
      say: (word: string) => api("POST", `/issues/${issueId}/comments`, { body: `Now the next span: say-${word}.`, reopen: true }),
      /** Run number `count` has ended, whatever its result, and the server has let the task go. */
      async ended(count: number) {
        let rows = await runs();
        await waitForCondition(`run ${count} ends`, async () => {
          rows = await runs();
          const row = rows[count - 1];
          return Boolean(row) && !row!.holder && !row!.owner && !["queued", "running", "scheduled_retry"].includes(row!.run.status);
        }, STEP_MS).catch(error => { throw new Error(`${error.message}: ${JSON.stringify(rows.map(row => [row.run.status, row.run.error, row.phase]))}`); });
        return rows[count - 1]!.run;
      },
      /** The state that the Runner left in this task's sandbox. */
      async editRunnerState(change: (state: Record<string, unknown>) => Record<string, unknown>) {
        const [file, ...more] = execFileSync("find", [join(root, "boxes", environment.id), "-path", "*/runner/runner-state.json"], { encoding: "utf8" })
          .trim().split("\n");
        expect([Boolean(file), more]).toEqual([true, []]);
        await writeFile(file!, JSON.stringify(change(JSON.parse(await readFile(file!, "utf8")))));
      },
      saves: () => db.select({ runId: nativeHarnessBackups.runId, status: nativeHarnessBackups.status }).from(nativeHarnessBackups)
        .where(eq(nativeHarnessBackups.issueId, issueId)).orderBy(asc(nativeHarnessBackups.createdAt)),
      comments: () => db.select({ body: issueComments.body, authorType: issueComments.authorType }).from(issueComments)
        .where(eq(issueComments.issueId, issueId)).orderBy(asc(issueComments.createdAt)),
    };
  }
  const seen = async () => (await readFile(join(root, "provider.jsonl"), "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as Seen);

  async function close() {
    await kill();
    // A Runner outlives its server. Every one that is left has a sandbox of this file in its command.
    spawnSync("pkill", ["-KILL", "-f", root]);
    store.server.closeAllConnections();
    store.server.close();
    front.close();
    await db.$client.end();
    await database.cleanup();
    // The server keeps some of its files read-only.
    execFileSync("chmod", ["-R", "u+w", root]);
    await rm(root, { recursive: true, force: true });
  }
  try {
    await start();
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
    await api("POST", "/plugins/install", { packageName: join(root, "plugin"), isLocalPath: true });
  } catch (error) {
    await close();
    throw error;
  }
  return { db, store, api, start, kill, stop: () => end("SIGTERM"), isReady: () => server?.ready === true, task, close,
    /** The provider ends no turn from here on, until `false`. */
    holdTurns: (hold: boolean) => hold ? writeFile(join(root, "hold"), "") : rm(join(root, "hold"), { force: true }),
    /** Each turn adds a file of this size to the conversation's save. */
    growSaves: (bytes: number) => bytes ? writeFile(join(root, "big"), String(bytes)) : rm(join(root, "big"), { force: true }) };
}
export type RestartedServer = Awaited<ReturnType<typeof restartedServer>>;
