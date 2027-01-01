import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { execFileSync, spawn, type ChildProcess } from "node:child_process";
import { generateKeyPairSync, randomBytes, verify } from "node:crypto";
import { existsSync, mkdirSync, mkdtempSync, openSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createServer as createHttpServer, type IncomingMessage, type ServerResponse } from "node:http";
import { createServer as createHttpsServer } from "node:https";
import net, { type AddressInfo } from "node:net";
import os from "node:os";
import path from "node:path";

// Fork. The real server, started as its own process from this checkout (authenticated mode, embedded PostgreSQL), with the
// real runner daemon and the installed Codex. A made-up person signs up, makes the companies, connects the GitHub Apps and
// gives the tasks, all through the server's HTTP routes. What a run is offered is read where it arrives: the guidance in
// what the model is sent, and the tools in the answers to the agent's own searches and calls.
//
// Nothing inside the server is replaced. Two services outside it are stand-ins on this machine: the model behind Codex (an
// AI connection with an address of its own), and GitHub's API and tool server, over TLS with a throwaway CA. The server's
// process has its own /etc/hosts, in which GitHub's names point to the stand-in, so the real GitHub is never asked. That
// takes Linux and sudo. This file runs in the native runner lane, which builds the daemon.

const repoRoot = path.resolve(import.meta.dirname, "../../..");
const runnerRoot = path.join(repoRoot, "packages/paperclip-runner");
const runner = ["dist/bin", "runner/target/debug"].map(dir => path.join(runnerRoot, dir, "paperclip-runnerd")).find(existsSync);
/** A loopback address for the stand-in alone, so that its port 443 is free. */
const GITHUB_ADDRESS = `127.${[20, 0, 2].map(first => first + Math.floor(Math.random() * 200)).join(".")}`;

const listen = (server: net.Server) => new Promise<number>(resolve => server.listen(0, "127.0.0.1", () => resolve((server.address() as AddressInfo).port)));
const bodyOf = async (req: IncomingMessage) => { const chunks: Buffer[] = []; for await (const chunk of req) chunks.push(chunk as Buffer); return Buffer.concat(chunks).toString("utf8"); };
const json = (res: ServerResponse, status: number, value: unknown) => { res.writeHead(status, { "content-type": "application/json" }); res.end(JSON.stringify(value)); };
async function until<T>(description: string, check: () => Promise<T | null | undefined | false>, timeoutMs = 180_000): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const value = await check().catch(() => null);
    if (value) return value;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}`);
    await new Promise(resolve => setTimeout(resolve, 200));
  }
}

/** Takes turns until one fits. Unlike until(), it passes an error on: a turn that fails ends the case. */
async function turnUntil<T>(description: string, turn: () => Promise<T>, fits: (offered: T) => boolean, timeoutMs: number): Promise<T> {
  const deadline = Date.now() + timeoutMs;
  for (;;) {
    const offered = await turn();
    if (fits(offered)) return offered;
    if (Date.now() > deadline) throw new Error(`timed out waiting for ${description}; the last turn was offered ${JSON.stringify(offered)}`);
  }
}

type App = { name: string; appId: string; publicKey: string; repositories: string[]; state: "ok" | "suspended" | "silent" | "down"; owner?: string; requests: number };
const text = (name: string) => `Checklist for ${name}.`;

/** GitHub: the installations and tokens of api.github.com, and the hosted tool server. It logs whose token read what. */
function gitHub() {
  const apps = new Map<string, App>(), tokens = new Map<string, App>(), writers = new Set<string>(), reads: string[] = [];
  const string = { type: "string" };
  const tools = [
    { name: "get_file_contents", description: "Get a file from a GitHub repository", annotations: { readOnlyHint: true },
      inputSchema: { type: "object", properties: { owner: string, repo: string, path: string }, required: ["owner", "repo"] } },
    { name: "search_code", description: "Search for code across GitHub repositories", annotations: { readOnlyHint: true },
      inputSchema: { type: "object", properties: { query: string }, required: ["query"] } },
    { name: "create_branch", description: "Create a branch in a GitHub repository", annotations: { readOnlyHint: false },
      inputSchema: { type: "object", properties: { owner: string, repo: string, branch: string }, required: ["owner", "repo", "branch"] } },
  ];
  const signedBy = (app: App, jwt: string) => {
    const [head, claims, signature] = jwt.split(".");
    return verify("RSA-SHA256", Buffer.from(`${head}.${claims}`), app.publicKey, Buffer.from(signature ?? "", "base64url"))
      && JSON.parse(Buffer.from(claims!, "base64url").toString()).iss === app.appId;
  };
  return {
    apps, reads,
    async answer(req: IncomingMessage, res: ServerResponse) {
      const body = await bodyOf(req), bearer = (req.headers.authorization ?? "").replace(/^Bearer /i, "");
      if (req.headers.host === "api.githubcopilot.com") {
        if (req.method !== "POST") return json(res, 405, {});
        const call = JSON.parse(body), app = tokens.get(bearer);
        if (!app) return json(res, 401, {});
        if (call.id === undefined) { res.writeHead(202); return res.end(); }
        const { owner, repo } = call.params?.arguments ?? {}, repository = owner && repo ? `${owner}/${repo}` : call.params?.name;
        if (call.params?.name === "create_branch" && !writers.has(bearer)) return json(res, 200, { jsonrpc: "2.0", id: call.id, error: { code: -32603, message: "Resource not accessible by integration" } });
        if (call.method === "tools/call") reads.push(`${repository} with the token of ${app.name}`);
        return json(res, 200, { jsonrpc: "2.0", id: call.id, result: call.method === "initialize"
          ? { protocolVersion: call.params.protocolVersion, capabilities: { tools: {} }, serverInfo: { name: "stand-in", version: "1" } }
          : call.method === "tools/list" ? { tools } : { content: [{ type: "text", text: `Made-up answer for ${repository}.` }] } });
      }
      const url = decodeURIComponent(req.url ?? ""), [, id, mint] = /^\/app\/installations\/(\d+)(\/access_tokens)?$/.exec(url) ?? [];
      const app = apps.get(id ?? ""), account = { login: app?.owner ?? "acme", type: "Organization" };
      if (app && !signedBy(app, bearer)) return json(res, 401, {});
      if (app && mint && app.state !== "ok") return json(res, 403, { message: "This installation has been suspended" });
      if (app && mint) {
        const token = `made-up-${randomBytes(12).toString("hex")}`;
        const { permissions } = JSON.parse(body) as { permissions: Record<string, string> };
        tokens.set(token, app);
        if (permissions.contents === "write") writers.add(token);
        return json(res, 201, { token, expires_at: new Date(Date.now() + 3600_000).toISOString(), permissions: { ...permissions, metadata: "read" }, repository_selection: "selected" });
      }
      if (app) {
        app.requests++;
        if (app.state === "silent") return;
        if (app.state === "down") return json(res, 503, {});
      }
      if (app) return json(res, 200, { id: Number(id), app_slug: `app-${id}`, account, repository_selection: "selected", suspended_at: app.state === "suspended" ? "2026-01-01T00:00:00Z" : null });
      if (url.startsWith("/installation/repositories")) return json(res, 200, { total_count: tokens.get(bearer)?.repositories.length ?? 0,
        repositories: (tokens.get(bearer)?.repositories ?? []).slice(0, 100).map((full_name, index) => ({ id: index + 1, full_name, name: full_name.split("/")[1], private: true, owner: account })) });
      if (/^\/users\/.+\[bot\]$/.test(url)) return json(res, 200, { id: 7_000_001, login: url.slice(7), type: "Bot" });
      return json(res, 404, { message: "Not Found" });
    },
  };
}

type Call = { app: string; tool?: "search_code" | "create_branch"; repo?: string };
/** What the test orders of one company's model, and what that model was sent, turn by turn. */
type Mind = { calls: Call[]; turns: Turn[] };
type Turn = {
  /** The Apps whose guidance the model was sent, and those that it was told are left out. */
  texts: string[]; leftOut: string[];
  tools: string[]; answers: string[];
};

/**
 * The model behind Codex. It is not a model: in each turn it searches the assigned tools, makes the calls that the test
 * ordered, reports the task done, and writes down what it was sent. Each company has a key of its own to it.
 */
function model() {
  const named = new Map<string, string>(), minds = new Map<string, Mind>();
  const contentOf = (item: any): string => (Array.isArray(item.content) ? item.content : []).map((part: any) => part.text ?? "").join("\n");
  const names = (pattern: RegExp, from: string) => [...new Set([...from.replaceAll("\\", "").matchAll(pattern)].map(match => match[1]!))].sort();
  /** The tools that a search found, as "App: tool". A tool's name holds the first part of its connection's id. */
  const foundIn = (output: string) => new Map((JSON.parse(output).tools as { name: string; ref: string }[]).map(tool => {
    const connection = [...named].find(([id]) => tool.name.includes(id.slice(0, 8)))?.[1] ?? "unknown";
    return [`${connection}: ${tool.name.split(":").at(-1)!.replaceAll("-", "_")}`, tool] as const;
  }));
  const next = ({ calls, turns }: Mind, request: any): object => {
    const say = (text: string) => ({ type: "message", role: "assistant", content: [{ type: "output_text", text }] });
    const use = (name: string, args: object) => ({ type: "function_call", call_id: `call_${randomBytes(8).toString("hex")}`, name, arguments: JSON.stringify(args) });
    const lastMessage = request.input.findLastIndex((item: any) => item.role === "user"), message = contentOf(request.input[lastMessage] ?? {});
    if (!message.includes('"schema":"paperclip.native-')) return say("hello"); // the check of the AI connection
    const outputs: string[] = request.input.slice(lastMessage).filter((item: any) => item.type === "function_call_output")
      .map((item: any) => typeof item.output === "string" ? item.output : contentOf({ content: item.output }));
    if (outputs.length === 0) {
      const instructions = contentOf(request.input.findLast((item: any) => item.role === "developer" && contentOf(item).includes("You are running as a Paperclip agent")) ?? {});
      turns.push({ texts: names(/Checklist for ([A-Z][a-z]+)\./g, instructions + message),
        leftOut: names(/- "([^"]+)": Instructions were omitted/g, instructions + message), tools: [], answers: [] });
      return use("paperclip_search_assigned_tools", { query: "", limit: 20 });
    }
    const turn = turns.at(-1)!, found = foundIn(outputs[0]!);
    if (outputs.length === 1) turn.tools = [...found.keys()].sort();
    else if (outputs.length <= calls.length + 1) turn.answers.push(outputs.at(-1)!);
    const call = calls[outputs.length - 1];
    if (call) {
      const tool = found.get(`${call.app}: ${call.tool ?? "get_file_contents"}`);
      return use("paperclip_call_assigned_tool", { name: tool?.name ?? "none", ref: tool?.ref ?? "none", arguments: call.tool === "search_code" ? { query: "made up" } : call.tool ? { owner: "acme", repo: call.repo, branch: "made-up" } : { owner: "acme", repo: call.repo, path: "README.md" } });
    }
    if (outputs.length === calls.length + 1) {
      const contract = /"completion(?:Contract)?":\{"revision":"([^"]+)"/.exec(message);
      return use("paperclip_finish", { reportedWorkDisposition: "done", summary: "Looked.", completionClaim: { contractRevision: contract?.[1] ?? "1", objectiveSatisfied: true,
        criteria: [{ criterionId: "objective", status: "satisfied", evidenceRefs: ["made-up:turn"] }], remainingWork: [] }, evidence: [{ ref: "made-up:turn" }], verification: [{ commandOrCheck: "made up", status: "passed" }] });
    }
    return say("Done.");
  };
  return {
    named, minds,
    async answer(req: IncomingMessage, res: ServerResponse) {
      const raw = await bodyOf(req);
      if (req.method === "GET") return json(res, 200, { object: "list", data: [{ id: "made-up-model", object: "model" }] });
      const mind = minds.get((req.headers.authorization ?? "").replace(/^Bearer /i, ""));
      if (!mind) return json(res, 401, {});
      const id = randomBytes(8).toString("hex"), item = { id: `item_${id}`, ...next(mind, JSON.parse(raw)) };
      const usage = { input_tokens: 1, input_tokens_details: null, output_tokens: 1, output_tokens_details: null, total_tokens: 2 };
      res.writeHead(200, { "content-type": "text/event-stream" });
      for (const event of [{ type: "response.created", response: { id } }, { type: "response.output_item.done", item }, { type: "response.completed", response: { id, usage } }])
        res.write(`event: ${event.type}\ndata: ${JSON.stringify(event)}\n\n`);
      res.end();
    },
  };
}

describe("the GitHub connections of a run, on the real server (fork)", () => {
  const github = gitHub(), brain = model();
  const standIns: net.Server[] = [];
  let server: ChildProcess | undefined, forwarder: ChildProcess | undefined, serverExited: Promise<unknown> = Promise.resolve();
  let work = "", base = "", cookie = "", modelUrl = "", installations = 700;

  async function api<T = any>(method: string, url: string, body?: unknown): Promise<T> {
    const res = await fetch(`${base}/api${url}`, { method, headers: { "content-type": "application/json", origin: base, cookie }, body: body === undefined ? undefined : JSON.stringify(body) });
    if (res.headers.getSetCookie().length) cookie = res.headers.getSetCookie().map(value => value.split(";")[0]).join("; ");
    const answered = await res.text();
    if (!res.ok) throw new Error(`${method} ${url} -> ${res.status} ${answered.slice(0, 300)}`);
    return (answered ? JSON.parse(answered) : null) as T;
  }

  beforeAll(async () => {
    if (!runner) throw new Error("Build paperclip-runner before running the native server suite");
    work = mkdtempSync(path.join(os.tmpdir(), "paperclip-github-server-"));
    const file = (name: string) => path.join(work, name), openssl = (...args: string[]) => execFileSync("openssl", args, { cwd: work, stdio: "ignore" });
    openssl("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "2", "-subj", "/CN=Throwaway test CA", "-keyout", "ca.key", "-out", "ca.crt");
    openssl("req", "-newkey", "rsa:2048", "-nodes", "-subj", "/CN=api.github.com", "-keyout", "tls.key", "-out", "tls.csr");
    writeFileSync(file("tls.ext"), "subjectAltName=DNS:api.github.com,DNS:api.githubcopilot.com\nbasicConstraints=CA:FALSE\n");
    openssl("x509", "-req", "-in", "tls.csr", "-CA", "ca.crt", "-CAkey", "ca.key", "-CAcreateserial", "-days", "2", "-extfile", "tls.ext", "-out", "tls.crt");
    writeFileSync(file("hosts"), `127.0.0.1 localhost\n${GITHUB_ADDRESS} api.github.com api.githubcopilot.com github.com\n`);

    const tls = createHttpsServer({ key: readFileSync(file("tls.key")), cert: readFileSync(file("tls.crt")) }, (req, res) => void github.answer(req, res).catch(() => json(res, 500, {})));
    const provider = createHttpServer((req, res) => void brain.answer(req, res).catch(() => json(res, 500, {})));
    standIns.push(tls, provider);
    const tlsPort = await listen(tls);
    modelUrl = `http://127.0.0.1:${await listen(provider)}/v1`;
    // Only root may listen on port 443: this forwards it to the stand-in, and ends with its standard input.
    forwarder = spawn("sudo", ["-n", process.execPath, "-e", `const net = require("node:net");
      net.createServer(a => { const b = net.connect(${tlsPort}, "127.0.0.1"); a.pipe(b).pipe(a); a.on("error", () => b.destroy()); b.on("error", () => a.destroy()); })
        .listen(443, "${GITHUB_ADDRESS}", () => console.log("up")); process.stdin.on("end", () => process.exit()).resume();`], { stdio: ["pipe", "pipe", "inherit"] });
    await new Promise<void>((resolve, reject) => { forwarder!.stdout!.once("data", () => resolve()); forwarder!.once("exit", () => reject(new Error("port 443 is not available"))); });

    const reservation = net.createServer(), port = await listen(reservation);
    await new Promise(resolve => reservation.close(resolve));
    base = `http://127.0.0.1:${port}`;
    const home = file("home"), secret = () => randomBytes(24).toString("hex");
    for (const dir of [home, file("codex")]) mkdirSync(dir);
    const env = { PATH: `${runnerRoot}/node_modules/.bin:${process.env.PATH}`, HOME: home, TMPDIR: os.tmpdir(), LANG: "C.UTF-8", NODE_ENV: "test", NODE_EXTRA_CA_CERTS: file("ca.crt"), PORT: String(port), PAPERCLIP_E2E_PORT: String(port),
      PAPERCLIP_HOME: home, PAPERCLIP_INSTANCE_ID: "github-server", PAPERCLIP_CONFIG: path.join(home, "instances/github-server/config.json"),
      PAPERCLIP_E2E_BUILD_UI: "0", SERVE_UI: "false", PAPERCLIP_UI_DEV_MIDDLEWARE: "false", PAPERCLIP_OPEN_ON_LISTEN: "false", PAPERCLIP_API_URL: base,
      PAPERCLIP_DEPLOYMENT_MODE: "authenticated", PAPERCLIP_DEPLOYMENT_EXPOSURE: "private", PAPERCLIP_BIND: "loopback", PAPERCLIP_TELEMETRY_DISABLED: "1", PAPERCLIP_ANNOUNCEMENTS_ENABLED: "false",
      BETTER_AUTH_SECRET: secret(), PAPERCLIP_AGENT_JWT_SECRET: secret(), PAPERCLIP_DECISION_SIGNING_SECRET: secret(), PAPERCLIP_TOOL_ACTION_SIGNING_SECRET: secret(),
      CODEX_HOME: file("codex"), PAPERCLIP_RUNNER_BINARY: runner, PAPERCLIP_TEST_POSTGRES_TEMPLATE: process.env.PAPERCLIP_TEST_POSTGRES_TEMPLATE ?? "" };
    const log = openSync(file("server.log"), "a");
    server = spawn("sudo", ["-n", "unshare", "-m", "bash", "-c", 'mount --bind "$1" /etc/hosts && exec setpriv --reuid "$2" --regid "$3" --init-groups "${@:4}"', "_",
      file("hosts"), String(process.getuid!()), String(process.getgid!()), "env", "-i", ...Object.entries(env).map(([key, value]) => `${key}=${value}`),
      process.execPath, "cli/node_modules/tsx/dist/cli.mjs", "tests/e2e/start-e2e-server.ts"], { cwd: repoRoot, detached: true, stdio: ["ignore", log, log] });
    serverExited = new Promise(resolve => server!.once("exit", resolve));
    await until("the server's health route", async () => (await fetch(`${base}/api/health`)).ok, 300_000);
    await api("POST", "/auth/sign-up/email", { name: "Test member", email: "member@example.test", password: secret() });
    await api("POST", "/bootstrap/claim", {});
    await api("PATCH", "/instance/settings/experimental", { enableNativeRunner: true });
  }, 420_000);

  afterAll(async () => {
    try {
      const signal = (name: NodeJS.Signals) => { try { process.kill(-server!.pid!, name); } catch { /* the group is gone */ } };
      if (server?.pid) {
        signal("SIGTERM");
        const late = setTimeout(() => signal("SIGKILL"), 60_000);
        await serverExited;
        clearTimeout(late);
      }
    } finally {
      forwarder?.stdin!.end();
      for (const standIn of standIns) { (standIn as ReturnType<typeof createHttpServer>).closeAllConnections(); standIn.close(); }
      // The runner leaves some of its directories read-only.
      if (work) { execFileSync("chmod", ["-R", "u+rwX", work]); rmSync(work, { recursive: true, force: true }); }
    }
  }, 120_000);

  type Connected = { id: string; installation: App };
  /** A company with one agent on the stand-in model, its GitHub Apps, and one task that the agent works on turn by turn. */
  async function company(name: string) {
    const companyId = (await api("POST", "/companies", { name })).id as string, apiKey = `made-up-${randomBytes(12).toString("hex")}`, mind: Mind = { calls: [], turns: [] };
    brain.minds.set(apiKey, mind);
    const ai = await api("POST", `/companies/${companyId}/ai-connections`, { provider: "openai", method: "api_key", ownership: "shared", name: "Stand-in model", apiKey, agentIds: [], allAgents: true,
      routing: { kind: "gateway", protocol: "responses", baseUrl: modelUrl, models: [{ id: "made-up-model" }] } });
    const agentId = (await api("POST", `/companies/${companyId}/agents`, { name: "Test worker", role: "engineer", adapterType: "paperclip_runner",
      adapterConfig: { provider: "codex", model: "made-up-model", lifecycleMode: "per_turn" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true }, aiConnection: { provider: "openai", method: "api_key", mode: "shared", connectionId: ai.connectionId, grantId: ai.grantId } } })).id as string;
    await until("agent setup", async () => !["paused", "pending_approval"].includes((await api("GET", `/agents/${agentId}`)).status));
    let taskId = "", workMode: "standard" | "planning" | "ask" = "standard";
    return {
      /** Puts the task into this mode, as its page does. */
      async mode(next: typeof workMode) {
        workMode = next;
        if (taskId) await api("PATCH", `/issues/${taskId}`, { workMode });
      },
      /** Connects an App as a person does: the whole company's, or the agent's own. */
      async app(name: string, repositories: string[], { own = false, only = "", guidance = true } = {}): Promise<Connected> {
        const { privateKey, publicKey } = generateKeyPairSync("rsa", { modulusLength: 2048, publicKeyEncoding: { type: "spki", format: "pem" }, privateKeyEncoding: { type: "pkcs8", format: "pem" } });
        const id = String(++installations), installation: App = { name, appId: String(41_000 + installations), publicKey, repositories, state: "ok", requests: 0 };
        github.apps.set(id, installation);
        const connected = await api<{ connectionId: string; catalog: { id: string; toolName: string }[] }>("POST", `/companies/${companyId}/tools/apps/connect`, {
          galleryKey: "github", connectionMethodKey: "app-installation", name, ...(own ? { grantKind: "agent", subjectAgentId: agentId } : { grantKind: "organization" }),
          configValues: { version: "1", appId: installation.appId, installationId: id, repositories: repositories.join(", "), permissionProfile: only === "create_branch" ? "author" : "read" }, credentialValues: { "credentials.privateKey": privateKey } });
        await api("POST", `/companies/${companyId}/tools/apps/${connected.connectionId}/finish`, {
          enabledCatalogEntryIds: connected.catalog.filter(entry => only ? entry.toolName === only : entry.toolName !== "create_branch").map(entry => entry.id), askFirstCatalogEntryIds: [],
          agentInstructions: { enabled: guidance, text: text(name) }, access: own ? { agentIds: [agentId] } : "all_agents" });
        brain.named.set(connected.connectionId, name);
        return { id: connected.connectionId, installation };
      },
      /** One turn of the task: what the run was offered, how its calls were answered and what they read at GitHub. */
      async turn(...calls: Call[]) {
        mind.calls = calls;
        const before = mind.turns.length, readsBefore = github.reads.length, known = new Set(taskId ? (await api<{ runId: string }[]>("GET", `/issues/${taskId}/runs`)).map(run => run.runId) : []);
        if (taskId) await api("POST", `/issues/${taskId}/comments`, { body: "Look again.", reopen: true });
        else taskId = (await api("POST", `/companies/${companyId}/issues`, { title: "Look at the repositories", description: "Look at them.", assigneeAgentId: agentId, status: "todo", workMode })).id;
        const run = await until("the run to end", async () => (await api<{ runId: string; status: string }[]>("GET", `/issues/${taskId}/runs`)).find(run => !known.has(run.runId) && ["succeeded", "failed", "cancelled", "timed_out"].includes(run.status)));
        expect(run.status).toBe("succeeded");
        expect(mind.turns).toHaveLength(before + 1);
        const { answers, ...turn } = mind.turns.at(-1)!;
        return { ...turn, refused: answers.map(answer => /run_tool_unavailable|Action unavailable/.test(answer)), answers, reads: github.reads.slice(readsBefore) };
      },
    };
  }

  const shared = Array.from({ length: 499 }, (_, index) => `acme/shared-${index + 1}`);
  const tools = (...apps: string[]) => apps.flatMap(app => [`${app}: get_file_contents`, `${app}: search_code`]);

  for (const place of [1, 2, 25, 26, 500]) {
    it(`offers both Apps when the newer one's own repository is number ${place} of 500`, async () => {
      const { app, turn } = await company(`Place ${place}`);
      await app("Older", [...shared, "acme/older"]);
      await app("Newer", shared.toSpliced(place - 1, 0, "acme/newer"));
      const first = await turn({ app: "Older", repo: "older" }, { app: "Newer", repo: "newer" }, { app: "Older", repo: "shared-7" });
      expect.soft(first.texts).toEqual(["Newer", "Older"]);
      expect(first.tools).toEqual(["Newer: get_file_contents", ...tools("Older")]);
      expect(first.reads).toEqual(["acme/older with the token of Older", "acme/newer with the token of Newer", "acme/shared-7 with the token of Older"]);
    }, 300_000);
  }

  it("delivers both guides when only a repository-specific tool can reach the second App", async () => {
    const { app, turn } = await company("Separate repositories");
    await app("Older", ["acme/older"]);
    await app("Newer", ["acme/newer"], { only: "get_file_contents" });
    const offered = await turn();
    expect(offered.tools).toEqual(["Newer: get_file_contents", ...tools("Older")]);
    expect(offered.texts).toEqual(["Newer", "Older"]);
    expect(offered.leftOut).toEqual([]);
  }, 300_000);

  it("refuses a tool of one App for a repository that the other one answers for", async () => {
    const { app, turn } = await company("Refusal");
    await app("Older", ["acme/both", "acme/older"]);
    await app("Newer", ["acme/both", "acme/newer"]);
    const first = await turn({ app: "Newer", repo: "older" }, { app: "Newer", repo: "both" }, { app: "Older", repo: "newer" }, { app: "Newer", repo: "newer" });
    expect(first.tools).toEqual(["Newer: get_file_contents", ...tools("Older")]);
    expect(first.refused).toEqual([true, true, true, false]);
    expect(first.reads).toEqual(["acme/newer with the token of Newer"]);
  }, 300_000);

  it("offers an agent's own App beside another own one that GitHub suspended", async () => {
    const { app, turn } = await company("Own Apps");
    await app("Alive", ["acme/alive"], { own: true });
    (await app("Suspended", ["acme/suspended"], { own: true })).installation.state = "suspended";
    const first = await turn({ app: "Alive", repo: "alive" });
    expect.soft(first.texts).toEqual(["Alive"]);
    expect.soft(first.leftOut).toEqual(["Suspended"]);
    expect(first.tools).toEqual(["Alive: get_file_contents"]);
    expect(first.reads).toEqual(["acme/alive with the token of Alive"]);
  }, 300_000);

  it("asks once per App across two searches while GitHub is silent", async () => {
    const { app, turn } = await company("Silent");
    // No guidance or calls: the only installation requests after setup are from the two tool searches.
    const older = (await app("Older", ["acme/older"], { guidance: false })).installation;
    const newer = (await app("Newer", ["acme/newer"], { guidance: false })).installation;
    const before = [older.requests, newer.requests] as const;
    older.state = newer.state = "silent";
    expect((await turn()).tools).toEqual(tools("Older"));
    expect((await turn()).tools).toEqual(tools("Older"));
    expect([older.requests - before[0], newer.requests - before[1]]).toEqual([1, 1]);
  }, 300_000);

  // Each check of an App reads its private key, which the server records for good. The seconds are when one may fall due.
  for (const [state, due] of [["suspended", [0, 30, 90, 210]], ["down", [0, 5, 15, 35, 75, 155]]] as const) {
    it(`asks less and less often about an App that stays ${state}, not at every listing`, async () => {
      const { app, turn } = await company(`Stays ${state}`);
      await app("Older", ["acme/older"]);
      const { id, installation } = await app("Newer", ["acme/newer"]);
      const key = (await api("GET", `/tool-connections/${id}`)).credentialSecretRefs.find((ref: { configPath: string }) => ref.configPath === "credentials.privateKey").secretId;
      const counts = async () => [installation.requests, (await api<unknown[]>("GET", `/secrets/${key}/access-events`)).length] as const;
      installation.state = state;
      const before = await counts(), started = Date.now();
      for (const _ of ["first", "second", "third", "fourth"]) expect(await turn()).toMatchObject({ texts: ["Older"], leftOut: ["Newer"], tools: tools("Older") });
      const after = await counts(), allowed = due.filter(seconds => started + seconds * 1000 <= Date.now()).length;
      expect(after[0] - before[0], "requests to GitHub").toBeGreaterThan(0);
      expect(after[0] - before[0], "requests to GitHub").toBeLessThanOrEqual(allowed);
      expect(after[1] - before[1], "recorded reads of the key").toBeLessThanOrEqual(allowed);
    }, 300_000);
  }

  it("offers both own Apps again soon after a quick 503 with no prior answer", async () => {
    const { app, turn } = await company("Brief outage");
    const first = (await app("Older", ["acme/older"], { own: true })).installation;
    const second = (await app("Newer", ["acme/newer"], { own: true })).installation;
    first.state = second.state = "down";
    expect((await turn()).tools).toEqual([]);
    first.state = second.state = "ok";
    const offered = await turnUntil("the Apps to be offered", () => turn(), ({ tools }) => tools.length > 0, 60_000);
    expect(offered.tools).toEqual(["Newer: get_file_contents", "Older: get_file_contents"]);
  }, 300_000);

  it("omits an own App whose installation owner differs from its saved repositories", async () => {
    const { app, turn } = await company("Installation owner");
    (await app("Alive", ["acme/alive"], { own: true })).installation.owner = "Acme";
    (await app("Renamed", ["acme/renamed"], { own: true })).installation.owner = "another";
    expect(await turn()).toMatchObject({ texts: ["Alive"], leftOut: ["Renamed"], tools: ["Alive: get_file_contents"] });
  }, 300_000);

  it("gives the guidance of a suspended App again soon after GitHub restores it", async () => {
    const { app, turn } = await company("Restored");
    await app("Older", ["acme/older"]);
    const newer = await app("Newer", ["acme/newer"]);
    newer.installation.state = "suspended";
    // Connecting the App leaves GitHub's yes with the calls. A listing that read it there would not see the suspension for
    // 5 minutes; after a change of the settings it would, so the case does not depend on where a listing looks.
    const { config } = await api("GET", `/tool-connections/${newer.id}`);
    await api("PATCH", `/tool-connections/${newer.id}`, { config: { ...config, methodConfig: { ...config.methodConfig, repositories: "acme/newer, acme/another" } } });
    // Two turns: a later one could begin from what the server kept of an earlier one.
    for (const _ of ["first", "second"]) expect(await turn()).toMatchObject({ texts: ["Older"], leftOut: ["Newer"], tools: tools("Older") });
    newer.installation.state = "ok";
    // The next check is due 30 seconds after the first one, or a minute after the second.
    await turnUntil("the restored App's guidance", () => turn(), ({ texts }) => texts.includes("Newer"), 180_000);
    expect(await turn({ app: "Newer", repo: "newer" })).toMatchObject({ texts: ["Newer", "Older"], leftOut: [],
      tools: ["Newer: get_file_contents", ...tools("Older")], reads: ["acme/newer with the token of Newer"] });
  }, 300_000);

  it("gives no guidance for an App whose only tool every call uses through another App", async () => {
    const { app, turn } = await company("Search only");
    await app("Older", ["acme/older"]);
    await app("Newer", ["acme/newer"], { only: "search_code" });
    const first = await turn({ app: "Older", tool: "search_code" });
    expect(first).toMatchObject({ texts: ["Older"], leftOut: ["Newer"], tools: tools("Older"), reads: ["search_code with the token of Older"] });
  }, 300_000);

  it("gives a Plan task no guidance for an App that it could only write with, and follows the task's mode", async () => {
    const { app, mode, turn } = await company("Plan with a write");
    await app("Older", ["acme/older"]);
    await app("Newer", ["acme/newer"], { only: "create_branch" });
    const withoutNewer = { texts: ["Older"], leftOut: ["Newer"], tools: tools("Older") };
    await mode("planning");
    // The second turn could begin from what the server kept of the first one.
    for (const _ of ["first", "second"]) expect(await turn()).toMatchObject(withoutNewer);
    await mode("standard");
    for (const _ of ["first", "second"]) expect(await turn({ app: "Newer", tool: "create_branch", repo: "newer" })).toMatchObject({ texts: ["Newer", "Older"], leftOut: [],
      tools: ["Newer: create_branch", ...tools("Older")], reads: ["acme/newer with the token of Newer"] });
    await mode("planning");
    expect(await turn()).toMatchObject(withoutNewer);
  }, 600_000);

  for (const kind of ["planning", "ask"] as const) {
    it(`gives a task in ${kind} mode the guidance of every App that it can read with`, async () => {
      const { app, mode, turn } = await company(`Read in ${kind}`);
      await app("Older", ["acme/older"]);
      await app("Newer", ["acme/newer"], { only: "get_file_contents" });
      await mode(kind);
      expect(await turn({ app: "Newer", repo: "newer" })).toMatchObject({ texts: ["Newer", "Older"], leftOut: [],
        tools: ["Newer: get_file_contents", ...tools("Older")], reads: ["acme/newer with the token of Newer"] });
    }, 300_000);
  }
});
