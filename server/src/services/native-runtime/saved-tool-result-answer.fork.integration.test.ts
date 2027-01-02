import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, readFile, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, assets, heartbeatRuns, issues, nativeRunFinalizations, projects, runnerApiResponseReservations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1, NativeSessionBackend } from "@paperclipai/paperclip-runner";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createLocalDiskStorageProvider } from "../../storage/local-disk-provider.js";
import { createStorageService } from "../../storage/service.js";
import type { StorageService } from "../../storage/types.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildPaperclipRuntimeMcpServers } from "../heartbeat/run-preparation.js";
import { createAssignedMcpTools, getAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import * as limits from "./runner-api-response-limits.js";
import { acquireRunnerApiResponseSlot, RUNNER_API_CAPTURE_BUSY, RUNNER_API_COMPANY_CAPTURE_SLOTS as SAVING, RUNNER_API_RESPONSE_MAX_BYTES, RUNNER_COMPLETED_RESULT_LIMITS } from "./runner-api-response-limits.js";
import { RUNNER_TOOL_RESULT_MAX_BYTES, unsavedRunnerToolResult } from "./runner-tool-results.js";

// The package does not export this function, and its source is outside the server's type check: so it is loaded by its address.
const { createRunnerdNativeSessionBackend } = await import(new URL("../../../../packages/paperclip-runner/src/backends/codex-native-backend.ts", import.meta.url).href) as {
  createRunnerdNativeSessionBackend(input: NativeExecutionInputV1, options: {
    runnerInstanceId: string;
    transportFactory: () => ReturnType<typeof createRunnerdCodexTransport>["transport"];
    dynamicTools: ReturnType<PaperclipRunnerToolAuthority["definitions"]>;
    dynamicToolHandler: (call: Parameters<PaperclipRunnerToolAuthority["execute"]>[0]) => Promise<unknown>;
  }): NativeSessionBackend;
};

// A tool call whose large result must first be saved is always answered. The server, its tool gateway, its file
// store, the session driver and the Runner are the real ones, and the tools come from an MCP server over HTTP. Only the
// provider process is scripted: it sends a batch of calls at once, waits for all their answers, and writes them down.
const ANSWER_DEADLINE_MS = 20_000;
/** For the bursts: the longest wait for a state, not a time it should take. With one processor a burst has settled after about 20 s.
 * The results that wait then stay for 30 s (RUNNER_COMPLETED_RESULT_LIMITS). */
const BURST_DEADLINE_MS = 45_000;

interface FileCall { bytes: number; n: number }
interface Answer { success: boolean; text: string }

/** An MCP server with files on it. A file's text is base64, as file tools send bytes. */
const ran: Array<{ tool: string } & FileCall> = [];
const fileText = (call: FileCall) => Buffer.alloc(call.bytes, 0x90 + call.n).toString("base64");
function fileServer(): Server {
  return createServer(async (req, res) => {
    let body = "";
    for await (const chunk of req) body += chunk;
    const send = (message: object) => {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", ...message }));
    };
    const reply = (id: unknown, result: unknown) => send({ id, result });
    if (req.method !== "POST") return void res.writeHead(req.method === "DELETE" ? 204 : 405).end();
    const rpc = JSON.parse(body) as { id?: unknown; method: string; params?: { name: string; arguments: FileCall } };
    if (rpc.id === undefined) return void res.writeHead(202).end();
    if (rpc.method === "initialize") {
      return reply(rpc.id, { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "files", version: "1" } });
    }
    if (rpc.method === "tools/list") {
      const inputSchema = { type: "object", properties: { bytes: { type: "number" }, n: { type: "number" } } };
      return reply(rpc.id, { tools: [
        { name: "read_file", description: "Read a file", inputSchema, annotations: { readOnlyHint: true } },
        { name: "write_file", description: "Write a file and return it", inputSchema, annotations: { readOnlyHint: false, destructiveHint: false } },
      ] });
    }
    if (rpc.method !== "tools/call") return send({ id: rpc.id, error: { code: -32601, message: "Method not found" } });
    const { name, arguments: call } = rpc.params!;
    ran.push({ tool: name, ...call });
    reply(rpc.id, { content: [{ type: "text", text: fileText(call) }] });
  });
}

describe.skipIf(!existsSync(defaultCapabilityRunnerdBinary()))("a large result of a completed tool call", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const files = fileServer();
  beforeAll(async () => {
    await new Promise<void>((resolve) => files.listen(0, "127.0.0.1", resolve));
    server = await startRunnerApiTestServer({ deploymentMode: "local_trusted" });
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    files.closeAllConnections();
    await new Promise<void>((resolve) => files.close(() => resolve()));
  });
  beforeEach(() => {
    ran.length = 0;
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_API_URL", server.apiUrl);
  });
  afterEach(() => { vi.unstubAllEnvs(); vi.restoreAllMocks(); });

  type Fixture = Awaited<ReturnType<typeof server.fixture>>;
  /** A second task of the same agent, with a run of its own. */
  async function anotherRun(fixture: Fixture): Promise<Fixture> {
    const { companyId, agentId, projectId } = fixture;
    const issueId = randomUUID(), runId = randomUUID();
    await server.db.insert(issues).values({ id: issueId, companyId, projectId, title: "Read more files", status: "in_progress", assigneeAgentId: agentId });
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId } });
    await server.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return { ...fixture, issueId, runId };
  }

  /** A running task whose agent holds a connection to the file server, with the tools the run gets from it. */
  async function task(options: { presentation?: "claude"; storage?: StorageService; db?: Db; apiToolsEnabled?: boolean; colleague?: Fixture } = {}) {
    const fixture = options.colleague ? await anotherRun(options.colleague) : await server.fixture({ apiToolsEnabled: options.apiToolsEnabled ?? false });
    const api = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      const text = await response.text();
      expect(response.ok, `${method} ${path}: ${text.slice(0, 500)}`).toBe(true);
      return JSON.parse(text);
    };
    // Another run of the same agent has the connection already.
    if (!options.colleague) {
      const connection = await api("POST", `/companies/${fixture.companyId}/tools/connections`, { name: "Files", transport: "mcp_remote",
        authKind: "none", transportConfig: { url: `http://127.0.0.1:${(files.address() as AddressInfo).port}/mcp` } });
      await api("POST", `/tool-connections/${connection.id}/catalog/refresh`);
      const { catalog } = await api("GET", `/tool-connections/${connection.id}/catalog`) as { catalog: Array<{ id: string; status: string }> };
      await api("POST", `/companies/${fixture.companyId}/tools/apps/${connection.id}/finish`, { access: { agentIds: [fixture.agentId] },
        enabledCatalogEntryIds: catalog.map((entry) => entry.id),
        reviewedCatalogEntryIds: catalog.filter((entry) => entry.status === "quarantined").map((entry) => entry.id) });
    }
    const [agent] = await server.db.select().from(agents).where(eq(agents.id, fixture.agentId));
    const [gateway] = await buildPaperclipRuntimeMcpServers({ db: server.db, agent: agent!, runId: fixture.runId });
    const assignedMcpTools = await createAssignedMcpTools({
      gateway: getAssignedMcpGateway(server.db), gatewayPublicId: /\/mcp\/gateways\/([\w-]+)/.exec(JSON.stringify(gateway))![1]!,
      bearerToken: /pcgw_[\w.-]+/.exec(JSON.stringify(gateway))![0], companyId: fixture.companyId, agentId: fixture.agentId,
      issueId: fixture.issueId, discoveryAdmission: { wait: true },
    });
    const authority = new PaperclipRunnerToolAuthority(options.db ?? server.db, { ...fixture.authority.binding, issueId: fixture.issueId, runId: fixture.runId, assignedMcpTools,
      ...(options.storage ? { storage: options.storage } : {}),
      ...(options.presentation ? { assignedToolResultPresentation: options.presentation } : {}) });
    // The calls that have ended, answered or not. A result is in memory from its arrival until then.
    const ended: string[] = [];
    const execute = authority.execute.bind(authority);
    authority.execute = (call) => execute(call).finally(() => ended.push(call.callId));
    const named = (tool: string) => String(assignedMcpTools.definitions().find((definition) => String(definition.name).includes(tool))!.name);
    return { fixture, authority, ended, read: named("read_file"), write: named("write_file") };
  }

  /** A file store that takes an upload at once and finishes it only when it is opened. */
  function lateStore() {
    const uploads: string[] = [];
    let open!: () => void;
    const opened = new Promise<void>((resolve) => { open = resolve; });
    const disk = createLocalDiskStorageProvider(join(server.root, "late"));
    const storage = createStorageService({ ...disk, putObject: async (input) => {
      uploads.push(input.objectKey);
      await opened;
      return disk.putObject(input);
    } });
    /** Checks something while the store is late, then opens it and gives the answers. */
    const during = async <T>(turns: Promise<T>, check: () => Promise<void>) => {
      const settled = Promise.allSettled([turns]);
      try { await check(); } finally { open(); await settled; }
      return turns;
    };
    return { storage, uploads, open, during };
  }

  /** The server's database, with the time of each query that an authority sends outside a transaction. */
  function watchedDb() {
    const queries: number[] = [];
    const db = new Proxy(server.db, { get: (target, key) => {
      const value = Reflect.get(target, key) as unknown;
      if (key === "select") queries.push(performance.now());
      return typeof value === "function" ? value.bind(target) : value;
    } });
    return { db, queries };
  }

  /** One turn in which the provider sends `calls` at once. Fails with the calls that got no answer by the deadline, or two. */
  async function turn(run: Awaited<ReturnType<typeof task>>, calls: Array<{ tool: string } & FileCall>, deadlineMs = ANSWER_DEADLINE_MS,
    execute: (call: { tool: string; callId: string; arguments: unknown }) => Promise<unknown> = (call) => run.authority.execute(call)): Promise<Answer[]> {
    const id = randomUUID().slice(0, 8);
    const provider = join(server.root, `provider-${id}.mjs`), answersFile = join(server.root, `answers-${id}.jsonl`);
    await writeFile(answersFile, "");
    await writeFile(provider, `#!${process.execPath}
import { createInterface } from 'node:readline';
import { appendFileSync } from 'node:fs';
const send = message => process.stdout.write(JSON.stringify(message) + '\\n');
const calls = ${JSON.stringify(calls)};
const params = { threadId: 'files-thread', turnId: 'files-turn' };
const open = new Set();
for await (const line of createInterface({ input: process.stdin })) {
  const message = JSON.parse(line);
  if (!message.method) {
    appendFileSync(${JSON.stringify(answersFile)}, JSON.stringify({ id: message.id, success: message.result.success, text: message.result.contentItems[0].text }) + '\\n');
    if (!open.delete(message.id) || open.size) continue;
    send({ method: 'item/completed', params: { ...params, item: { id: 'answer', type: 'agentMessage', text: 'All calls are answered.' } } });
    send({ method: 'turn/completed', params: { ...params, turn: { id: params.turnId, status: 'completed' } } });
  } else if (message.method === 'initialize') send({ id: message.id, result: { userAgent: 'scripted-files-provider' } });
  else if (message.method === 'thread/start') send({ id: message.id, result: { thread: { id: params.threadId, sessionId: 'files-session', cwd: message.params.cwd, turns: [] } } });
  else if (message.method === 'turn/start') {
    send({ id: message.id, result: { turn: { id: params.turnId, status: 'inProgress' } } });
    send({ method: 'turn/started', params: { ...params, turn: { id: params.turnId, status: 'inProgress' } } });
    calls.forEach(({ tool, ...args }, index) => {
      open.add('call-' + index);
      send({ id: 'call-' + index, method: 'item/tool/call', params: { ...params, itemId: 'item-' + index, callId: 'call-' + index, tool, arguments: args } });
    });
  } else if (message.id !== undefined) send({ id: message.id, result: {} });
}
`);
    await chmod(provider, 0o700);
    const { companyId, agentId, issueId, runId, workspace } = run.fixture;
    const identity = { companyId, agentId, issueId, runId, sessionId: `session-${id}` };
    const bundle = createRunnerdCodexTransport({
      runnerBinary: defaultCapabilityRunnerdBinary(), codexCommand: provider, codexArgs: [],
      stateDirectory: join(server.root, `runner-${id}`), lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null },
      prpIdentity: { runnerInstanceId: `runner-${id}`, environmentLeaseId: `lease-${id}`, runId, normalizedSessionId: identity.sessionId,
        turnId: `turn-${id}`, itemId: `item-${id}` },
    });
    const input: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: "files-workspace" },
      session: { normalizedSessionId: identity.sessionId, driverKind: "codex_app_server", protocolVersion: 1, lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
      task: { identifier: "FILES-1", title: "Read the files", description: null, prompt: "Read the files.", workMode: "standard" },
      workspace: { cwd: workspace, repoUrl: null, repoRef: null, branchName: null }, provider: { kind: "codex", model: null },
      completionContract: { id: "files-contract", sha256: "digest", schemaVersion: "paperclip.completion-contract.v1",
        contract: { revision: "1", objective: "Read the files", criteria: [{ id: "read", requirement: "Read them" }] } },
      interactionResponses: [], credentialBindings: [],
    };
    const backend = createRunnerdNativeSessionBackend(input, { runnerInstanceId: `runner-${id}`, transportFactory: () => bundle.transport,
      dynamicTools: run.authority.definitions(), dynamicToolHandler: execute });
    const lines = async () => (await readFile(answersFile, "utf8")).split("\n").filter(Boolean).map((line) => JSON.parse(line) as Answer & { id: string });
    const answers = async () => new Map((await lines()).map((answer) => [answer.id, answer]));
    let deadline: ReturnType<typeof setTimeout> | undefined;
    const session = await backend.openSession({ identity, workingDirectory: workspace });
    let ended = "", given = new Map<string, Answer>();
    try {
      const turnEnd = (async () => {
        for await (const { eventType } of session.events()) if (/^turn\.(completed|failed|cancelled|interrupted)$/.test(eventType)) return eventType;
        return "the session's events ended";
      })();
      await session.startTurn({ message: { role: "user", text: "Read the files." } } as never);
      ended = await Promise.race([turnEnd, new Promise<string>((resolve) => { deadline = setTimeout(resolve, deadlineMs, "the turn is still waiting"); })]);
    } finally {
      clearTimeout(deadline);
      given = await answers();
      // A call without an answer also makes this fail: the Runner's state then cannot be saved.
      const closed = await session.close({ reason: "finished" }).then(() => "closed", (error: Error) => `close failed: ${error.message}`);
      const repeated = (await lines()).map((answer) => answer.id).filter((call, index, all) => all.indexOf(call) !== index);
      expect({ unanswered: calls.map((_, index) => `call-${index}`).filter((call) => !given.has(call)), repeated, ended, closed })
        .toEqual({ unanswered: [], repeated: [], ended: "turn.completed", closed: "closed" });
    }
    return calls.map((_, index) => given.get(`call-${index}`)!);
  }

  const files314 = (tool: string, count: number) => Array.from({ length: count }, (_, n) => ({ tool, bytes: 314_000 + n * 5_000, n }));

  it.each([
    ["reads", 1], ["reads", 2], ["finished writes", 1], ["finished writes", 2],
  ] as const)("saves ten concurrent %s after one save and %i download interruptions", async (kind, failures) => {
    const run = await task({ apiToolsEnabled: true });
    const { projectId, runId } = run.fixture;
    const read = () => run.authority.execute({ tool: "call_api", callId: randomUUID(),
      arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: projectId } } });
    await server.db.update(projects).set({ description: "x".repeat(300_000) }).where(eq(projects.id, projectId));
    const first = await read() as { artifact: { byteSize: number } };
    for (let i = 0; i < failures; i++) {
      // No read-ahead: break the connection only after the first chunk has spilled to disk.
      let sent = false;
      const stream = new ReadableStream({
        pull(controller) {
          if (sent) return controller.error(new Error("connection reset"));
          sent = true;
          controller.enqueue(Buffer.alloc(32 * 1024));
        },
      }, { highWaterMark: 0 });
      const network = vi.spyOn(globalThis, "fetch").mockResolvedValueOnce(new Response(stream));
      try { expect(await read()).toMatchObject({ error: "api_transport_failure" }); }
      finally { network.mockRestore(); }
    }
    const [row] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(row!.resultJson).toMatchObject({ apiResponseCaptureBytes: first.artifact.byteSize + failures * RUNNER_API_RESPONSE_MAX_BYTES });
    if (kind === "reads") {
      const answers = await Promise.all(Array.from({ length: 10 }, read)) as { error?: string }[];
      expect(answers.filter(answer => answer.error).map(answer => answer.error)).toEqual([]);
      expect(answers).toMatchObject(Array(10).fill({ ok: true, artifact: { byteSize: first.artifact.byteSize } }));
    } else {
      const answers = await turn(run, files314(run.write, 10));
      expect(ran.map(call => call.n).sort()).toEqual([0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
      expect(answers.map(answer => JSON.parse(answer.text))).toMatchObject(Array(10).fill({ artifact: { artifactId: expect.any(String) } }));
    }
  }, 90_000);

  // Call the authority directly: a single Runner session sends at most ten calls at once.
  function writes(run: Awaited<ReturnType<typeof task>>, count: number, offset = 0) {
    return Array.from({ length: count }, (_, index) => run.authority.execute({
      tool: run.write, callId: randomUUID(), arguments: { bytes: 314_000, n: offset + index },
    }) as Promise<{ artifact?: unknown; responseCaptureError?: string }>);
  }

  it.each(["ten Runner results", "ten large reads", "seventeen results"])(
    "saves %s up to the run limit while another run holds all slots", async kind => {
      const store = lateStore();
      const holder = await task({ storage: store.storage, apiToolsEnabled: true });
      const run = await task({ colleague: holder.fixture });
      const { projectId } = run.fixture;
      await server.db.update(projects).set({ description: "x".repeat(300_000) }).where(eq(projects.id, projectId));
      let pending!: Promise<{ artifact?: unknown }[]>;
      const held = await store.during(Promise.all(writes(holder, SAVING)), async () => {
        await vi.waitFor(() => expect(store.uploads).toHaveLength(SAVING), { timeout: 10_000 });
        const attempts = vi.spyOn(limits, "waitForRunnerApiResponseSlot");
        if (kind === "ten Runner results") {
          pending = turn(run, files314(run.write, 10)).then(answers => answers.map(answer => JSON.parse(answer.text)));
        } else if (kind === "ten large reads") {
          pending = Promise.all(Array.from({ length: 10 }, () => run.authority.execute({
            tool: "call_api", callId: randomUUID(),
            arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: projectId } },
          }) as Promise<{ artifact?: unknown }>));
        } else {
          pending = Promise.all(writes(run, 17));
        }
        // Don't open the store until even the last call has asked for a slot.
        await vi.waitFor(() => expect(attempts).toHaveBeenCalledTimes(kind === "seventeen results" ? 17 : 10), { timeout: 10_000 });
      });
      expect(held.filter(answer => answer.artifact)).toHaveLength(SAVING);
      expect((await pending).filter(answer => answer.artifact)).toHaveLength(kind === "seventeen results" ? 16 : 10);
    }, 90_000,
  );

  // Bring the whole burst to admission before the first locked budget check can finish.
  async function simultaneousWrites(run: Awaited<ReturnType<typeof task>>, count: number) {
    const attempts = vi.spyOn(limits, "waitForRunnerApiResponseSlot");
    const calls = await server.db.transaction(async tx => {
      await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${run.fixture.companyId}`}, 0))`);
      const pending = writes(run, count, 1);
      await vi.waitFor(() => expect(attempts).toHaveBeenCalledTimes(count), { timeout: 10_000 });
      return pending;
    });
    return { attempts, calls };
  }

  it("leaves room for six finished writes beside sixteen from a run waiting on its own save", async () => {
    const store = lateStore();
    const slow = await task({ storage: store.storage });
    const other = await task({ colleague: slow.fixture });
    await server.db.update(heartbeatRuns).set({ resultJson: { apiResponseCaptureBytes: 3 * RUNNER_API_RESPONSE_MAX_BYTES - 20_000_000 } })
      .where(eq(heartbeatRuns.id, slow.fixture.runId));
    await store.during(Promise.all(writes(slow, 1)), async () => {
      await vi.waitFor(() => expect(store.uploads).toHaveLength(1), { timeout: 10_000 });
      const { calls, attempts } = await simultaneousWrites(slow, 16);
      const busy = await store.during(Promise.all(calls), async () => {
        // Two calls take the remaining slots, miss the budget check and rejoin the other fourteen.
        await vi.waitFor(() => expect(attempts).toHaveBeenCalledTimes(18), { timeout: 10_000 });
        const answers = await Promise.all(writes(other, 6));
        expect(answers.filter(answer => answer.artifact)).toHaveLength(6);
      });
      expect(busy.filter(answer => answer.artifact)).toHaveLength(16);
    });
  }, 90_000);

  it("saves all eighteen finished writes when two return after the locked budget check", async () => {
    const run = await task();
    const { runId } = run.fixture;
    // Just over 2 GiB used: only one of the three can reserve before it settles.
    await server.db.update(heartbeatRuns).set({ resultJson: { apiResponseCaptureBytes: 2 * RUNNER_API_RESPONSE_MAX_BYTES + 1 } })
      .where(eq(heartbeatRuns.id, runId));
    const { calls, attempts } = await simultaneousWrites(run, 18);
    const answers = await Promise.all(calls);
    const rejoined = attempts.mock.settledResults.slice(18);
    expect(rejoined.length).toBeGreaterThanOrEqual(2);
    expect(rejoined.filter(result => result.type === "rejected")).toHaveLength(0);
    expect(answers.filter(answer => answer.artifact)).toHaveLength(18);
    expect(answers.filter(answer => answer.responseCaptureError === RUNNER_API_CAPTURE_BUSY)).toHaveLength(0);
  }, 90_000);

  // Each run can fund just one save. Hold its upload and let the rest reach their second slot request.
  async function fillReturns(run: Awaited<ReturnType<typeof task>>, count: number, returning: number) {
    await server.db.update(heartbeatRuns).set({ resultJson: { apiResponseCaptureBytes: 2 * RUNNER_API_RESPONSE_MAX_BYTES + 1 } })
      .where(eq(heartbeatRuns.id, run.fixture.runId));
    const { calls, attempts } = await simultaneousWrites(run, count);
    await vi.waitFor(() => expect(attempts).toHaveBeenCalledTimes(count + returning), { timeout: 10_000 });
    attempts.mockRestore();
    return calls;
  }

  it("saves in a free slot even with all company waits and return places taken", async () => {
    const store = lateStore();
    const first = await task({ storage: store.storage });
    const second = await task({ storage: store.storage, colleague: first.fixture });
    const third = await task({ colleague: first.fixture });
    const pending = [];
    try {
      // One active upload in each run, 16 + 8 ordinary waits and 2 + 1 returns.
      pending.push(...await fillReturns(first, 19, 2));
      pending.push(...await fillReturns(second, 10, 1));
      expect((await Promise.all(writes(third, 1)))[0]).toHaveProperty("artifact");
    } finally {
      store.open();
      await Promise.allSettled(pending);
    }
    expect((await Promise.all(pending)).filter(answer => answer.artifact)).toHaveLength(29);
  }, 90_000);

  it("keeps a free slot across a budget miss if a large read fits neither queue bytes nor return places", async () => {
    const store = lateStore();
    const holders = await Promise.all(Array.from({ length: 3 }, () => task({ storage: store.storage })));
    const run = await task({ storage: store.storage, apiToolsEnabled: true });
    const { companyId, agentId, authority, runId } = run.fixture;
    const body = Buffer.alloc(25 * 1024 * 1024, "a");
    const saved = await server.storage.putFile({ companyId, namespace: "eval", originalFilename: "big.txt", contentType: "text/plain", body });
    const assetId = randomUUID();
    await server.db.insert(assets).values({ id: assetId, companyId, ...saved, createdByAgentId: agentId });
    const pending = [];
    let read!: Promise<unknown>;
    try {
      // Six returns across the server. Four active uploads leave two slots free.
      for (const holder of holders) pending.push(...await fillReturns(holder, 3, 2));
      pending.push(...await fillReturns(run, 1, 0));
      await vi.waitFor(() => expect(store.uploads).toHaveLength(4), { timeout: 10_000 });
      const attempts = vi.spyOn(limits, "waitForRunnerApiResponseSlot");
      read = authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
        operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId }, saveResponse: true,
      } });
      await vi.waitFor(() => expect(attempts).toHaveBeenCalledTimes(2), { timeout: 10_000 });
    } finally {
      store.open();
      await Promise.allSettled(pending);
    }
    expect(await read).toMatchObject({ ok: true, byteSize: body.length });
    expect((await Promise.all(pending)).filter(answer => answer.artifact)).toHaveLength(10);
    const [row] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    expect(row!.resultJson).toMatchObject({ apiResponseCaptureBytes: 2 * RUNNER_API_RESPONSE_MAX_BYTES + 1 + 837_489 + body.length });
  }, 90_000);

  it("leaves the other company slots free while a run waits for its own budget, and ends those waits on stop", async () => {
    const store = lateStore();
    const run = await task({ storage: store.storage });
    const other = await task({ storage: store.storage, colleague: run.fixture });
    const { runId } = run.fixture;
    // Only one more reservation fits. Hold that upload until the other run has both remaining slots.
    const charged = 2 * RUNNER_API_RESPONSE_MAX_BYTES + 1;
    await server.db.update(heartbeatRuns).set({ resultJson: { apiResponseCaptureBytes: charged } }).where(eq(heartbeatRuns.id, runId));
    const answers = await store.during(turn(run, files314(run.write, 3)), async () => {
      await vi.waitFor(() => expect([ran.length, store.uploads.length]).toEqual([3, 1]), { timeout: 10_000 });
      const others = await store.during(turn(other, files314(other.write, SAVING - 1)), async () => {
        await vi.waitFor(() => expect(store.uploads).toHaveLength(SAVING), { timeout: 10_000 });
        expect(run.ended).toHaveLength(0);
        await server.db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || '{"cancelledByUserId":"a-person"}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
        await vi.waitFor(() => expect(run.ended).toHaveLength(2), { timeout: 5_000 });
      });
      expect(others.every(answer => JSON.parse(answer.text).artifact)).toBe(true);
    });
    // The open upload was given up at the stop, too: this store only answers later.
    expect(answers.filter(answer => JSON.parse(answer.text).responseCaptureError === "tool_result_not_saved")).toHaveLength(3);
  }, 90_000);

  it.each([3, 8])("saves each of %i large files read at once, runs each read once, and closes the session", async (count) => {
    const run = await task();
    const calls = files314(run.read, count);
    const answers = await turn(run, calls);
    for (const [index, answer] of answers.entries()) {
      const saved = JSON.parse(answer.text) as { artifact: { artifactId: string; byteSize: number }; readWith: unknown };
      expect({ success: answer.success, saved }).toMatchObject({ success: true, saved: {
        readWith: { tool: "read_tool_result", arguments: { artifactId: saved.artifact.artifactId, offsetBytes: 0 } } } });
      // The saved file holds the whole result of this call.
      const [asset] = await server.db.select().from(assets).where(eq(assets.id, saved.artifact.artifactId));
      const object = await server.storage.getObject(run.fixture.companyId, asset!.objectKey);
      const chunks: Buffer[] = [];
      for await (const chunk of object.stream) chunks.push(Buffer.from(chunk));
      const text = fileText(calls[index]!);
      expect(createHash("sha256").update(JSON.parse(Buffer.concat(chunks).toString()).content).digest("hex"))
        .toBe(createHash("sha256").update(text).digest("hex"));
    }
    expect(ran.map((call) => call.n).sort()).toEqual(calls.map((call) => call.n));
  }, 90_000);

  it("answers three results read at once by a Claude agent, whose limit for one result is 24,000 bytes", async () => {
    const run = await task({ presentation: "claude" });
    const calls = Array.from({ length: 3 }, (_, n) => ({ tool: run.read, bytes: 10_000, n }));
    for (const [index, answer] of (await turn(run, calls)).entries()) {
      const page = JSON.parse(answer.text) as { data: string; responseText: { nextOffsetBytes: number } };
      expect(answer.success).toBe(true);
      expect(page.data).toContain(fileText(calls[index]!).slice(0, 5_000));
      expect(page.responseText.nextOffsetBytes).toBeGreaterThan(5_000);
    }
    expect(ran).toHaveLength(3);
  }, 90_000);

  it("says what happened when a large result cannot be saved: a write has been carried out, a read can ask for less", async () => {
    const run = await task();
    // The company's file store has no room left that may be freed.
    vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
    await server.db.insert(runnerApiResponseReservations).values({ companyId: run.fixture.companyId, runId: run.fixture.runId, reservedBytes: 1 });
    const [read, write] = await turn(run, [{ tool: run.read, bytes: 314_000, n: 0 }, { tool: run.write, bytes: 314_000, n: 1 }]);
    const resultBytes = 837_489;
    const limits = { responseCaptureError: "api_response_company_storage_limit", resultBytes, maxResultBytes: RUNNER_TOOL_RESULT_MAX_BYTES };
    expect({ success: read!.success, ...JSON.parse(read!.text) }).toMatchObject({ success: true, ...limits,
      guidance: expect.stringMatching(/^The tool completed.*837489 bytes.*500000.*could not be saved.*smaller part/) });
    expect({ success: write!.success, ...JSON.parse(write!.text) }).toMatchObject({ success: true, ...limits,
      guidance: expect.stringMatching(/^The action has been carried out.*837489 bytes.*500000.*could not be saved.*Do not repeat it/) });
    // Nothing of the file is in the answer, and nothing ran twice.
    for (const answer of [read!, write!]) expect(answer.text.length).toBeLessThan(1_000);
    expect(ran.map((call) => call.tool).sort()).toEqual(["read_file", "write_file"]);
  }, 90_000);

  it("answers a call that waits for the file store when the run is stopped, before the wait's own limit", async () => {
    const run = await task();
    const { companyId, runId } = run.fixture;
    const held = Array.from({ length: SAVING }, () => acquireRunnerApiResponseSlot(companyId));
    try {
      const answers = turn(run, [{ tool: run.write, bytes: 314_000, n: 0 }]);
      await vi.waitFor(() => expect(ran).toHaveLength(1), { timeout: ANSWER_DEADLINE_MS });
      await server.db.update(heartbeatRuns).set({ resultJson: { cancelledByUserId: "a-person" } }).where(eq(heartbeatRuns.id, runId));
      const [answer] = await answers;
      expect(JSON.parse(answer!.text)).toMatchObject({ responseCaptureError: "tool_result_not_saved",
        guidance: expect.stringMatching(/^The action has been carried out/) });
      expect(ran).toHaveLength(1);
    } finally { for (const release of held) release(); }
  }, 90_000);

  it("answers a call whose upload hangs when the run is stopped", async () => {
    // A store that takes the upload and never finishes it. Like the real ones, it gives up when it is told to.
    const uploads: string[] = [];
    const storage = createStorageService({ ...createLocalDiskStorageProvider(join(server.root, "hanging")),
      putObject: ({ objectKey, signal }) => new Promise((_, reject) => {
        uploads.push(objectKey);
        signal?.addEventListener("abort", () => reject(signal.reason), { once: true });
      }) });
    const run = await task({ storage });
    const answers = turn(run, [{ tool: run.write, bytes: 314_000, n: 0 }]);
    await vi.waitFor(() => expect(uploads).toHaveLength(1), { timeout: ANSWER_DEADLINE_MS });
    await server.db.update(heartbeatRuns).set({ resultJson: { cancelledByUserId: "a-person" } }).where(eq(heartbeatRuns.id, run.fixture.runId));
    const [answer] = await answers;
    expect(JSON.parse(answer!.text)).toMatchObject({ responseCaptureError: "tool_result_not_saved", guidance: expect.stringMatching(/^The action has been carried out/) });
    expect(ran).toHaveLength(1);
  }, 90_000);

  it("keeps waiting for the file store when one look at the run fails", async () => {
    // The looks at the run while a result waits are its only reads then. The first one meets a database that is away.
    let waiting = false, looks = 0;
    const db = new Proxy(server.db, { get: (target, key) => {
      const value = Reflect.get(target, key) as unknown;
      if (key === "select" && waiting) {
        looks += 1;
        if (looks === 1) return () => { throw Object.assign(new Error("connection terminated"), { code: "57P01" }); };
      }
      return typeof value === "function" ? value.bind(target) : value;
    } });
    const run = await task({ db });
    const held = Array.from({ length: SAVING }, () => acquireRunnerApiResponseSlot(run.fixture.companyId));
    try {
      const answers = turn(run, [{ tool: run.read, bytes: 314_000, n: 0 }]);
      await vi.waitFor(() => expect(ran).toHaveLength(1), { timeout: ANSWER_DEADLINE_MS });
      waiting = true;
      await vi.waitFor(() => expect(looks).toBeGreaterThanOrEqual(2), { timeout: ANSWER_DEADLINE_MS });
      waiting = false;
      for (const release of held.splice(0)) release();
      expect(JSON.parse((await answers)[0]!.text)).toMatchObject({ artifact: { artifactId: expect.any(String) } });
    } finally { for (const release of held) release(); }
  }, 90_000);

  it("does not say that an action has been carried out when the tool itself answered with an error", () => {
    const lost = new Error("not saved");
    const text = "x".repeat(RUNNER_TOOL_RESULT_MAX_BYTES);
    for (const result of [{ content: text, error: "The file is locked" }, { content: text, data: { isError: true } }]) {
      expect(unsavedRunnerToolResult(lost, result, { readOnly: false }).guidance).toMatch(/^The tool answered with an error\. .*Inspect the current state before you try again\.$/);
    }
    expect(unsavedRunnerToolResult(lost, { content: text, data: { isError: false } }, { readOnly: false }).guidance).toMatch(/^The action has been carried out/);
  });

  it("leaves a result just under the limit as it is, also beside large ones", async () => {
    const run = await task();
    const small = { bytes: 187_440, n: 9 };
    const answers = await turn(run, [{ tool: run.read, ...small }, ...files314(run.read, 2)]);
    expect(answers[0]!.success).toBe(true);
    expect(Buffer.byteLength(answers[0]!.text)).toBeLessThanOrEqual(RUNNER_TOOL_RESULT_MAX_BYTES);
    expect(Buffer.byteLength(answers[0]!.text)).toBeGreaterThan(RUNNER_TOOL_RESULT_MAX_BYTES - 100);
    const result = JSON.parse(answers[0]!.text) as { content: string; data: { content: Array<{ text: string }> } };
    expect(result.content === fileText(small) && result.data.content[0]!.text === fileText(small)).toBe(true);
  }, 90_000);

  it("names the size and the limit when a tool that does not use the store returns more than one message to the Runner can carry", async () => {
    const run = await task();
    const [answer] = await turn(run, [{ tool: run.read, bytes: 1, n: 0 }], undefined, async () => ({ text: "x".repeat(600_000) }));
    expect(answer!.success).toBe(false);
    expect(JSON.parse(answer!.text)).toMatchObject({ error: { code: "semantic_tool_result_too_large", retryable: false,
      message: expect.stringMatching(/completed, but its result is larger than one tool result can carry \(600011 bytes; the limit is 522240 bytes with its envelope\)\. Do not repeat it/) } });
  }, 90_000);

  /** Several runs of one company, each with its own share of the calls: the Runner passes on at most ten open calls of a session. */
  async function burst(count: number, runs: number, bytes: number, storage: StorageService) {
    const first = await task({ storage });
    const tasks = [first];
    while (tasks.length < runs) tasks.push(await task({ storage, colleague: first.fixture }));
    const calls = tasks.map((run, part) => Array.from({ length: count / runs }, (_, index) => {
      const n = part * (count / runs) + index;
      return { tool: n % 2 ? run.write : run.read, bytes, n };
    }));
    return { calls: calls.flat(), held: () => count - tasks.reduce((sum, run) => sum + run.ended.length, 0),
      start: () => Promise.all(tasks.map((run, part) => turn(run, calls[part]!, 2 * BURST_DEADLINE_MS))).then((answers) => answers.flat()) };
  }

  // A result of a 314,000 byte file has 837,489 bytes, one of a 740,000 byte file 1,973,489: near the most the gateway lets through.
  it.each([
    { count: 40, runs: 4, bytes: 314_000, waiting: 24, bound: "number" },
    { count: 24, runs: 3, bytes: 740_000, waiting: 12, bound: "size" },
  ])("holds only a bounded $bound of $count large results while the file store is late, and answers the others at once", async ({ count, runs, bytes, waiting }) => {
    const store = lateStore();
    const { calls, held, start } = await burst(count, runs, bytes, store.storage);
    const answers = await store.during(start(), async () => {
      await vi.waitFor(() => expect(ran).toHaveLength(count), { timeout: BURST_DEADLINE_MS });
      // One company's share is being saved, the others wait.
      await vi.waitFor(() => expect({ held: held(), uploads: store.uploads.length }).toEqual({ held: SAVING + waiting, uploads: SAVING }), { timeout: BURST_DEADLINE_MS });
    });
    const saved = answers.filter((answer) => JSON.parse(answer.text).artifact);
    expect({ saved: saved.length, uploads: store.uploads.length }).toEqual({ saved: SAVING + waiting, uploads: SAVING + waiting });
    for (const [index, answer] of answers.entries()) {
      expect(answer.success).toBe(true);
      if (saved.includes(answer)) continue;
      expect(JSON.parse(answer.text)).toMatchObject({ responseCaptureError: RUNNER_API_CAPTURE_BUSY,
        guidance: expect.stringMatching(calls[index]!.tool.includes("write_file") ? /^The action has been carried out.*Do not repeat it/ : /^The tool completed.*read it again later/) });
    }
    // Every call ran once.
    expect(ran.map((call) => call.n).sort((a, b) => a - b)).toEqual(calls.map((call) => call.n));
  }, 4 * BURST_DEADLINE_MS);

  it("saves the results of one company while another company's burst fills its own share", async () => {
    const store = lateStore();
    const { held, start } = await burst(40, 4, 314_000, store.storage), other = await task({ storage: store.storage });
    let otherAnswers: Answer[] = [];
    await store.during(start(), async () => {
      await vi.waitFor(() => expect({ held: held() }).toEqual({ held: SAVING + 24 }), { timeout: BURST_DEADLINE_MS });
      const answers = turn(other, files314(other.read, 3), BURST_DEADLINE_MS);
      otherAnswers = await store.during(answers, async () => {
        await vi.waitFor(() => expect({ ran: ran.length, uploads: store.uploads.length }).toEqual({ ran: 43, uploads: 2 * SAVING }), { timeout: BURST_DEADLINE_MS });
        expect(held(), "the burst has kept its share meanwhile").toBe(SAVING + 24);
      });
    });
    expect(otherAnswers.map((answer) => Boolean(JSON.parse(answer.text).artifact))).toEqual([true, true, true]);
  }, 4 * BURST_DEADLINE_MS);

  it("looks at all runs whose results wait with one query a second", async () => {
    const store = lateStore();
    const { db, queries } = watchedDb();
    const runs = [await task({ storage: store.storage, db }), await task({ storage: store.storage, db })];
    await store.during(Promise.all(runs.map((run) => turn(run, files314(run.read, 6)))), async () => {
      await vi.waitFor(() => expect({ ran: ran.length, uploads: store.uploads.length }).toEqual({ ran: 12, uploads: 2 * SAVING }), { timeout: 10_000 });
      queries.length = 0;
      await vi.waitFor(() => expect(queries.at(-1)! - queries[0]!).toBeGreaterThan(1_500), { timeout: 8_000 });
      expect(queries.length).toBeLessThanOrEqual(4);
    });
    expect(store.uploads).toHaveLength(12);
  }, 90_000);

  it.each(["stopped", "taken over"])("saves nothing more for results that wait when their run is %s", async (how) => {
    const store = lateStore();
    const { db, queries } = watchedDb();
    const run = await task({ storage: store.storage, db });
    const { companyId, agentId, issueId, runId } = run.fixture;
    const answers = await store.during(turn(run, files314(run.write, SAVING + 3)), async () => {
      await vi.waitFor(() => expect({ ran: ran.length, uploads: store.uploads.length }).toEqual({ ran: SAVING + 3, uploads: SAVING }), { timeout: 10_000 });
      // Right after a look at the run, so that a place becomes free before the next look.
      queries.length = 0;
      await vi.waitFor(() => expect(queries.length).toBeGreaterThan(0), { timeout: 5_000 });
      if (how === "stopped") {
        await server.db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || '{"cancelledByUserId":"a-person"}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
      } else {
        const [next] = await server.db.insert(heartbeatRuns).values({ companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId } }).returning();
        await server.db.update(issues).set({ executionRunId: next!.id }).where(eq(issues.id, issueId));
      }
    });
    expect(store.uploads).toHaveLength(SAVING);
    expect(await server.db.select().from(runnerApiResponseReservations).where(eq(runnerApiResponseReservations.runId, runId))).toHaveLength(SAVING);
    const unsaved = answers.map((answer) => JSON.parse(answer.text)).filter((answer) => !answer.artifact);
    expect(unsaved).toHaveLength(3);
    for (const answer of unsaved) expect(answer).toMatchObject({ responseCaptureError: "tool_result_not_saved", guidance: expect.stringMatching(/^The action has been carried out/) });
  }, 90_000);

  it.each(["stopped by a person", "recorded for the other company", "working on a task of the other company"])("ends only the waits of a run that is %s while another company's results wait too", async (how) => {
    const store = lateStore();
    const { db, queries } = watchedDb();
    const run = await task({ storage: store.storage, db }), other = await task({ storage: store.storage, db });
    const { companyId, issueId, runId } = run.fixture;
    const moveTo = (company: string) => how === "recorded for the other company"
      ? server.db.update(heartbeatRuns).set({ companyId: company }).where(eq(heartbeatRuns.id, runId))
      : server.db.update(issues).set({ companyId: company }).where(eq(issues.id, issueId));
    // The two share the places as their calls come in. What isn't being saved of this run's results waits.
    let waiting = 0;
    const [answers, otherAnswers] = await store.during(Promise.all([run, other].map((each) => turn(each, files314(each.write, 6)))), async () => {
      await vi.waitFor(() => expect({ ran: ran.length, uploads: store.uploads.length }).toEqual({ ran: 12, uploads: 2 * SAVING }), { timeout: 10_000 });
      waiting = 6 - store.uploads.filter((key) => key.includes(companyId)).length;
      expect(waiting).toBeGreaterThanOrEqual(2);
      if (how === "stopped by a person") {
        // The executor writes this row when it starts a run; a stop needs it.
        await server.db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed" });
        const stopped = await fetch(`${server.apiUrl}/api/heartbeat-runs/${runId}/cancel`, { method: "POST" });
        expect(stopped.ok, await stopped.text()).toBe(true);
      } else await moveTo(other.fixture.companyId);
      try {
        await vi.waitFor(() => expect({ ended: run.ended.length, others: other.ended.length }).toEqual({ ended: waiting, others: 0 }), { timeout: 5_000 });
        // The next look leaves the other company's results waiting too.
        queries.length = 0;
        await vi.waitFor(() => expect(queries.length).toBeGreaterThan(1), { timeout: 5_000 });
        expect(other.ended).toHaveLength(0);
      } finally { if (how !== "stopped by a person") await moveTo(companyId); }
    });
    const unsaved = answers!.map((answer) => JSON.parse(answer.text)).filter((answer) => !answer.artifact);
    // Those that waited, and those whose uploads were under way: on this line they end with the run too.
    expect(unsaved).toHaveLength(6);
    for (const answer of unsaved) expect(answer).toMatchObject({ responseCaptureError: "tool_result_not_saved", guidance: expect.stringMatching(/^The action has been carried out/) });
    expect(otherAnswers!.map((answer) => Boolean(JSON.parse(answer.text).artifact))).toEqual([true, true, true, true, true, true]);
    expect(store.uploads).toHaveLength(12 - waiting);
  }, 90_000);

  it("answers a result that waits in vain when its time is over", async () => {
    const store = lateStore();
    const run = await task({ storage: store.storage });
    const { waitMs } = RUNNER_COMPLETED_RESULT_LIMITS;
    RUNNER_COMPLETED_RESULT_LIMITS.waitMs = 500;
    const answers = await store.during(turn(run, files314(run.read, SAVING + 2)), async () => {
      await vi.waitFor(() => expect(run.ended).toHaveLength(2), { timeout: ANSWER_DEADLINE_MS });
    }).finally(() => { RUNNER_COMPLETED_RESULT_LIMITS.waitMs = waitMs; });
    expect(answers.map((answer) => JSON.parse(answer.text).responseCaptureError ?? "saved").sort()).toEqual([RUNNER_API_CAPTURE_BUSY, RUNNER_API_CAPTURE_BUSY, ...Array(SAVING).fill("saved")]);
  }, 90_000);

  it("lets a read of the API wait beside more results than reads may wait", async () => {
    const store = lateStore();
    const run = await task({ storage: store.storage, apiToolsEnabled: true });
    const { projectId } = run.fixture;
    await server.db.update(projects).set({ description: "x".repeat(32 * 1024) }).where(eq(projects.id, projectId));
    const network = vi.spyOn(globalThis, "fetch");
    let read: Promise<unknown> | undefined;
    await store.during(turn(run, files314(run.read, SAVING + 4)), async () => {
      await vi.waitFor(() => expect({ ran: ran.length, uploads: store.uploads.length }).toEqual({ ran: SAVING + 4, uploads: SAVING }), { timeout: 10_000 });
      read = run.authority.execute({ tool: "call_api", callId: randomUUID(), arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: projectId } } });
      const sent = () => network.mock.calls.findIndex(([url]) => String(url).endsWith(`/api/projects/${projectId}`));
      await vi.waitFor(() => expect(network.mock.settledResults[sent()]?.type).toBe("fulfilled"), { timeout: 1_500, interval: 10 });
    });
    expect(await read).toMatchObject({ ok: true, artifact: { artifactId: expect.any(String) } });
  }, 90_000);
});
