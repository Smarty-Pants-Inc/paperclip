import { createHash, randomUUID } from "node:crypto";
import { existsSync } from "node:fs";
import { chmod, readFile, writeFile } from "node:fs/promises";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import { agents, assets, heartbeatRuns, runnerApiResponseReservations } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createRunnerdNativeSessionBackend } from "../../../../packages/paperclip-runner/src/backends/codex-native-backend.js";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createRunnerdCodexTransport, defaultCapabilityRunnerdBinary } from "../../vendor/paperclip-runner/index.js";
import { buildPaperclipRuntimeMcpServers } from "../heartbeat/run-preparation.js";
import { createAssignedMcpTools, getAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { acquireRunnerApiResponseSlot, RUNNER_API_CAPTURE_BUSY, RUNNER_API_RESPONSE_MAX_BYTES, RUNNER_COMPLETED_RESULT_WAIT_MS,
  waitForRunnerApiResponseSlot } from "./runner-api-response-limits.js";
import { RUNNER_TOOL_RESULT_MAX_BYTES } from "./runner-tool-results.js";

// A tool call whose large result must first be saved is always answered. The server, its tool gateway, its file
// store, the session driver and the Runner are the real ones, and the tools come from an MCP server over HTTP. Only the
// provider process is scripted: it sends a batch of calls at once, waits for all their answers, and writes them down.
const ANSWER_DEADLINE_MS = 20_000;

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
  afterEach(() => vi.unstubAllEnvs());

  /** A running task whose agent holds a connection to the file server, with the tools the run gets from it. */
  async function task(presentation?: "claude") {
    const fixture = await server.fixture({ apiToolsEnabled: false });
    const api = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "content-type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      const text = await response.text();
      expect(response.ok, `${method} ${path}: ${text.slice(0, 500)}`).toBe(true);
      return JSON.parse(text);
    };
    const connection = await api("POST", `/companies/${fixture.companyId}/tools/connections`, { name: "Files", transport: "mcp_remote",
      authKind: "none", transportConfig: { url: `http://127.0.0.1:${(files.address() as AddressInfo).port}/mcp` } });
    await api("POST", `/tool-connections/${connection.id}/catalog/refresh`);
    const { catalog } = await api("GET", `/tool-connections/${connection.id}/catalog`) as { catalog: Array<{ id: string; status: string }> };
    await api("POST", `/companies/${fixture.companyId}/tools/apps/${connection.id}/finish`, { access: { agentIds: [fixture.agentId] },
      enabledCatalogEntryIds: catalog.map((entry) => entry.id),
      reviewedCatalogEntryIds: catalog.filter((entry) => entry.status === "quarantined").map((entry) => entry.id) });
    const [agent] = await server.db.select().from(agents).where(eq(agents.id, fixture.agentId));
    const [gateway] = await buildPaperclipRuntimeMcpServers({ db: server.db, agent: agent!, runId: fixture.runId });
    const assignedMcpTools = await createAssignedMcpTools({
      gateway: getAssignedMcpGateway(server.db), gatewayPublicId: /\/mcp\/gateways\/([\w-]+)/.exec(JSON.stringify(gateway))![1]!,
      bearerToken: /pcgw_[\w.-]+/.exec(JSON.stringify(gateway))![0], companyId: fixture.companyId, agentId: fixture.agentId,
      issueId: fixture.issueId, discoveryAdmission: { wait: true },
    });
    const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, assignedMcpTools,
      ...(presentation ? { assignedToolResultPresentation: presentation } : {}) });
    const named = (tool: string) => String(assignedMcpTools.definitions().find((definition) => String(definition.name).includes(tool))!.name);
    return { fixture, authority, read: named("read_file"), write: named("write_file") };
  }

  /** One turn in which the provider sends `calls` at once. Fails with the calls that got no answer by the deadline. */
  async function turn(run: Awaited<ReturnType<typeof task>>, calls: Array<{ tool: string } & FileCall>): Promise<Answer[]> {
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
    if (!open.delete(message.id)) continue;
    appendFileSync(${JSON.stringify(answersFile)}, JSON.stringify({ id: message.id, success: message.result.success, text: message.result.contentItems[0].text }) + '\\n');
    if (open.size) continue;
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
      dynamicTools: run.authority.definitions(), dynamicToolHandler: (call) => run.authority.execute(call) });
    const answers = async () => new Map((await readFile(answersFile, "utf8")).split("\n").filter(Boolean)
      .map((line) => JSON.parse(line) as Answer & { id: string }).map((answer) => [answer.id, answer]));
    let deadline: ReturnType<typeof setTimeout> | undefined;
    const session = await backend.openSession({ identity, workingDirectory: workspace });
    let ended = "", given = new Map<string, Answer>();
    try {
      const turnEnd = (async () => {
        for await (const { eventType } of session.events()) if (/^turn\.(completed|failed|cancelled|interrupted)$/.test(eventType)) return eventType;
        return "the session's events ended";
      })();
      await session.startTurn({ message: { role: "user", text: "Read the files." } } as never);
      ended = await Promise.race([turnEnd, new Promise<string>((resolve) => { deadline = setTimeout(resolve, ANSWER_DEADLINE_MS, "the turn is still waiting"); })]);
    } finally {
      clearTimeout(deadline);
      given = await answers();
      // A call without an answer also makes this fail: the Runner's state then cannot be saved.
      const closed = await session.close({ reason: "finished" }).then(() => "closed", (error: Error) => `close failed: ${error.message}`);
      expect({ unanswered: calls.map((_, index) => `call-${index}`).filter((call) => !given.has(call)), ended, closed })
        .toEqual({ unanswered: [], ended: "turn.completed", closed: "closed" });
    }
    return calls.map((_, index) => given.get(`call-${index}`)!);
  }

  const files314 = (tool: string, count: number) => Array.from({ length: count }, (_, n) => ({ tool, bytes: 314_000 + n * 5_000, n }));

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
    const run = await task("claude");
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
    const held = [acquireRunnerApiResponseSlot(companyId), acquireRunnerApiResponseSlot(companyId)];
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

  it("lets a completed action's result wait beside the reads that may wait, and only up to its limit", async () => {
    expect(RUNNER_COMPLETED_RESULT_WAIT_MS).toBe(30_000);
    vi.useFakeTimers();
    const held = [acquireRunnerApiResponseSlot("busy"), acquireRunnerApiResponseSlot("busy")];
    try {
      const { signal } = new AbortController();
      const results = Array.from({ length: 12 }, () => waitForRunnerApiResponseSlot("busy", signal, undefined, true));
      const settled = Promise.allSettled(results.slice(1));
      const read = waitForRunnerApiResponseSlot("busy", signal);
      held.shift()!();
      held.push(await results[0]!);
      const expired = expect(read).rejects.toMatchObject({ code: RUNNER_API_CAPTURE_BUSY });
      await vi.advanceTimersByTimeAsync(RUNNER_COMPLETED_RESULT_WAIT_MS);
      await expired;
      expect((await settled).map((result) => result.status === "rejected" && result.reason.code)).toEqual(Array(11).fill(RUNNER_API_CAPTURE_BUSY));
    } finally {
      for (const release of held) release();
      vi.useRealTimers();
    }
  });
});
