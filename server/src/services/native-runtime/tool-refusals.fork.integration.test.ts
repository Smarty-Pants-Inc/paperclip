import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { join } from "node:path";
import { and, eq, like } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, assets, companyMemberships, heartbeatRuns, issueComments, issues, plugins, projects, toolRuntimeMetricCounters as counters } from "@paperclipai/db";
import { pluginAppSlug, type PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { aiConnectionService } from "../ai-connections.js";
import { createDeliveryWorkCoordinator } from "../delivery-work-coordinator.js";
import { buildPaperclipRuntimeMcpServers } from "../heartbeat/run-preparation.js";
import { RUNNER_API_COMPLETED_ACTION } from "../recovery-effect-receipts.js";
import { reserveSteeredIdentity } from "../run-identity.js";
import { setPluginConnectorWorkers } from "../plugin-connector-runtime.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { toolAccessService } from "../tool-access.js";
import { registerToolRefusalRetentionWork } from "../tool-refusals.js";
import { createArtifactInstaller } from "./artifact-transfer.js";
import { CALL_TOOL, createAssignedMcpTools, getAssignedMcpGateway, SEARCH_TOOL } from "./assigned-mcp-tools.js";
import { createLocalAgentJwt } from "../../agent-auth-jwt.js";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { SessionAuthorityEpoch } from "./native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { acquireRunnerApiResponseSlot } from "./runner-api-response-limits.js";

const report = "GET /api/companies/{companyId}/telemetry/tool-refusals";
const project = "GET /api/projects/{id}";
const download = "GET /api/assets/{assetId}/content";
const upload = "POST /api/companies/{companyId}/issues/{issueId}/attachments";
const today = () => new Date().toISOString().slice(0, 10);

describe("daily tool refusals through the runner and authenticated HTTP", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  type Fixture = Awaited<ReturnType<typeof server.fixture>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer();
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
  });

  async function anotherRun({ companyId, agentId, projectId, authority }: Fixture) {
    const issueId = randomUUID(), runId = randomUUID();
    await server.db.insert(issues).values({ id: issueId, companyId, projectId, title: "Check files",
      status: "in_progress", assigneeAgentId: agentId });
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running",
      runtimeMode: "native", nativeIssueId: issueId, contextSnapshot: { issueId } });
    await server.db.update(issues).set({ executionRunId: runId }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    return new PaperclipRunnerToolAuthority(server.db, { ...authority.binding, issueId, runId });
  }

  function api(authority: PaperclipRunnerToolAuthority, operationId: string, args: object = {}) {
    return authority.execute({ tool: "call_api", callId: randomUUID(), arguments: { operationId, ...args } });
  }

  function get(actor: Fixture, companyId: string, query: string, route = "tool-refusals") {
    const token = createLocalAgentJwt(actor.agentId, actor.companyId, "paperclip_runner", actor.runId);
    return fetch(`${server.apiUrl}/api/companies/${companyId}/telemetry/${route}?${query}`, {
      headers: { authorization: `Bearer ${token}` },
    });
  }

  it("counts calls and distinct runs per group, without storing inputs or identities", async () => {
    const fixture = await server.fixture();
    const { authority: first, companyId, issueId, binaryArtifactId } = fixture;
    const second = await anotherRun(fixture);
    const reader = await anotherRun(fixture);
    const rows = () => server.db.select().from(counters).where(eq(counters.companyId, companyId));
    const day = today();
    const held = [acquireRunnerApiResponseSlot(companyId), acquireRunnerApiResponseSlot(companyId)];
    try {
      const busy = () => api(first, download, { pathParams: { assetId: binaryArtifactId }, saveResponse: true });
      for (const result of await Promise.all([busy(), busy()])) {
        expect(result).toMatchObject({ ok: false, error: "api_response_capture_busy", status: null });
      }
    } finally {
      held.forEach(release => release());
    }
    for (const authority of [first, second]) {
      expect(await api(authority, project, { pathParams: { id: randomUUID() } })).toMatchObject({ ok: false, status: 404 });
    }
    expect(await api(first, upload, { pathParams: { issueId }, files: [{ artifactId: binaryArtifactId }] }))
      .toMatchObject({ ok: false, status: 422, data: { error: expect.stringContaining("Unsupported file type") } });
    expect(await rows()).toEqual([]);
    await Promise.all([second.close(), first.close(), first.close()]);
    const catalog = await reader.execute({ tool: "search_api", callId: randomUUID(), arguments: { query: report } });
    const { results } = catalog as { results: { operationId: string; authorization: unknown }[] };
    expect(results.find(entry => entry.operationId === report)?.authorization).toEqual({ actor: "board_or_agent" });
    const expected = [
      { tool: "call_api", route: download, status: null, code: "api_response_capture_busy", calls: 2, runs: 1 },
      { tool: "call_api", route: project, status: 404, code: "other", calls: 2, runs: 2 },
      { tool: "call_api", route: upload, status: 422, code: "other", calls: 1, runs: 1 },
    ];
    const response = await api(reader, report, { query: { day } });
    expect(response).toMatchObject({ ok: true, status: 200 });
    expect((response as { data: unknown }).data).toEqual({ day, groups: expected });
    const stored = await rows();
    expect(stored).toHaveLength(6);
    for (const { agentId, issueId, runId } of [first.binding, second.binding, reader.binding]) {
      for (const id of [agentId, issueId, runId, binaryArtifactId]) expect(JSON.stringify(stored)).not.toContain(id);
    }
    expect(JSON.stringify(stored)).not.toContain("Unsupported file type");
    await reader.close();
    expect(await rows()).toEqual(stored);
    const foreign = await server.fixture();
    expect((await get(foreign, companyId, `day=${day}`)).status).toBe(403);
    expect(await api(foreign.authority, report, { query: { day } })).toMatchObject({ data: { day, groups: [] } });
    await foreign.authority.close();
  }, 60_000);

  it("counts thrown and returned refusals without copying a proposed route", async () => {
    const fixture = await server.fixture();
    const { authority, companyId } = fixture;
    const day = today();
    await expect(api(authority, "GET /api/projects/" + fixture.projectId)).rejects.toMatchObject({ status: 404 });
    expect(await authority.execute({ tool: "get_task", callId: randomUUID(), arguments: {} }))
      .toMatchObject({ outcome: "failed", code: "runner_bridge_invalid_arguments" });
    await authority.close();
    const response = await get(fixture, companyId, `day=${day}`);
    expect(await response.json()).toEqual({ day, groups: [
      { tool: "call_api", route: null, status: 404, code: "other", calls: 1, runs: 1 },
      { tool: "get_task", route: "GET /api/issues/{id}", status: null, code: "runner_bridge_invalid_arguments", calls: 1, runs: 1 },
    ] });
  });

  it("counts a repeated request stopped before dispatch, and drains calls already in progress", async () => {
    const fixture = await server.fixture();
    const { authority, companyId, runId } = fixture;
    const day = today();
    const epoch = new SessionAuthorityEpoch(runId, authority);
    const invalid = () => epoch.execute({ tool: "call_api", callId: randomUUID(),
      arguments: { operationId: report, query: { day: "not-a-day" } } });
    expect(await invalid()).toMatchObject({ ok: false, status: 400 });
    expect(await invalid()).toMatchObject({ ok: false, status: 400 });
    await expect(invalid()).rejects.toMatchObject({ status: 400 });
    const pending = api(authority, project, { pathParams: { id: randomUUID() } });
    const close = authority.close();
    expect(await pending).toMatchObject({ ok: false, status: 404 });
    await close;
    const response = await get(fixture, companyId, `day=${day}`);
    expect(await response.json()).toEqual({ day, groups: [
      { tool: "call_api", route: report, status: 400, code: "other", calls: 3, runs: 1 },
      { tool: "call_api", route: project, status: 404, code: "other", calls: 1, runs: 1 },
    ] });
  });

  it("counts identical calls that were accepted before the close, also the one still waiting for the first", async () => {
    const fixture = await server.fixture();
    const { authority, companyId, runId } = fixture;
    const day = today();
    const epoch = new SessionAuthorityEpoch(runId, authority);
    const id = randomUUID();
    const read = () => epoch.execute({ tool: "call_api", callId: randomUUID(), arguments: { operationId: project, pathParams: { id } } });
    const accepted = [read(), read(), read()];
    epoch.revoke();
    await expect(read()).rejects.toThrow("native_tool_authority_epoch_revoked");
    for (const result of await Promise.all(accepted)) expect(result).toMatchObject({ ok: false, status: 404 });
    await authority.close();
    expect(await (await get(fixture, companyId, `day=${day}`)).json()).toEqual({ day, groups: [
      { tool: "call_api", route: project, status: 404, code: "other", calls: 3, runs: 1 },
    ] });
  });

  it("counts a refusal that recovery finds, once, and not an answer it replays or a call that was cut off", async () => {
    const fixture = await server.fixture({ conversation: true });
    const { companyId, issueId, runId, artifactId, workspace } = fixture;
    const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, workspaceRoot: workspace });
    const epoch = new SessionAuthorityEpoch(runId, authority);
    const day = today();
    const recover = (tool: string, args: object, callId = randomUUID()) => epoch.recover({ tool, callId, arguments: args }, "earlier_controller");
    const [asset] = await server.db.select().from(assets).where(eq(assets.id, artifactId));
    // The file never arrived, the document has another base, and the document to read isn't there.
    expect(await recover("download_artifact", { artifactId, byteSize: asset!.byteSize, sha256: asset!.sha256, destination: "not-there.txt" }))
      .toMatchObject({ isError: true, result: { outcome: "failed", error: "artifact_install_missing" } });
    const document = { key: "plan", title: "Plan", body: "One", changeSummary: null };
    const write = { ...document, baseRevisionId: randomUUID(), idempotencyKey: "stale" };
    expect(await recover("write_document", write)).toMatchObject({ isError: true, result: { success: false } });
    expect(await recover("read_document", { key: "absent" })).toMatchObject({ isError: true, result: { success: false } });
    // Neither of these is a refusal: a write that goes through, its saved answer, and a call without any receipt.
    const first = { ...document, baseRevisionId: null, idempotencyKey: "first" };
    expect(await recover("write_document", first)).not.toHaveProperty("isError");
    expect(await recover("write_document", first)).not.toHaveProperty("isError");
    expect(await recover("report_progress", { body: "Halfway", idempotencyKey: "cut-off" }))
      .toMatchObject({ isError: true, result: { error: { code: "tool_call_interrupted_by_restart" } } });
    // While another person's message is on its way into the turn, it is open whose run it is, and a read is refused with that.
    const messageId = randomUUID();
    await server.db.insert(issueComments).values({ id: messageId, companyId, issueId, authorUserId: randomUUID(), body: "Go on" });
    expect(await reserveSteeredIdentity(server.db, { companyId, runId, issueId, messageId })).toMatchObject({ status: "pending" });
    expect(await recover("list_documents", {})).toMatchObject({ isError: true, result: { success: false } });
    await authority.close();
    const reader = { ...fixture, runId: (await anotherRun(fixture)).binding.runId };
    expect(await (await get(reader, companyId, `day=${day}`)).json()).toEqual({ day, groups: [
      { tool: "download_artifact", route: null, status: null, code: "other", calls: 1, runs: 1 },
      { tool: "list_documents", route: null, status: 409, code: "other", calls: 1, runs: 1 },
      { tool: "read_document", route: null, status: null, code: "other", calls: 1, runs: 1 },
      { tool: "write_document", route: null, status: 409, code: "other", calls: 1, runs: 1 },
    ] });
  }, 60_000);

  /** The way to the server, over a real connection that is cut in place of each answer that `lost` names. */
  async function connection(lost: (request: string) => boolean) {
    const http = createServer(async (req, res) => {
      const body: Buffer[] = [];
      for await (const chunk of req) body.push(chunk as Buffer);
      const { host: _host, connection: _connection, "content-length": _length, ...headers } = req.headers;
      const answer = await fetch(server.apiUrl + req.url, { method: req.method, headers: headers as Record<string, string>,
        ...(body.length ? { body: Buffer.concat(body) } : {}) });
      const bytes = Buffer.from(await answer.arrayBuffer());
      if (lost(`${req.method} ${req.url}`)) { res.destroy(); return; }
      res.writeHead(answer.status, { "content-type": answer.headers.get("content-type") ?? "text/plain" }).end(bytes);
    });
    await new Promise<void>(resolve => http.listen(0, "127.0.0.1", resolve));
    return { apiUrl: `http://127.0.0.1:${(http.address() as AddressInfo).port}`,
      close: () => { http.closeAllConnections(); return new Promise(resolve => http.close(resolve)); } };
  }

  it("counts no write whose answer got lost, but each read that failed and each write that was refused or never sent", async () => {
    const fixture = await server.fixture();
    const { companyId, agentId, issueId, runId, projectId } = fixture;
    const day = today();
    const create = "POST /api/companies/{companyId}/projects";
    let cut = true;
    const line = await connection(() => cut);
    try {
      const through = (run: string) => new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId: run, apiUrl: line.apiUrl });
      const authority = through(runId);
      const write = { tool: "call_api", callId: randomUUID(), arguments: { operationId: create, body: { name: "By API" } } };
      expect(await authority.execute(write)).toMatchObject({ ok: false, error: "api_transport_failure", outcome: "unknown" });
      expect(await authority.execute(write)).toMatchObject({ ok: false, error: "api_transport_failure", outcome: "unknown" });
      await expect(authority.execute({ tool: "create_project", callId: randomUUID(), arguments: { name: "By tool", idempotencyKey: "one" } }))
        .rejects.toThrow("fetch failed");
      // The server has done both.
      const made = await server.db.select({ name: projects.name }).from(projects).where(eq(projects.companyId, companyId));
      expect(made.map(row => row.name).sort()).toEqual(["Aurora", "By API", "By tool"]);
      expect(await api(authority, project, { pathParams: { id: projectId } })).toMatchObject({ error: "api_transport_failure", outcome: "read_failed" });
      await expect(authority.execute({ tool: "list_projects", callId: randomUUID(), arguments: { limit: 10 } })).rejects.toThrow("fetch failed");
      cut = false;
      expect(await api(authority, create, { body: { name: "" } })).toMatchObject({ ok: false, status: 400 });
      await authority.close();

      // The server went away before it noted that the first write was done. The next run of the task may not repeat it.
      await server.db.delete(activityLog).where(and(eq(activityLog.runId, runId), eq(activityLog.action, RUNNER_API_COMPLETED_ACTION)));
      await server.db.update(heartbeatRuns).set({ status: "failed", finishedAt: new Date() }).where(eq(heartbeatRuns.id, runId));
      const retryId = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: retryId, companyId, agentId, status: "running", runtimeMode: "native",
        nativeIssueId: issueId, retryOfRunId: runId, contextSnapshot: { issueId } });
      await server.db.update(issues).set({ executionRunId: retryId }).where(eq(issues.id, issueId));
      const retry = through(retryId);
      expect(await api(retry, create, { body: { name: "By API" } }))
        .toMatchObject({ ok: false, error: "api_outcome_unknown", outcome: "unknown", priorRunId: runId });
      await retry.close();
      const reader = { ...fixture, runId: retryId };
      expect(await (await get(reader, companyId, `day=${day}`)).json()).toEqual({ day, groups: [
        { tool: "call_api", route: project, status: null, code: "api_transport_failure", calls: 1, runs: 1 },
        { tool: "call_api", route: create, status: 400, code: "other", calls: 1, runs: 1 },
        { tool: "call_api", route: create, status: null, code: "api_outcome_unknown", calls: 1, runs: 1 },
        { tool: "list_projects", route: null, status: null, code: "other", calls: 1, runs: 1 },
      ] });
    } finally {
      await line.close();
    }
  }, 60_000);

  it("counts no picture or file that may be there all the same, but each one that was refused", async () => {
    const fixture = await server.fixture({ conversation: true });
    const { companyId, agentId, issueId, runId, artifactId, workspace } = fixture;
    const responsibleUserId = fixture.responsibleUserId!;
    const day = today();
    await server.db.update(issues).set({ conversationAgentId: null, conversationUserId: null, conversationState: null }).where(eq(issues.id, issueId));
    const account = await aiConnectionService(server.db).save(companyId, responsibleUserId, { provider: "openai", method: "api_key",
      name: "OpenAI", ownership: "shared", apiKey: "sk-made-up", agentIds: [], allAgents: true } as never, "sk-made-up");
    const imageGeneration = { connectionId: account.connectionId, grantId: account.grantId };
    await server.db.update(heartbeatRuns).set({ contextSnapshot: { issueId, aiConnection: { ...imageGeneration, provider: "openai",
      method: "api_key", mode: "shared", responsibleUserId } } }).where(eq(heartbeatRuns.id, runId));
    // The machine with the agent's files is gone while it puts a file in place; before, it says that another file is there.
    let gone = true;
    const installRemoteArtifact = createArtifactInstaller(workspace, { execute: async input => {
      const committing = JSON.parse(input.args!.at(-1)!).phase === "commit";
      if (committing && gone) throw new Error("connection lost");
      return { exitCode: committing ? 1 : 0, signal: null, timedOut: false, stdout: committing ? "" : "ok",
        stderr: committing ? "artifact_install_conflict" : "", pid: null, startedAt: null };
    } });
    const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, workspaceRoot: workspace,
      executionTargetKind: "remote", installRemoteArtifact, imageGeneration });
    const [asset] = await server.db.select().from(assets).where(eq(assets.id, artifactId));
    const file = () => authority.execute({ tool: "download_artifact", callId: randomUUID(),
      arguments: { artifactId, byteSize: asset!.byteSize, sha256: asset!.sha256, destination: "sample-copy.txt" } });
    await expect(file()).rejects.toThrow("artifact_install_unconfirmed");
    gone = false;
    await expect(file()).rejects.toThrow("artifact_install_conflict");

    // OpenAI takes its time, loses its answer, and refuses.
    const fetchActual = globalThis.fetch;
    let answer: (response: Promise<Response>) => void = () => undefined;
    const asked: (() => void)[] = [];
    const network = vi.spyOn(globalThis, "fetch").mockImplementation((url, init) => String(url).startsWith("https://api.openai.com/")
      ? new Promise<Response>(resolve => { answer = resolve; asked.shift()?.(); }) : fetchActual(url, init));
    try {
      const draw = async (callId: string, reply: () => Promise<Response>, meanwhile = async () => {}) => {
        const sent = new Promise<void>(resolve => asked.push(resolve));
        const call = authority.execute({ tool: "generate_image", callId, arguments: { prompt: "A cake" } });
        const settled = call.catch((error: unknown) => error);
        await Promise.race([sent, settled]);
        await meanwhile();
        answer(reply());
        return settled;
      };
      const callId = randomUUID();
      expect(await draw(callId, () => Promise.reject(new TypeError("fetch failed")), () => expect(
        authority.execute({ tool: "generate_image", callId, arguments: { prompt: "A cake" } })).rejects.toMatchObject({ code: "semantic_tool_outcome_unknown" })))
        .toMatchObject({ status: 400, message: expect.stringContaining("may have been billed") });
      expect(await draw(randomUUID(), async () => Response.json({ error: { message: "Not this picture" } }, { status: 400 })))
        .toMatchObject({ status: 400, message: expect.stringContaining("Not this picture") });
    } finally {
      network.mockRestore();
    }
    await authority.close();
    const reader = { ...fixture, agentId, runId: (await anotherRun(fixture)).binding.runId };
    expect(await (await get(reader, companyId, `day=${day}`)).json()).toEqual({ day, groups: [
      { tool: "download_artifact", route: null, status: null, code: "other", calls: 1, runs: 1 },
      { tool: "generate_image", route: null, status: 400, code: "other", calls: 1, runs: 1 },
    ] });
  }, 60_000);

  it("deletes the rows of a day 90 days after it, and nothing else that the table holds", async () => {
    const { companyId, authority } = await server.fixture();
    const other = await server.fixture();
    const dayMs = 86_400_000;
    const ago = (days: number) => new Date(Date.parse(today()) - days * dayMs);
    await server.db.insert(counters).values([
      ...[0, 90, 91, 400].map(days => ({ companyId, metric: "refusal:calls:[]", bucketStartAt: ago(days), count: 1 })),
      { companyId, metric: "audit_write_failed", bucketStartAt: ago(400), count: 1 },
      { companyId: other.companyId, metric: "refusal:runs:[]", bucketStartAt: ago(91), count: 1 },
    ]);
    const errors: unknown[] = [];
    const coordinator = createDeliveryWorkCoordinator({ owner: server.db, canRun: () => true, onError: error => errors.push(error) });
    try {
      await registerToolRefusalRetentionWork(coordinator, server.db, () => true).ready;
      const left = async (id: string) => (await server.db.select().from(counters).where(eq(counters.companyId, id))
        .orderBy(counters.metric, counters.bucketStartAt)).map(row => [row.metric, row.bucketStartAt]);
      expect(await left(companyId)).toEqual([
        ["audit_write_failed", ago(400)], ["refusal:calls:[]", ago(90)], ["refusal:calls:[]", ago(0)],
      ]);
      expect(await left(other.companyId)).toEqual([]);
      // It sleeps until the oldest row is due, at the end of today.
      expect(new Date(coordinator.nextWakeAt()!)).toEqual(ago(-1));
      expect(errors).toEqual([]);
    } finally {
      await coordinator.stop();
      await authority.close();
      await other.authority.close();
    }
  });

  it("drops a failed batch as a whole and still returns the original tool result", async () => {
    const fixture = await server.fixture();
    const { authority, companyId } = fixture;
    const missing = (run: PaperclipRunnerToolAuthority) => api(run, project, { pathParams: { id: randomUUID() } });
    expect(await missing(authority)).toMatchObject({ status: 404 });
    await authority.close();
    // Force a real integer overflow on the last counter in the next upsert.
    const changed = await server.db.update(counters).set({ count: 2147483647 }).where(and(
      eq(counters.companyId, companyId), like(counters.metric, "refusal:runs:%"))).returning();
    expect(changed).toHaveLength(1);
    const rows = () => server.db.select().from(counters).where(eq(counters.companyId, companyId)).orderBy(counters.metric);
    const before = await rows();
    const next = await anotherRun(fixture);
    expect(await missing(next)).toMatchObject({ ok: false, status: 404 });
    await next.close();
    expect(await rows()).toEqual(before);
  });

  it.each(["direct", "on demand"])("counts plugin replies separately from gateway errors (%s)", async mode => {
    const fixture = await server.fixture();
    const { companyId, agentId, runId, issueId } = fixture;
    const actor = { actorType: "user" as const, actorId: randomUUID() };
    await server.db.insert(companyMemberships).values({ companyId, principalId: actor.actorId,
      principalType: "user", status: "active", membershipRole: "admin" });
    const manifest: PaperclipPluginManifestV1 = {
      id: mode === "direct" ? "example.direct" : "example.ondemand", apiVersion: 1, version: "1.0.0",
      displayName: "Inventory", description: "Inventory connector", author: "Tests", categories: ["connector"],
      capabilities: ["connectors.provide"], entrypoints: { worker: "worker.cjs" },
      apps: [{ schemaVersion: 1, slug: "inventory", name: "Inventory", description: "Inspect stock",
        categories: ["developer"], branding: { logoUrl: "/brands/apps/api-key-generic.svg" }, urlPatterns: [],
        methods: [{ key: "none", transport: "plugin", auth: "none", ownershipModes: ["customer"],
          whenToUse: "No sign-in.", guidanceMd: "No setup.", riskTier: "S1",
          tools: { kind: "static", list: (["read", "write"] as const).map(risk => ({
            name: risk === "read" ? "check_stock" : "move_stock", description: "Work with stock.", risk, timeoutMs: 1_000,
            parametersSchema: { type: "object", properties: { answer: { type: "object" } } } })) } }] }],
    };
    const [plugin] = await server.db.insert(plugins).values({ pluginKey: manifest.id, packageName: `@test/${manifest.id}`,
      version: manifest.version, manifestJson: manifest, status: "ready" }).returning();
    const entrypointPath = join(server.root, manifest.entrypoints.worker);
    await writeFile(entrypointPath, `
      require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
        const { id, method, params } = JSON.parse(line);
        const result = method === "initialize" ? { ok: true, supportedMethods: ["executeTool"] }
          : method === "executeTool" ? params.parameters.answer : {};
        if (!result) return;
        console.log(JSON.stringify({ jsonrpc: "2.0", id, result }));
        if (method === "shutdown") process.exit(0);
      });
    `);
    const workers = createPluginWorkerManager();
    vi.stubEnv("PAPERCLIP_API_URL", server.apiUrl);
    setPluginConnectorWorkers(workers);
    try {
      await workers.startWorker(plugin.id, { entrypointPath, manifest, config: {}, apiVersion: 1,
        instanceInfo: { instanceId: "test", hostVersion: "1.0.0" }, hostHandlers: {} });
      const access = toolAccessService(server.db);
      const app = await access.connectGalleryApp(companyId, {
        galleryKey: pluginAppSlug(manifest.id, "inventory"), connectionMethodKey: "none",
      }, actor);
      await access.finishGalleryAppConnection(companyId, app.connectionId, {
        enabledCatalogEntryIds: app.catalog.map(entry => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: [agentId] },
      }, actor);
      const [agent] = await server.db.select().from(agents).where(eq(agents.id, agentId));
      const [binding] = await buildPaperclipRuntimeMcpServers({ db: server.db, agent, runId });
      const direct = mode === "direct";
      const assignedMcpTools = await createAssignedMcpTools({ gateway: getAssignedMcpGateway(server.db),
        gatewayPublicId: binding.url.split("/").at(-1)!, bearerToken: binding.token, companyId, agentId, issueId,
        delivery: direct ? undefined : "on_demand" });
      const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, assignedMcpTools });
      const tools = direct ? assignedMcpTools.definitions() : (await authority.execute({
        tool: SEARCH_TOOL, callId: randomUUID(), arguments: { query: "stock" },
      }) as { tools: { name: string }[] }).tools;
      const invoke = (answer?: object, action = "check_stock") => {
        const name = String(tools.find(tool => String(tool.name).includes(action))!.name);
        return authority.execute({ callId: randomUUID(), tool: direct ? name : CALL_TOOL,
          arguments: direct ? { answer } : { name, arguments: { answer } } });
      };
      const day = today();
      for (const reply of [
        { ok: false, code: "stock_reserved" },
        { ok: false, details: { code: "private_bin" } },
        { outcome: "failed", reasonCode: "tool_timeout" },
        { ok: false, code: "runner_bridge_invalid_arguments" },
      ]) {
        expect(await invoke({ ...reply, content: "Unavailable" })).toMatchObject(reply);
      }
      await expect(invoke({ error: "Unavailable", errorCode: "github_access_denied" }))
        .rejects.toMatchObject({ status: 403, reasonCode: "github_access_denied" });
      await expect(invoke({ isError: true, code: "reserved", content: "Unavailable" }))
        .rejects.toMatchObject({ status: 422, reasonCode: "tool_error" });
      // No answer in time: the write may be done, the read has only failed.
      await Promise.all(["move_stock", "check_stock"].map(action => expect(invoke(undefined, action))
        .rejects.toMatchObject({ status: 504, reasonCode: "tool_timeout" })));
      await expect(invoke({ isError: true, content: "Unavailable" }, "move_stock")).rejects.toMatchObject({ status: 422 });
      await authority.close();
      const tool = direct ? "assigned_mcp_tool" : CALL_TOOL;
      const groups = [
        { tool, route: null, status: 403, code: "other", calls: 1, runs: 1 },
        { tool, route: null, status: 422, code: "tool_error", calls: 2, runs: 1 },
        { tool, route: null, status: 504, code: "tool_timeout", calls: 1, runs: 1 },
        { tool, route: null, status: null, code: "other", calls: 4, runs: 1 },
      ];
      const rows = await server.db.select({ metric: counters.metric, count: counters.count }).from(counters)
        .where(and(eq(counters.companyId, companyId), like(counters.metric, "refusal:%"))).orderBy(counters.metric);
      expect.soft(rows).toEqual((["calls", "runs"] as const).flatMap(key => groups.map(group => ({
        metric: `refusal:${key}:${JSON.stringify([tool, null, group.status, group.code])}`, count: group[key],
      }))));
      expect(await (await get(fixture, companyId, `day=${day}`)).json()).toEqual({ day, groups });
    } finally {
      vi.unstubAllEnvs();
      setPluginConnectorWorkers(null);
      await workers.stopAll();
    }
  }, 60_000);

  it("requires one real UTC date and keeps timing data board only", async () => {
    const actor = await server.fixture();
    for (const query of ["", "day=2025-02-29", "day=2024-02-29T00:00Z", "day=2024-02-29&day=2024-03-01"]) {
      expect((await get(actor, actor.companyId, query)).status).toBe(400);
    }
    expect(await (await get(actor, actor.companyId, "day=2024-02-29")).json()).toEqual({ day: "2024-02-29", groups: [] });
    expect((await get(actor, actor.companyId, "", "tool-timings")).status).toBe(403);
    await actor.authority.close();
  });
});
