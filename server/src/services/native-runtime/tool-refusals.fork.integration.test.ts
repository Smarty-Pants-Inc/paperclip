import { randomUUID } from "node:crypto";
import { writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, like } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, assets, companyMemberships, heartbeatRuns, issueComments, issues, plugins, toolRuntimeMetricCounters as counters } from "@paperclipai/db";
import { pluginAppSlug, type PaperclipPluginManifestV1 } from "@paperclipai/shared";
import { buildPaperclipRuntimeMcpServers } from "../heartbeat/run-preparation.js";
import { reserveSteeredIdentity } from "../run-identity.js";
import { setPluginConnectorWorkers } from "../plugin-connector-runtime.js";
import { createPluginWorkerManager } from "../plugin-worker-manager.js";
import { toolAccessService } from "../tool-access.js";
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
          tools: { kind: "static", list: [{ name: "check_stock", description: "Check stock.", risk: "read",
            parametersSchema: { type: "object", properties: { answer: { type: "object" } } } }] } }] }],
    };
    const [plugin] = await server.db.insert(plugins).values({ pluginKey: manifest.id, packageName: `@test/${manifest.id}`,
      version: manifest.version, manifestJson: manifest, status: "ready" }).returning();
    const entrypointPath = join(server.root, manifest.entrypoints.worker);
    await writeFile(entrypointPath, `
      require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
        const { id, method, params } = JSON.parse(line);
        const result = method === "initialize" ? { ok: true, supportedMethods: ["executeTool"] }
          : method === "executeTool" ? params.parameters.answer : {};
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
        tool: SEARCH_TOOL, callId: randomUUID(), arguments: { query: "check_stock" },
      }) as { tools: { name: string }[] }).tools;
      const name = String(tools.find(tool => String(tool.name).includes("check_stock"))!.name);
      const invoke = (answer: object) => authority.execute({ callId: randomUUID(), tool: direct ? name : CALL_TOOL,
        arguments: direct ? { answer } : { name, arguments: { answer } } });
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
      await authority.close();
      const tool = direct ? "assigned_mcp_tool" : CALL_TOOL;
      const groups = [
        { tool, route: null, status: 403, code: "other", calls: 1, runs: 1 },
        { tool, route: null, status: 422, code: "tool_error", calls: 1, runs: 1 },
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
