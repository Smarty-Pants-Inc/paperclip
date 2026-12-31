import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { eq } from "drizzle-orm";
import { assets, heartbeatRuns, issues, projects, runnerApiResponseReservations } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import type { ToolGatewayService } from "../tool-gateway.js";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { createAssignedMcpTools } from "./assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { CAPTURE_EVICTION_MIN_AGE_MS, runnerApiCaptureUsageBytes } from "./runner-api-capture-retention.js";
import { RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";
import { RUNNER_TOOL_RESULT_MAX_BYTES } from "./runner-tool-results.js";

// test-budget:allow-standalone-db: Exercise actual HTTP response capture and quota admission in the same company.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => { server = await startRunnerApiTestServer(); }, 60_000);
afterAll(async () => { await server?.close(); });
beforeEach(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID()); vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", "on"); });
afterEach(() => vi.unstubAllEnvs());

it("stores a mutation's response under keep and an ordinary read outside it", async () => {
  const { authority, companyId, projectId } = await server.fixture();
  const description = "x".repeat(32 * 1024);
  await server.db.update(projects).set({ description }).where(eq(projects.id, projectId));
  const write = await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "POST /api/companies/{companyId}/projects", body: { name: "Large result", description },
  } });
  const read = await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: projectId },
  } });
  const captures = await server.db.select().from(assets).where(eq(assets.companyId, companyId));
  const keepPrefix = `${companyId}/runner-api/keep/`;
  const kept = captures.find(row => row.objectKey.startsWith(keepPrefix));
  const ordinary = captures.find(row => row.objectKey.startsWith(`${companyId}/runner-api/`) && !row.objectKey.startsWith(keepPrefix));
  expect(kept).toBeDefined();
  expect(ordinary).toBeDefined();
  expect(write).toMatchObject({ ok: true, artifact: { artifactId: kept!.id } });
  expect(read).toMatchObject({ ok: true, artifact: { artifactId: ordinary!.id } });
});

it.runIf(process.platform === "linux")("reads a saved response back whole with the first way the offered call_api description names", async () => {
  const fixture = await server.fixture();
  const authority = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, workspaceRoot: fixture.workspace });
  const description = "x".repeat(64 * 1024);
  await server.db.update(projects).set({ description }).where(eq(projects.id, fixture.projectId));
  const { artifact } = await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: fixture.projectId },
  } }) as { artifact: { artifactId: string; byteSize: number; sha256: string } };
  const offered = authority.definitions();
  const largeText = /large text response.*/s.exec(String(offered.find(tool => tool.name === "call_api")!.description))![0];
  const named = /download_artifact|GET \/api\/assets\/\{assetId\}\/content/.exec(largeText)![0];
  expect(offered.map(tool => tool.name)).toContain(named);
  const { artifactId, byteSize, sha256 } = artifact;
  expect(await authority.execute({ tool: named, callId: randomUUID(), arguments: { artifactId, byteSize, sha256, destination: "project.json" } }))
    .toMatchObject({ outcome: "completed" });
  expect(JSON.parse(await readFile(join(fixture.workspace, "project.json"), "utf8"))).toMatchObject({ description });
});

it("protects existing keep objects even after their run ends, but still charges them to the company", async () => {
  const { authority, companyId, agentId, projectId } = await server.fixture();
  const runId = randomUUID();
  await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "succeeded", finishedAt: new Date() });
  const save = async (namespace: string, ageDays: number) => {
    const stored = await server.storage.putFile({ companyId, namespace, originalFilename: "response.json",
      contentType: "application/json", body: Buffer.from("{}") });
    const [asset] = await server.db.insert(assets).values({ ...stored, companyId, createdByAgentId: agentId,
      createdAt: new Date(Date.now() - ageDays * 86_400_000) }).returning();
    await server.db.insert(runnerApiResponseReservations).values({ companyId, runId, assetId: asset.id, reservedBytes: asset.byteSize });
    return asset;
  };
  const kept = await save("runner-api/keep", 2);
  const read = await save("runner-api", 1);
  await server.db.update(projects).set({ description: "x".repeat(32 * 1024) }).where(eq(projects.id, projectId));
  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
  expect(await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: projectId },
  } })).toMatchObject({ ok: false, error: "api_response_company_storage_limit" });
  expect((await server.storage.headObject(companyId, kept.objectKey)).exists).toBe(true);
  expect((await server.storage.headObject(companyId, read.objectKey)).exists).toBe(false);
  expect(await runnerApiCaptureUsageBytes(server.db, companyId)).toBe(kept.byteSize);
});

it("keeps an assigned-tool result capture older than an hour when retention runs past the company cap", async () => {
  const fixture = await server.fixture();
  const original = { content: "x".repeat(RUNNER_TOOL_RESULT_MAX_BYTES + 1024) };
  const assignedMcpTools = await createAssignedMcpTools({
    gatewayPublicId: "fixture",
    bearerToken: "fixture",
    gateway: {
      listToolsForNamedGateway: async () => [{
        name: "app:write",
        displayName: "Write",
        description: "Fixture action",
        parametersSchema: { type: "object" },
        pluginId: "fixture",
        providerType: "mcp_remote_http",
        risk: "write",
      }],
      executeTool: async () => ({ status: "completed", result: original }),
    } as unknown as ToolGatewayService,
  });
  const capturing = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, assignedMcpTools });
  const toolResult = await capturing.execute({
    tool: assignedMcpTools.definitions()[0]!.name as string,
    callId: randomUUID(),
    arguments: {},
  }) as { artifact?: { artifactId?: string } };
  expect(toolResult).toMatchObject({ artifact: { artifactId: expect.any(String) } });
  const keepId = toolResult.artifact!.artifactId!;

  await server.db.update(projects).set({ description: "x".repeat(32 * 1024) }).where(eq(projects.id, fixture.projectId));
  const controlResult = await capturing.execute({
    tool: "call_api",
    callId: randomUUID(),
    arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: fixture.projectId } },
  }) as { ok?: boolean; artifact?: { artifactId?: string } };
  expect(controlResult).toMatchObject({ ok: true, artifact: { artifactId: expect.any(String) } });
  const controlId = controlResult.artifact!.artifactId!;

  const [keepAsset] = await server.db.select().from(assets).where(eq(assets.id, keepId));
  const [controlAsset] = await server.db.select().from(assets).where(eq(assets.id, controlId));
  expect(keepAsset.objectKey).toContain(`${fixture.companyId}/runner-api/keep/`);
  expect(controlAsset.objectKey).toMatch(new RegExp(`^${fixture.companyId}/runner-api/`));
  expect(controlAsset.objectKey).not.toContain("/runner-api/keep/");

  const now = Date.now();
  await server.db.update(assets).set({ createdAt: new Date(now - (CAPTURE_EVICTION_MIN_AGE_MS + 60 * 60_000)) })
    .where(eq(assets.id, keepId));
  await server.db.update(assets).set({ createdAt: new Date(now - (CAPTURE_EVICTION_MIN_AGE_MS + 30 * 60_000)) })
    .where(eq(assets.id, controlId));
  await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date(now) })
    .where(eq(heartbeatRuns.id, fixture.runId));

  const nextRunId = randomUUID();
  await server.db.insert(heartbeatRuns).values({ id: nextRunId, companyId: fixture.companyId, agentId: fixture.agentId,
    status: "running", runtimeMode: "native", nativeIssueId: fixture.issueId, invocationSource: "assignment",
    triggerDetail: "system", contextSnapshot: { issueId: fixture.issueId } });
  await server.db.update(issues).set({ executionRunId: nextRunId }).where(eq(issues.id, fixture.issueId));
  const admission = new PaperclipRunnerToolAuthority(server.db, { ...fixture.authority.binding, runId: nextRunId });

  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
  const admissionResult = await admission.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: fixture.projectId },
  } });

  expect((await server.storage.headObject(fixture.companyId, keepAsset.objectKey)).exists).toBe(true);
  expect(await server.db.select().from(assets).where(eq(assets.id, keepId))).toHaveLength(1);
  expect(await server.db.select().from(runnerApiResponseReservations)
    .where(eq(runnerApiResponseReservations.assetId, keepId))).toHaveLength(1);
  expect(await server.db.select().from(assets).where(eq(assets.id, controlId))).toEqual([]);
  expect((await server.storage.headObject(fixture.companyId, controlAsset.objectKey)).exists).toBe(false);
  expect(admissionResult).toMatchObject({ ok: false, error: "api_response_company_storage_limit" });
});
