import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { assets, heartbeatRuns, projects, runnerApiResponseReservations } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { runnerApiCaptureUsageBytes } from "./runner-api-capture-retention.js";
import { RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";

// test-budget:allow-standalone-db: Exercise actual HTTP response capture and quota admission in the same company.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => { server = await startRunnerApiTestServer(); }, 60_000);
afterAll(async () => { await server?.close(); });
beforeEach(() => { vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID()); });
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
