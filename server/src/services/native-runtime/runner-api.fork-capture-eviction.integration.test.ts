import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { assets, projects, runnerApiResponseReservations } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";

// test-budget:allow-standalone-db: Exercise the locked company quota through real runner API requests.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  server = await startRunnerApiTestServer();
}, 60_000);
afterAll(async () => {
  try { await server?.close(); } finally { vi.unstubAllEnvs(); }
});

it("can refuse new captures without evicting old ones, but still completes pending deletes", async () => {
  const { companyId, agentId, projectId, authority } = await server.fixture();
  const save = () => server.storage.putFile({ companyId, namespace: "runner-api", originalFilename: "response.json",
    contentType: "application/json", body: Buffer.from("{}") });
  const saved = await save();
  const [old] = await server.db.insert(assets).values({ ...saved, companyId, createdByAgentId: agentId,
    createdAt: new Date(Date.now() - 86_400_000) }).returning();
  const pending = await save();
  await server.db.insert(runnerApiResponseReservations).values({ companyId, runId: null,
    reservedBytes: pending.byteSize, pendingDeleteObjectKey: pending.objectKey });
  await server.db.update(projects).set({ description: "x".repeat(32 * 1024) }).where(eq(projects.id, projectId));
  const call = () => authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: projectId },
  } });

  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
  vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", undefined);
  expect(await call()).toMatchObject({ ok: false, error: "api_response_company_storage_limit" });
  expect((await server.storage.headObject(companyId, pending.objectKey)).exists).toBe(false);
  expect((await server.storage.headObject(companyId, old.objectKey)).exists).toBe(true);
  expect(await server.db.select().from(assets).where(eq(assets.id, old.id))).toHaveLength(1);
  expect(await server.db.select().from(runnerApiResponseReservations)
    .where(eq(runnerApiResponseReservations.companyId, companyId))).toEqual([]);

  vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", "on");
  expect(await call()).toMatchObject({ ok: true, artifact: { artifactId: expect.any(String) } });
  expect((await server.storage.headObject(companyId, old.objectKey)).exists).toBe(false);
});

it("gives back the room of a save that broke off, also where nothing stored is ever deleted", async () => {
  const { companyId, agentId, projectId, authority } = await server.fixture();
  const saved = await server.storage.putFile({ companyId, namespace: "runner-api", originalFilename: "response.json",
    contentType: "application/json", body: Buffer.from("{}") });
  const [old] = await server.db.insert(assets).values({ ...saved, companyId, createdByAgentId: agentId,
    createdAt: new Date(Date.now() - 86_400_000) }).returning();
  await server.db.insert(runnerApiResponseReservations).values({ companyId, runId: null, reservedBytes: RUNNER_API_RESPONSE_MAX_BYTES,
    createdAt: new Date(Date.now() - 86_400_000) });
  await server.db.update(projects).set({ description: "x".repeat(32 * 1024) }).where(eq(projects.id, projectId));

  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(2 * RUNNER_API_RESPONSE_MAX_BYTES));
  vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", undefined);
  expect(await authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/projects/{id}", pathParams: { id: projectId },
  } })).toMatchObject({ ok: true, artifact: { artifactId: expect.any(String) } });
  expect((await server.storage.headObject(companyId, old.objectKey)).exists).toBe(true);
});
