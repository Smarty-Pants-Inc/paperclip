import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { assets, projects, runnerApiResponseReservations } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { runnerApiCaptureUsageBytes } from "./runner-api-capture-retention.js";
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

it("counts each saved response once, plus open reservations and pending deletes for this company only", async () => {
  const { companyId } = await server.fixture();
  const { companyId: otherId } = await server.fixture();
  const usage = () => runnerApiCaptureUsageBytes(server.db, companyId);
  expect(await usage()).toBe(0);

  await server.db.insert(runnerApiResponseReservations).values([
    { companyId, reservedBytes: 11 },
    { companyId, reservedBytes: 13, pendingDeleteObjectKey: `${companyId}/runner-api/deleting` },
    { companyId: otherId, reservedBytes: 101 },
  ]);
  expect(await usage()).toBe(11 + 13);

  const file = (owner: string, path: string, byteSize: number) => ({
    id: randomUUID(), companyId: owner, provider: "local_disk", objectKey: `${owner}/${path}`,
    contentType: "application/json", byteSize, sha256: "test",
  });
  const linked = file(companyId, "runner-api/linked", 17);
  const legacy = file(companyId, "legacy/linked", 19);
  const sameSize = file(companyId, "legacy/another", 19);
  const unrelated = file(companyId, "issues/unrelated", 103);
  const foreign = file(otherId, "runner-api/foreign", 107);
  await server.db.insert(assets).values([
    linked, file(companyId, "runner-api/unlinked", 23), legacy, sameSize, unrelated, foreign,
  ]);
  await server.db.insert(runnerApiResponseReservations).values([
    { companyId, assetId: linked.id, reservedBytes: 109 },
    { companyId, assetId: legacy.id, reservedBytes: 113 },
    { companyId, assetId: legacy.id, reservedBytes: 127 },
    { companyId, assetId: sameSize.id, reservedBytes: 129 },
    // Neither side of a cross-company link can make an asset count here.
    { companyId, assetId: foreign.id, reservedBytes: 131 },
    { companyId: otherId, assetId: unrelated.id, reservedBytes: 137 },
  ]);
  expect(await usage()).toBe(11 + 13 + 17 + 2 * 19 + 23);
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
