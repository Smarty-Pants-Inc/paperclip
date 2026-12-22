import { createHash, randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { assets, heartbeatRuns, projects } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { acquireRunnerApiResponseSlot, RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { runnerStoredResultBodyBytes } from "./runner-tool-results.js";

// test-budget:allow-standalone-db: Exercise real result storage, run budget, and capture slots.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  server = await startRunnerApiTestServer();
}, 60_000);
afterAll(async () => {
  try { await server?.close(); } finally { vi.unstubAllEnvs(); }
});

function largeResult(marker: string) {
  return {
    ok: true,
    operationId: "get_task_context",
    callId: "semantic-call-1",
    body: `${marker}${"x".repeat(2_000)}`,
  };
}

async function assetIds(companyId: string) {
  return (await server.db.select({ id: assets.id }).from(assets).where(eq(assets.companyId, companyId)))
    .map(row => row.id);
}

it("keeps sensitive result bodies out of ordinary retained assets on live and recovered dispatch", async () => {
  const fixture = await server.fixture({ apiToolsEnabled: false });
  const before = await assetIds(fixture.companyId);
  for (const operationId of [
    "GET /api/companies/{companyId}/secrets/{secretId}/value",
    "POST /api/companies/{companyId}/secrets/{secretId}/value",
  ]) {
    const sensitive = {
      ok: true,
      apiOperationId: operationId,
      operationId,
      value: "secret-".repeat(300),
    };
    expect(await fixture.authority.persistToolResultBody(sensitive)).toBeUndefined();
    // The transport wraps call_api outcomes in a semantic result envelope.
    expect(await fixture.authority.persistToolResultBody({
      ok: true, operationId: "call_api", callId: "call-1", result: sensitive,
    })).toBeUndefined();
    // The recovered callback expands a result with the same operation id.
    expect(await fixture.authority.persistToolResultBody({ ...sensitive, recovered: true })).toBeUndefined();
  }
  expect(await assetIds(fixture.companyId)).toEqual(before);
  expect(await server.db.select().from(assets).where(eq(assets.companyId, fixture.companyId))).toHaveLength(before.length);
});

it("saves the exact canonical body once and acknowledges its sha256, while small results stay inline", async () => {
  const fixture = await server.fixture({ apiToolsEnabled: false });
  const before = await assetIds(fixture.companyId);
  expect(await fixture.authority.persistToolResultBody({ content: "x".repeat(16) })).toBeUndefined();
  expect(await assetIds(fixture.companyId)).toEqual(before);

  const result = { z: 1, content: "x".repeat(2_000), a: { y: true, x: null } };
  const expected = runnerStoredResultBodyBytes(result)!;
  const acknowledgement = await fixture.authority.persistToolResultBody(result);
  expect(acknowledgement).toEqual({
    artifactId: expect.any(String),
    bytes: expected.length,
    sha256: createHash("sha256").update(expected).digest("hex"),
  });
  const after = await assetIds(fixture.companyId);
  expect(after).toHaveLength(before.length + 1);
  const saved = await server.db.select().from(assets).where(eq(assets.id, acknowledgement!.artifactId!));
  expect(saved[0]).toMatchObject({ byteSize: expected.length, contentType: "application/json" });
});

it("settles a failed optional upload with its actual bytes instead of the whole run reservation", async () => {
  const fixture = await server.fixture({ apiToolsEnabled: false });
  const failingStorage = {
    putFile: async () => { throw new Error("storage unavailable"); },
    deleteObject: async () => undefined,
  } as unknown as typeof fixture.storage;
  const authority = new PaperclipRunnerToolAuthority(server.db, {
    companyId: fixture.companyId,
    agentId: fixture.agentId,
    issueId: fixture.issueId,
    runId: fixture.runId,
    apiUrl: fixture.apiUrl,
    storage: failingStorage,
    apiToolsEnabled: false,
  });
  const result = largeResult("FAILED-OPTIONAL-UPLOAD");
  const bytes = runnerStoredResultBodyBytes(result)!;
  expect(await authority.persistToolResultBody(result)).toBeUndefined();
  const [run] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
  expect((run.resultJson as Record<string, unknown> | null)?.apiResponseCaptureBytes).toBe(bytes.length);
  expect(bytes.length).toBeLessThan(RUNNER_API_RESPONSE_MAX_BYTES);
});

it("keeps a mandatory capture slot free while an optional result copy is contended", async () => {
  const fixture = await server.fixture();
  await server.db.update(projects).set({ description: "y".repeat(32 * 1024) }).where(eq(projects.id, fixture.projectId));
  const release = acquireRunnerApiResponseSlot(fixture.companyId);
  try {
    expect(await fixture.authority.persistToolResultBody(largeResult("OPTIONAL-CONTENDED"))).toBeUndefined();
    const mandatory = await fixture.authority.execute({
      tool: "call_api",
      callId: randomUUID(),
      arguments: { operationId: "GET /api/projects/{id}", pathParams: { id: fixture.projectId } },
    });
    expect(mandatory).toMatchObject({ ok: true, status: 200 });
  } finally {
    release();
  }
});
