import { randomUUID } from "node:crypto";
import { truncate } from "node:fs/promises";
import { join } from "node:path";
import { eq, inArray } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { assets, heartbeatRuns, issues, projects, runnerApiResponseReservations } from "@paperclipai/db";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";

type Server = Awaited<ReturnType<typeof startRunnerApiTestServer>>;
type Fixture = Awaited<ReturnType<Server["fixture"]>>;

function artifactId(result: unknown) {
  expect(result).toMatchObject({ artifact: { artifactId: expect.any(String) } });
  return (result as { artifact: { artifactId: string } }).artifact.artifactId;
}

function patch(projectId: string, name: string) {
  return { tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "PATCH /api/projects/{id}", pathParams: { id: projectId }, body: { name },
  } };
}

function read(authority: PaperclipRunnerToolAuthority, id: string) {
  return authority.execute({ tool: "call_api", callId: randomUUID(), arguments: {
    operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId: id }, responseText: { limitBytes: 512 },
  } });
}

describe("saved action results under capture pressure", () => {
  let server: Server;
  beforeAll(async () => { server = await startRunnerApiTestServer(); }, 90_000);
  afterAll(async () => { await server?.close(); });
  afterEach(() => vi.unstubAllEnvs());

  async function project() {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    const f = await server.fixture();
    await server.db.update(projects).set({ description: "x".repeat(64 * 1024) }).where(eq(projects.id, f.projectId));
    return f;
  }

  async function nextRun(f: Fixture, ids: string[]) {
    await server.db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, f.runId));
    await server.db.update(assets).set({ createdAt: new Date(Date.now() - 2 * 3_600_000) }).where(inArray(assets.id, ids));
    const { companyId, agentId, issueId } = f;
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      nativeIssueId: issueId, contextSnapshot: { issueId } });
    await server.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    return new PaperclipRunnerToolAuthority(server.db, { ...f.authority.binding, runId });
  }

  it("keeps the first PATCH and saves the next PATCH for both caller and replay at the 1 GiB limit", async () => {
    vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
    const f = await project();
    const firstId = artifactId(await f.authority.execute(patch(f.projectId, "First change")));
    const next = await nextRun(f, [firstId]);
    const change = patch(f.projectId, "Second change");
    const result = await next.execute(change);
    const replay = await new PaperclipRunnerToolAuthority(server.db, next.binding).execute(change);
    const snapshot = await f.snapshot();
    expect(snapshot.activity.filter(row => row.action === "project.updated")).toHaveLength(2);
    expect(replay).toEqual(result);
    expect(result).not.toMatchObject({ outcome: "unknown", error: "api_response_company_storage_limit" });
    expect(result).toMatchObject({ ok: true, status: 200 });
    const secondId = artifactId(result);
    expect(secondId).not.toBe(firstId);
    expect(await read(next, firstId)).toMatchObject({ status: 206, data: expect.stringContaining("First change") });
    expect(await read(next, secondId)).toMatchObject({ status: 206, data: expect.stringContaining("Second change") });
    const foreign = await server.fixture();
    expect(await read(foreign.authority, firstId)).toMatchObject({ status: 404 });
    await server.db.delete(runnerApiResponseReservations).where(eq(runnerApiResponseReservations.assetId, firstId));
    expect(await read(next, firstId)).toMatchObject({ status: 404 });
  });

  it("reports the committed write on a full store, replays its unsaved receipt and still returns inline data", async () => {
    vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
    const f = await project();
    const firstId = artifactId(await f.authority.execute(patch(f.projectId, "Kept action")));
    const saved = (await f.snapshot()).assets.find(row => row.id === firstId)!;
    // Fill the test store with the real writer's retained object. A sparse tail
    // avoids writing a GiB of padding to disk; the prefix remains readable.
    await truncate(join(server.root, "storage", saved.objectKey), RUNNER_API_RESPONSE_MAX_BYTES);
    await server.db.update(assets).set({ byteSize: RUNNER_API_RESPONSE_MAX_BYTES }).where(eq(assets.id, firstId));
    await server.db.update(runnerApiResponseReservations).set({ reservedBytes: RUNNER_API_RESPONSE_MAX_BYTES })
      .where(eq(runnerApiResponseReservations.assetId, firstId));
    const next = await nextRun(f, [firstId]);
    const change = patch(f.projectId, "Committed at capacity");
    const result = await next.execute(change);
    expect(await new PaperclipRunnerToolAuthority(server.db, next.binding).execute(change)).toEqual(result);
    expect(result).toMatchObject({ ok: true, status: 200, responseCaptureError: "api_response_company_storage_limit",
      guidance: expect.stringContaining("response not saved: company capture limit full") });
    expect(result).not.toHaveProperty("outcome", "unknown");
    expect(result).not.toHaveProperty("artifact");
    expect((await f.snapshot()).activity.filter(row => row.action === "project.updated")).toHaveLength(2);
    expect(await read(next, firstId)).toMatchObject({ status: 206, data: expect.stringContaining("Kept action") });
    const inline = { ...change, callId: randomUUID(), arguments: { ...change.arguments, body: { description: "Small" } } };
    expect(await next.execute(inline)).toMatchObject({ ok: true, status: 200, data: { name: "Committed at capacity", description: "Small" } });
  });

  it("evicts the finished GET from disk but keeps the PATCH and assigned tool result counted and readable", async () => {
    const f = await project();
    const get = { tool: "call_api", callId: randomUUID(), arguments: {
      operationId: "GET /api/projects/{id}", pathParams: { id: f.projectId },
    } };
    const getId = artifactId(await f.authority.execute(get));
    const patchId = artifactId(await f.authority.execute(patch(f.projectId, "Saved change")));
    const assigned = new PaperclipRunnerToolAuthority(server.db, { ...f.authority.binding,
      assignedToolResultPresentation: "claude", assignedMcpTools: {
        definitions: () => [{ name: "save_project", description: "Rename the project", inputSchema: { type: "object" } }],
        has: name => name === "save_project",
        execute: async () => (await server.db.update(projects).set({ name: "Assigned change" })
          .where(eq(projects.id, f.projectId)).returning({ name: projects.name, description: projects.description }))[0],
        close() {},
      },
    });
    const toolId = artifactId(await assigned.execute({ tool: "save_project", callId: randomUUID(), arguments: {} }));
    const savedGet = (await f.snapshot()).assets.find(row => row.id === getId)!;
    const next = await nextRun(f, [getId, patchId, toolId]);
    vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES));
    expect(await next.execute(get)).toMatchObject({ error: "api_response_company_storage_limit" });
    expect((await server.storage.headObject(f.companyId, savedGet.objectKey)).exists).toBe(false);
    expect(await read(next, getId)).toMatchObject({ status: 404 });
    expect(await read(next, patchId)).toMatchObject({ status: 206, data: expect.stringContaining("Saved change") });
    const reopened = new PaperclipRunnerToolAuthority(server.db, { ...assigned.binding, runId: next.binding.runId });
    expect(await reopened.execute({ tool: "read_tool_result", callId: randomUUID(), arguments: { artifactId: toolId, offsetBytes: 0 } }))
      .toMatchObject({ ok: true, data: expect.stringContaining("Assigned change") });
  });
});
