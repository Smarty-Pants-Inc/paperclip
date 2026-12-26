import { createHash, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { agents, assets, issueComments, runnerApiResponseReservations } from "@paperclipai/db";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { buildPaperclipRuntimeMcpServers } from "../heartbeat/run-preparation.js";
import { createAssignedMcpTools, getAssignedMcpGateway } from "./assigned-mcp-tools.js";
import { SessionAuthorityEpoch } from "./native-session-executor.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { RUNNER_API_COMPANY_CAPTURE_SLOTS, RUNNER_READ_CAPTURE_LIMITS } from "./runner-api-response-limits.js";

// test-budget:allow-standalone-db: Real task bindings, authenticated ranges, capture admission and workspace installs.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "true");
  server = await startRunnerApiTestServer();
  vi.stubEnv("PAPERCLIP_API_URL", server.apiUrl);
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
}, 120_000);
afterAll(async () => {
  await server?.close();
  vi.unstubAllEnvs();
});

const operationId = "GET /api/assets/{assetId}/content";
const readers = ["call_api", "read_tool_result"] as const;
const call = (tool: string, args: object) => ({ tool, callId: randomUUID(), arguments: args });
const page = (tool: string, assetId: string, offsetBytes: number) => call(tool, tool === "call_api"
  ? { operationId, pathParams: { assetId }, responseText: { offsetBytes } }
  : { artifactId: assetId, offsetBytes });

async function task() {
  const fixture = await server.fixture({ connectionScenario: "ready" });
  const { agentId, companyId, issueId, runId, workspace } = fixture;
  const [agent] = await server.db.select().from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
  const [gateway] = await buildPaperclipRuntimeMcpServers({ db: server.db, agent: agent!, runId });
  const assignedMcpTools = await createAssignedMcpTools({
    gateway: getAssignedMcpGateway(server.db), gatewayPublicId: new URL(gateway!.url!).pathname.split("/").at(-1)!,
    bearerToken: gateway!.token!, companyId, agentId, issueId, discoveryAdmission: { wait: true },
  });
  const binding = { ...fixture.authority.binding, assignedMcpTools, codeModeEnabled: true, workspaceRoot: workspace };
  const open = (workspaceRoot: string | undefined) => new SessionAuthorityEpoch(runId,
    new PaperclipRunnerToolAuthority(server.db, { ...binding, workspaceRoot }));
  async function save(body: Buffer) {
    const saved = await server.storage.putFile({ companyId, namespace: "eval", originalFilename: "page.txt", contentType: "text/plain", body });
    const assetId = randomUUID();
    await server.db.insert(assets).values({ ...saved, id: assetId, companyId, createdByAgentId: agentId });
    await server.db.insert(runnerApiResponseReservations).values({ companyId, runId, assetId, reservedBytes: body.length });
    return assetId;
  }
  return { ...fixture, open, save, epoch: open(workspace) };
}

it.each(readers)("%s refuses bad offsets identically on dispatch and earlier-controller recovery", async tool => {
  const { save, epoch, open, workspace } = await task();
  const assetId = await save(Buffer.from("start🧭end"));
  const next = open(workspace);
  for (const [offset, reason] of [[6, /206.*UTF-8/], [13, /416.*past the end.*12 bytes/]] as const) {
    const request = page(tool, assetId, offset);
    const message = await epoch.execute(request).then(() => "", (error: Error) => error.message);
    expect(message).toMatch(reason);
    expect(message).toMatch(/no .*page.*retry/i);
    expect(message.length).toBeLessThan(2000);
    expect(() => JSON.parse(message)).toThrow();
    expect(await next.recover(request, "earlier_controller")).toEqual({
      isError: true, result: { success: false, contentItems: [{ type: "inputText", text: message }] },
    });
  }
  expect(await next.execute(page(tool, assetId, 12))).toMatchObject({
    ok: true, data: "", responseText: { offsetBytes: 12, totalBytes: 12, nextOffsetBytes: null },
  });
});

it.each(readers)("%s can retry the same page after repeated file and range failures", async tool => {
  const { save, epoch, companyId } = await task();
  const assetId = await save(Buffer.from("first last"));
  const file = and(eq(assets.companyId, companyId), eq(assets.id, assetId));
  const [stored] = await server.db.select().from(assets).where(file);
  const next = () => epoch.execute(page(tool, assetId, 6));
  for (const [status, change] of [
    [404, { objectKey: companyId + "/eval/missing" }],
    [500, { objectKey: companyId + "/eval/" + "x".repeat(260) }], // One path component exceeds the disk limit.
    [416, { byteSize: 5 }],
  ] as const) {
    await server.db.update(assets).set(change).where(file);
    await expect(next()).rejects.toThrow(String(status));
    await expect(next()).rejects.toThrow(String(status));
    await server.db.update(assets).set({ objectKey: stored!.objectKey, byteSize: stored!.byteSize }).where(file);
    expect(await next()).toMatchObject({ ok: true, data: "last" });
  }
});

it("delivers an unavailable saved result as a refusal after a restart too", async () => {
  const { epoch, open, workspace } = await task();
  const request = page("read_tool_result", randomUUID(), 9);
  const message = await epoch.execute(request).then(() => "", (error: Error) => error.message);
  expect(message).toMatch(/403.*No data.*Retry/);
  expect(await open(workspace).recover(request, "earlier_controller")).toMatchObject({
    isError: true, result: { success: false, contentItems: [{ type: "inputText", text: message }] },
  });
});

it("keeps first live reads and ordinary API failures structured but refuses missing asset pages and later reads", async () => {
  const { epoch, foreignProjectId } = await task();
  const missing = { operationId, pathParams: { assetId: randomUUID() } };
  const live = { operationId: "GET /api/projects/{id}", pathParams: { id: foreignProjectId } };
  for (const request of [missing, { ...live, responseText: {} }, { ...live, responseText: { offsetBytes: 0 } }]) {
    expect(await epoch.execute(call("call_api", request))).toMatchObject({ ok: false, status: 404 });
  }
  for (const request of [{ ...missing, responseText: {} }, { ...live, responseText: { offsetBytes: 8 } }]) {
    const message = await epoch.execute(call("call_api", request)).then(() => "", (error: Error) => error.message);
    expect(message).toContain("404");
    expect(message).not.toMatch(/Asset not found|Project not found|\{"error"/);
    const script = await epoch.execute(call("run_paperclip_script", {
      readOnly: true, args: request,
      code: "try { await paperclip.call_api(args); return 'accepted'; } catch (error) { return error.message; }",
    }));
    expect(script).toMatchObject({ result: message });
  }
});

it("refuses a later live read when capture storage is busy, with its retry interval", async () => {
  const { companyId, issueId, runId, authority } = await server.fixture();
  const epoch = new SessionAuthorityEpoch(runId, authority);
  await server.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "local-board", body: "a".repeat(90_000) });
  const args = { operationId: "GET /api/issues/{id}/comments", pathParams: { id: issueId } };
  // Every place and the whole queue are taken. Release the lock as soon as the queue refuses the extra read.
  const admitted = RUNNER_API_COMPANY_CAPTURE_SLOTS + RUNNER_READ_CAPTURE_LIMITS.companyResults;
  const pending = await server.db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${"runner-api-capture:" + companyId}, 0))`);
    const calls = Array.from({ length: admitted + 1 }, (_, i) => epoch.execute(call("call_api", {
      ...args, responseText: { offsetBytes: i + 1 },
    })).catch((error: Error) => error.message));
    await Promise.race(calls);
    return calls;
  });
  const results = await Promise.all(pending);
  expect(results.filter(value => typeof value === "string")).toEqual([expect.stringMatching(/busy.*retry.*2 seconds/i)]);
  expect(results.filter(value => typeof value !== "string")).toHaveLength(admitted);
}, 60_000);

it.each([100 * 1024, 5 * 1024 ** 2, 12 * 1024 ** 2])("delivers all %i bytes and permits short reads without a download tool", async size => {
  const { save, open, epoch, workspace } = await task();
  const body = Buffer.from("é水🧭".repeat(Math.floor(size / 9)) + "x".repeat(size % 9));
  const assetId = await save(body);
  const digest = createHash("sha256").update(body).digest("hex");
  for (const tool of readers) {
    const hash = createHash("sha256");
    let offset: number | null = 0;
    do {
      const result = await epoch.execute(page(tool, assetId, offset)) as {
        data: string; responseText: { nextOffsetBytes: number | null };
      };
      hash.update(result.data);
      offset = result.responseText.nextOffsetBytes;
    } while (offset !== null);
    expect(hash.digest("hex")).toBe(digest);
  }
  const noDownload = open(undefined);
  expect(noDownload.definitions().some(t => t.name === "download_artifact")).toBe(false);
  const request = { operationId, pathParams: { assetId }, responseText: { offsetBytes: 9, limitBytes: 9 } };
  expect(await noDownload.execute(call("call_api", request))).toEqual(await epoch.execute(call("call_api", request)));
  expect(await epoch.execute(call("call_api", request))).toMatchObject({ data: "é水🧭", responseText: { nextOffsetBytes: 18 } });
  if (size <= 5 * 1024 ** 2 && process.platform === "linux") {
    const download = { artifactId: assetId, destination: "saved.txt", byteSize: size, sha256: digest };
    expect(await epoch.execute(call("download_artifact", download))).toMatchObject({ outcome: "completed" });
    expect(createHash("sha256").update(await readFile(join(workspace, download.destination))).digest("hex")).toBe(digest);
  }
}, 120_000);

it("names the destination and distinguishes a missing parent from file, hash and conflict failures", async () => {
  const { save, epoch } = await task();
  const assetId = await save(Buffer.alloc(40_000, "a"));
  const reply = await epoch.execute(call("call_api", { operationId, pathParams: { assetId } })) as {
    guidance: string; artifact: { byteSize: number; sha256: string };
  };
  if (process.platform !== "linux") {
    expect(reply.guidance).not.toContain("download_artifact");
    return;
  }
  expect(reply.guidance).toMatch(/destination.*workspace.*folder.*already exists/);
  const { byteSize, sha256 } = reply.artifact;
  const download = (destination: string, hash = sha256) => call("download_artifact", { artifactId: assetId, byteSize, sha256: hash, destination });
  await expect(epoch.execute(download("absent/sub/file.txt"))).rejects.toThrow("artifact_install_parent_missing");
  await expect(epoch.execute(download("sample.txt/child"))).rejects.toThrow("artifact_install_failed");
  await expect(epoch.execute(download("sample.txt"))).rejects.toThrow("artifact_install_conflict");
  await expect(epoch.execute(download("other", "0".repeat(64)))).rejects.toThrow("Artifact size or hash does not match");
  expect(await epoch.recover(download("absent/file.txt"), "earlier_controller")).toMatchObject({
    isError: true, result: { error: "artifact_install_parent_missing" },
  });
  expect(await epoch.recover(download("missing.txt"), "earlier_controller")).toMatchObject({
    isError: true, result: { error: "artifact_install_missing" },
  });
});
