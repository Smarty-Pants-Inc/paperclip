import { createHash, randomBytes, randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { join } from "node:path";
import { sql } from "drizzle-orm";
import { assets, issueComments } from "@paperclipai/db";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import { RUNNER_API_COMPANY_CAPTURE_SLOTS as SLOTS, RUNNER_API_RUN_CAPTURE_WAITERS as RUN_WAITERS } from "./runner-api-response-limits.js";

// test-budget:allow-standalone-db: Exercise the real tool dispatcher, script worker and concurrent saves in one process.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "true");
  server = await startRunnerApiTestServer();
  vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(server.root, "master.key"));
}, 120_000);
afterAll(async () => {
  await server?.close();
  vi.unstubAllEnvs();
});

const pageSize = 24_576;
async function reader(size: number | string = 60_000) {
  const { authority, companyId, issueId, workspace } = await server.fixture();
  authority.binding.workspaceRoot = workspace;
  authority.binding.codeModeEnabled = true;
  const body = typeof size === "string" ? size : "x".repeat(size);
  await server.db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: "local-board", body });
  const request = { operationId: "GET /api/issues/{id}/comments", pathParams: { id: issueId } };
  const call = (args: object) => authority.execute({ tool: "call_api", callId: randomUUID(), arguments: { ...request, ...args } });
  return { authority, companyId, workspace, request, body, call };
}

it("offers large limits without a client-side maximum and tells callers how to continue", async () => {
  const { authority } = await server.fixture();
  const tool = authority.definitions().find(definition => definition.name === "call_api")!;
  const schema = tool.inputSchema as { properties: { responseText: { properties: { limitBytes: object } } } };
  const limit = schema.properties.responseText.properties.limitBytes;
  expect(limit).toMatchObject({ type: "integer", minimum: 4, default: pageSize });
  expect(limit).not.toHaveProperty("maximum");
  expect(JSON.stringify(tool)).not.toContain("larger is refused");
  expect(limit).toMatchObject({ description: expect.stringContaining("24576") });
});

it("reports the applied limit on both live and saved pages, without changing ordinary pages", async () => {
  const { call, body } = await reader();
  let data = "";
  let offsetBytes: number | null = 0;
  do {
    const page = await call({ responseText: { offsetBytes, limitBytes: 60_000 } }) as {
      data: string; responseText: { nextOffsetBytes: number | null };
    };
    expect(page).toMatchObject({ ok: true, responseText: { offsetBytes, limitBytes: pageSize } });
    if (!offsetBytes) expect(page.responseText.nextOffsetBytes).toBe(pageSize);
    else expect(page).toHaveProperty("savedAt");
    expect(Buffer.byteLength(page.data)).toBeGreaterThan(0);
    data += page.data;
    offsetBytes = page.responseText.nextOffsetBytes;
  } while (offsetBytes !== null);
  expect(JSON.parse(data)).toMatchObject([{ body }]);
  const ordinary = await call({ responseText: {} });
  expect(ordinary).toMatchObject({ data: data.slice(0, pageSize), responseText: { nextOffsetBytes: pageSize } });
  expect(ordinary).not.toHaveProperty("responseText.limitBytes");
});

it("also cuts a read in a read-only script", async () => {
  const { authority, request } = await reader();
  const script = await authority.execute({ tool: "run_paperclip_script", callId: randomUUID(), arguments: {
    readOnly: true, args: { ...request, responseText: { limitBytes: 60_000 } },
    code: "const page = await paperclip.call_api(args); return { size: page.data.length, ...page.responseText };",
  } });
  expect(script).toMatchObject({ result: { size: pageSize, nextOffsetBytes: pageSize, limitBytes: pageSize } });
});

it("still refuses invalid windows and never sends a write with a page limit", async () => {
  const { call, body } = await reader();
  for (const limitBytes of [3, -1, 60_000.5, Infinity, NaN, "60000", null]) {
    await expect(call({ responseText: { limitBytes } })).rejects.toThrow("Invalid call_api arguments");
  }
  await expect(call({ responseText: { limitBytes: 60_000, extra: true } })).rejects.toThrow("Invalid call_api arguments");
  await expect(call({ operationId: "POST /api/issues/{id}/comments", body: { body: "not sent" },
    responseText: { limitBytes: 60_000 } })).rejects.toThrow("Invalid call_api arguments");
  expect(await call({ responseText: { limitBytes: 4 } })).toMatchObject({ responseText: { nextOffsetBytes: 4 } });
  const result = await call({ query: { limit: 1, order: "desc" }, responseText: {} }) as { data: string };
  expect(result.data).toContain(body.slice(0, 500));
});

it("returns ten complete large answers requested together by a run that has saved one before", async () => {
  const { call, body, authority, workspace } = await reader(300_000);
  // Every active capture reserves 1 GiB of the run's 4 GiB, so the slots must leave room for what was saved before.
  expect(await call({})).toMatchObject({ ok: true });
  const answers = await Promise.all(Array.from({ length: 10 }, () => call({}))) as {
    ok: boolean; error?: string; artifact: { artifactId: string; byteSize: number; sha256: string };
  }[];
  expect(answers.filter(answer => !answer.ok).map(answer => answer.error)).toEqual([]);
  for (const [index, { artifact }] of answers.entries()) {
    const { artifactId, byteSize, sha256 } = artifact;
    const destination = `answer-${index}.json`;
    await authority.execute({ tool: "download_artifact", callId: randomUUID(), arguments: { artifactId, byteSize, sha256, destination } });
    expect(JSON.parse(await readFile(join(workspace, destination), "utf8"))).toMatchObject([{ body }]);
  }
}, 120_000);

it("charges the stated compressed size of poorly compressible JSON to waiting reads", async () => {
  // Base64 of random bytes compresses to just over 5 MiB. Four answers fit in 24 MiB, not five.
  const { call, companyId } = await reader(randomBytes(5 * 1024 * 1024).toString("base64"));
  const calls = await server.db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${companyId}`}, 0))`);
    const pending = Array.from({ length: SLOTS + 5 }, () => call({}));
    await Promise.race(pending);
    // Keep every active slot occupied for one more read. It must also be refused while the four waiters stay queued.
    // If only an equal share is charged, both refusals come from expiry and the earlier waiters are lost.
    const extra = call({});
    await extra;
    return [...pending, extra];
  });
  const answers = await Promise.all(calls) as { ok: boolean; error?: string; retryAfter?: string }[];
  expect(answers.filter(answer => !answer.ok)).toMatchObject(Array(2).fill({
    error: "api_response_capture_busy", outcome: "read_failed", retryAfter: "2",
  }));
  expect(answers.filter(answer => answer.ok)).toHaveLength(SLOTS + 4);
}, 120_000);

it("bounds the bytes waiting for storage and returns retry advice when the queue is full", async () => {
  // Hold every active save at the database until the first refusal. Three more answers fit in 24 MiB, not four.
  // JSON can be compressed. Use a file whose response has a known, unencoded Content-Length.
  const { authority, companyId, agentId } = await server.fixture();
  const body = Buffer.alloc(7 * 1024 * 1024, "a");
  const saved = await server.storage.putFile({ companyId, namespace: "eval", originalFilename: "report.txt", contentType: "text/plain", body });
  const assetId = randomUUID();
  await server.db.insert(assets).values({ id: assetId, companyId, ...saved, createdByAgentId: agentId });
  const request = { operationId: "GET /api/assets/{assetId}/content", pathParams: { assetId }, saveResponse: true };
  const calls = await server.db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${companyId}`}, 0))`);
    const pending = Array.from({ length: SLOTS + 4 }, () => authority.execute({ tool: "call_api", callId: randomUUID(), arguments: request }));
    await Promise.race(pending);
    return pending;
  });
  const answers = await Promise.all(calls) as { ok: boolean; byteSize?: number }[];
  expect(answers.filter(answer => answer.ok).map(answer => answer.byteSize)).toEqual(Array(SLOTS + 3).fill(body.length));
  expect(answers.filter(answer => !answer.ok)).toMatchObject([
    { error: "api_response_capture_busy", outcome: "read_failed", retryAfter: "2" },
  ]);
}, 60_000);

it("drops cancelled reads from a run at its wait limit without making reservations for them", async () => {
  const { authority, companyId, request } = await reader();
  const cancel = new AbortController();
  const calls = await server.db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${companyId}`}, 0))`);
    const pending = Array.from({ length: SLOTS + RUN_WAITERS + 1 }, () =>
      authority.execute({ tool: "call_api", callId: randomUUID(), arguments: request }, cancel.signal));
    // The active captures cannot finish yet. This run fills its allowance before the last read is refused.
    await Promise.race(pending);
    cancel.abort();
    return pending;
  });
  const answers = await Promise.all(calls) as { ok: boolean; error?: string }[];
  expect(answers.filter(answer => answer.error === "api_response_capture_busy")).toHaveLength(1);
  expect(answers.filter(answer => answer.ok)).toHaveLength(SLOTS);
  expect(answers.filter(answer => answer.error === "api_transport_failure")).toHaveLength(RUN_WAITERS);
}, 60_000);

it("reports the active allowed types and only suggests usable alternatives through register_deliverable", async () => {
  const { authority, workspace } = await server.fixture();
  authority.binding.workspaceRoot = workspace;
  const file = await readFile(join(workspace, "sample.txt"));
  authority.binding.codeModeEnabled = true;
  const input = (contentType: string) => ({
    contentType, filename: "sample.log", title: "Log", contentRef: "sample.txt", byteSize: file.length,
    sha256: createHash("sha256").update(file).digest("hex"), idempotencyKey: randomUUID(),
  });
  const register = (contentType: string) => authority.execute({ tool: "register_deliverable", callId: randomUUID(), arguments: input(contentType) });
  const message = await register("model/example").then(() => "", (error: Error) => error.message);
  expect(message).toMatch(/^paperclip_runner_file_handoff_content_type_denied: /);
  const script = await authority.execute({ tool: "run_paperclip_script", callId: randomUUID(), arguments: {
    idempotencyKey: randomUUID(), args: input("model/example"),
    code: "try { await paperclip.register_deliverable(args); } catch (error) { return error.message; }",
  } });
  expect(script).toMatchObject({ result: message });
  const types = process.env.PAPERCLIP_ALLOWED_ATTACHMENT_TYPES?.toLowerCase().split(",").map(type => type.trim());
  expect(message).toContain(types?.join(", ") ?? "image/png, image/jpeg");
  if (!types || types.includes("text/*") || types.includes("text/plain")) {
    expect(message.split("Allowed types:")[0]).toMatch(/text file .*text\/plain/);
    await expect(register("text/plain")).resolves.toBeDefined();
  } else expect(message).not.toContain("text/plain");
  if (!types || types.includes("application/*") || types.includes("application/zip")) {
    expect(message.split("Allowed types:")[0]).toMatch(/\.zip .*application\/zip/);
  } else expect(message).not.toContain(".zip");
});
