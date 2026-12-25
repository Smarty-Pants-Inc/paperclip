// Fork: the large answers of a company's agents are saved side by side. One agent's row can be held for long, for example while its
// files are copied for a start. Only that agent's answer waits for it. Real routes, PostgreSQL and file storage.
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { agents, assets, heartbeatRuns, issues, runnerApiResponseReservations, withDedicatedDbConnection } from "@paperclipai/db";
import { afterAll, afterEach, beforeAll, beforeEach, expect, it, vi } from "vitest";
import { startRunnerApiTestServer } from "../../__tests__/helpers/runner-api-server.js";
import type { ToolGatewayService } from "../tool-gateway.js";
import { createAssignedMcpTools } from "./assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "./paperclip-runner-tool-authority.js";
import { RUNNER_API_RESPONSE_MAX_BYTES } from "./runner-api-response-limits.js";
import { RUNNER_TOOL_RESULT_MAX_BYTES } from "./runner-tool-results.js";

// test-budget:allow-standalone-db: Row and advisory locks of several connections on one company.
let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => { server = await startRunnerApiTestServer(); }, 60_000);
afterAll(async () => { await server?.close(); });
beforeEach(() => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  vi.stubEnv("PAPERCLIP_RUNNER_API_CAPTURE_EVICTION", "off");
  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(1024 * RUNNER_API_RESPONSE_MAX_BYTES));
});
afterEach(() => vi.unstubAllEnvs());

type Fixture = Awaited<ReturnType<typeof server.fixture>>;
type Hooks = { result?(): Promise<void>; upload?(): Promise<void> };
type Answer = { artifact?: { artifactId: string }; responseCaptureError?: string };

/** A run whose assigned tool gives an answer that is too large for the turn, so it is saved. */
async function saver(binding: { companyId: string; agentId: string; issueId: string; runId: string; apiUrl: string }, hooks: Hooks = {}) {
  const assignedMcpTools = await createAssignedMcpTools({ gatewayPublicId: "fixture", bearerToken: "fixture", gateway: {
    listToolsForNamedGateway: async () => [{ name: "app:write", displayName: "Write", description: "Fixture action", parametersSchema: { type: "object" },
      pluginId: "fixture", providerType: "mcp_remote_http", risk: "write" }],
    executeTool: async () => { await hooks.result?.(); return { status: "completed", result: { content: randomUUID() + "x".repeat(RUNNER_TOOL_RESULT_MAX_BYTES + 1024) } }; },
  } as unknown as ToolGatewayService });
  const storage: typeof server.storage = Object.assign(Object.create(server.storage), {
    putFile: async (...args: Parameters<typeof server.storage.putFile>) => { const saved = await server.storage.putFile(...args); await hooks.upload?.(); return saved; } });
  const authority = new PaperclipRunnerToolAuthority(server.db, { ...binding, storage, apiToolsEnabled: true, assignedMcpTools });
  return () => authority.execute({ tool: assignedMcpTools.definitions()[0]!.name as string, callId: randomUUID(), arguments: {} }) as Promise<Answer>;
}

/** Another agent of the same company, at work on its own task. */
async function colleague(fixture: Fixture) {
  const [agent] = await server.db.insert(agents).values({ companyId: fixture.companyId, name: "Colleague", adapterType: "paperclip_runner",
    adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } } }).returning();
  const [issue] = await server.db.insert(issues).values({ companyId: fixture.companyId, projectId: fixture.projectId, title: "Another task", status: "in_progress",
    assigneeAgentId: agent!.id }).returning();
  const [run] = await server.db.insert(heartbeatRuns).values({ companyId: fixture.companyId, agentId: agent!.id, status: "running", runtimeMode: "native",
    nativeIssueId: issue!.id, invocationSource: "assignment", triggerDetail: "system", contextSnapshot: { issueId: issue!.id } }).returning();
  await server.db.update(issues).set({ executionRunId: run!.id }).where(eq(issues.id, issue!.id));
  return { companyId: fixture.companyId, apiUrl: fixture.apiUrl, agentId: agent!.id, issueId: issue!.id, runId: run!.id };
}
const waiting = async () => (await server.db.execute(sql`select 1 from pg_stat_activity where datname = current_database() and wait_event_type = 'Lock'`)).length;
const within = <T>(work: Promise<T>, ms: number) => Promise.race([work, new Promise<"still waiting">(resolve => setTimeout(() => resolve("still waiting"), ms).unref())]);

it.each(["reserves the room for its answer", "writes down the file of its answer"])("one agent's answer doesn't wait for another agent whose row is held when that one %s", async when => {
  const fixture = await server.fixture(), other = await saver(await colleague(fixture));
  let free!: () => void, held!: () => void;
  const freed = new Promise<void>(resolve => { free = resolve; }), taken = new Promise<void>(resolve => { held = resolve; });
  let holder: Promise<unknown> = Promise.resolve();
  // As a start does that copies the agent's files: the row is locked on another connection until that is over.
  const hold = async () => {
    holder = withDedicatedDbConnection(server.db, db => db.transaction(async tx => {
      await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, fixture.agentId)).for("update");
      held();
      await freed;
    }));
    await taken;
  };
  const first = await saver(fixture, when.startsWith("reserves") ? { result: hold } : { upload: hold });
  const mine = first();
  try {
    await taken;
    await expect.poll(waiting, { timeout: 15_000 }).toBeGreaterThan(0);
    expect(await within(other(), 10_000), "the other agent's answer").toMatchObject({ artifact: { artifactId: expect.any(String) } });
  } finally { free(); await holder; }
  expect(await mine, "and the first one's, once its row is free").toMatchObject({ artifact: { artifactId: expect.any(String) } });
}, 60_000);

it("saves the answers of one run and of two agents side by side", async () => {
  const fixture = await server.fixture(), first = await saver(fixture), other = await saver(await colleague(fixture));
  const answers = await Promise.all(Array.from({ length: 10 }, (_, index) => index % 2 ? other() : first()));
  expect(answers.map(answer => answer.responseCaptureError)).toEqual(answers.map(() => undefined));
  const saved = await server.db.select().from(runnerApiResponseReservations).where(eq(runnerApiResponseReservations.companyId, fixture.companyId));
  expect(new Set(saved.map(row => row.assetId)).size).toBe(10);
  const [run] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, fixture.runId));
  const own = await server.db.select().from(assets).where(eq(assets.createdByAgentId, fixture.agentId));
  expect(run!.resultJson?.apiResponseCaptureBytes, "the run is charged for its files only").toBe(own.filter(row => row.objectKey.includes("/runner-api/")).reduce((sum, row) => sum + row.byteSize, 0));
}, 60_000);

it("lets only one of two agents pass when the company has room for one answer", async () => {
  vi.stubEnv("PAPERCLIP_RUNNER_API_COMPANY_CAPTURE_MAX_BYTES", String(RUNNER_API_RESPONSE_MAX_BYTES + 1024));
  const fixture = await server.fixture();
  let reached = 0, free!: () => void;
  const freed = new Promise<void>(resolve => { free = resolve; });
  const upload = async () => { reached++; await freed; };
  const first = await saver(fixture, { upload }), other = await saver(await colleague(fixture), { upload });
  // Both ask at the same moment: they wait for the company's lock together.
  const calls = await withDedicatedDbConnection(server.db, db => db.transaction(async tx => {
    await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended(${`runner-api-capture:${fixture.companyId}`}, 0))`);
    const both = [first(), other()];
    await expect.poll(waiting, { timeout: 15_000 }).toBeGreaterThan(1);
    return { both };
  }));
  await expect.poll(() => reached, { timeout: 15_000 }).toBe(1);
  const refused = await Promise.race(calls.both);
  expect(refused.responseCaptureError).toBe("api_response_company_storage_limit");
  free();
  const answers = await Promise.all(calls.both);
  expect(answers.filter(answer => answer.artifact)).toHaveLength(1);
  expect(reached).toBe(1);
}, 60_000);
