// test-budget:allow-standalone-db: counts a tool call's statements, and registers a value between two of them with a trigger.
import { randomUUID } from "node:crypto";
import { connectionGrants, createDb, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRuns, toolActionRequests, toolInvocations, toolPolicies } from "@paperclipai/db";
import { eq, sql } from "drizzle-orm";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import { createToolGatewayService } from "../services/tool-gateway.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { createListingFixture, recordingDb } from "./helpers/tool-gateway-listing-fixture.js";

const support = await getEmbeddedPostgresTestSupport();

// A tool call masks the values its run registered three times: in the invocation it records, in the audit of the decision
// (and the call's events after it), and in the result. Each is one read of the run, made when its text is written.
describe.skipIf(!support.supported)("the run's secret values in one tool call", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let answer: () => Promise<string> = async () => "ok";

  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("run-values-read-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterEach(async () => {
    vi.unstubAllGlobals();
    answer = async () => "ok";
    await db.execute(sql`drop trigger if exists register_late on tool_invocations`);
  });
  afterAll(async () => { await database?.cleanup(); });

  /** The outside tool server. Everything of ours is real. */
  function outsideServer() {
    const realFetch = globalThis.fetch;
    vi.stubGlobal("fetch", vi.fn(async (url: unknown, init?: RequestInit) => {
      const href = String(url instanceof URL ? url.href : typeof url === "string" ? url : (url as Request).url);
      if (!href.startsWith("https://8.8.8.8")) return realFetch(url as never, init);
      const rpc = init?.body ? JSON.parse(String(init.body)) : {};
      if (rpc.method === "notifications/initialized") return new Response(null, { status: 202 });
      const result = rpc.method === "initialize"
        ? { protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "fixture", version: "1" } }
        : { content: [{ type: "text", text: await answer() }] };
      return new Response(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result }), { status: 200, headers: { "content-type": "application/json" } });
    }));
  }

  async function setup() {
    outsideServer();
    const fixture = await createListingFixture(db, 6);
    await db.insert(connectionGrants).values({ companyId: fixture.company.id, connectionId: fixture.connection.id,
      kind: "organization", isDefault: true, status: "active" });
    const recorder = recordingDb(db);
    const gateway = createToolGatewayService(recorder.db);
    const auth = { gatewayPublicId: fixture.namedGateway.gatewayPublicId, bearerToken: fixture.token.token };
    const tool = (await gateway.listToolsForNamedGateway(auth)).find(item => item.catalogEntryId === fixture.entries[4]!.id)!;
    const call = (query: string) => gateway.executeTool({ ...auth, sessionToken: auth.bearerToken, tool: tool.name, parameters: { query } });
    await call("warm up");
    recorder.statements.length = 0;
    /** What the call's audit rows, events and activity rows hold, as text. */
    const records = async () => Object.fromEntries(await Promise.all(["tool_access_audit_events", "tool_call_events", "activity_log"].map(async table => {
      const rows = await db.execute<{ row: string }>(sql`select to_jsonb(t)::text as row from ${sql.identifier(table)} t where company_id = ${fixture.company.id}`);
      return [table, [...rows].map(item => item.row)] as const;
    })));
    const invocation = async (id: string) => (await db.select().from(toolInvocations).where(eq(toolInvocations.id, id)))[0]!;
    return { companyId: fixture.company.id, agentId: fixture.agent.id, runId: fixture.run.id, recorder, call, records, invocation };
  }

  const registers = {
    "a tool's value": (companyId: string, runId: string, value: string) => createRunSecretRedactionRegistry(db).registerToolValues(companyId, runId, [value]),
    "an output secret": (companyId: string, runId: string, value: string) => createRunOutputSecretStore(db).registerAll(companyId, runId, [value]),
  };
  const keys = { "a tool's value": "paperclipSecretRedactions", "an output secret": "paperclipOutputSecretRedactions" };
  const kinds = ["a tool's value", "an output secret"] as const;

  /** Registers the value for the call's run as its invocation is inserted: after that text's read, before the audit's. */
  async function registerRightAfterTheInvocation(target: { companyId: string; agentId: string; runId: string }, kind: typeof kinds[number], value: string) {
    const [other] = await db.insert(heartbeatRuns).values({ companyId: target.companyId, agentId: target.agentId, status: "succeeded", contextSnapshot: {} }).returning();
    await registers[kind](target.companyId, other!.id, value);
    await rightAfterTheInvocation(target.runId, `(select jsonb_build_object('${keys[kind]}', context_snapshot -> '${keys[kind]}') from heartbeat_runs where id = '${other!.id}')`);
  }

  /** Adds `context` (SQL) to the run's saved context as the call's invocation is inserted. */
  async function rightAfterTheInvocation(runId: string, context: string) {
    await db.execute(sql.raw(`create or replace function register_late() returns trigger language plpgsql as $$ begin
      update heartbeat_runs set context_snapshot = context_snapshot || ${context} where id = '${runId}';
      return new; end $$`));
    await db.execute(sql`create trigger register_late after insert on tool_invocations for each row execute function register_late()`);
  }
  const unreadable = JSON.stringify({ paperclipOutputSecretRedactions: [{ fingerprintSha256: "0".repeat(64), material: { scheme: "unreadable" } }] });

  it("reads the run's values once for each text it writes, within 50 statements", async () => {
    const { recorder, call } = await setup();
    await call("x");
    const at = (pattern: RegExp) => recorder.statements.flatMap((statement, index) => pattern.test(statement) ? [index] : []);
    const reads = at(/paperclip(Output)?SecretRedactions/);
    const [recorded] = at(/^insert into "tool_invocations"/), [audited] = at(/^insert into "tool_access_audit_events"/);
    const [finished] = at(/^update "tool_invocations" set "status" = \$1, "result_hash"/);
    expect(reads).toHaveLength(3);
    expect(reads[0]).toBe(recorded! - 1);
    expect(reads[1]).toBe(audited! - 1);
    expect(reads[2]).toBeGreaterThan(audited!);
    expect(reads[2]).toBeLessThan(finished!);
    // The tool answered at once: there is no provider task to mark as delivered.
    expect(at(/"tool_mcp_tasks"/)).toEqual([]);
    expect(recorder.statements.length).toBeLessThanOrEqual(50);
  });

  it.each(kinds)("masks %s registered before the call in every record of its arguments", async (kind) => {
    const { companyId, runId, call, records, invocation } = await setup();
    const value = `made-up-early-${randomUUID()}`;
    await registers[kind](companyId, runId, value);
    const { invocationId } = await call(`use ${value} now`);
    expect(JSON.stringify(await invocation(invocationId))).not.toContain(value);
    expect(JSON.stringify(await records())).not.toContain(value);
  });

  it.each(kinds)("masks %s registered between two reads in everything written after it", async (kind) => {
    const target = await setup();
    const value = `made-up-late-${randomUUID()}`;
    await registerRightAfterTheInvocation(target, kind, value);
    const { invocationId } = await target.call(`use ${value} now`);
    // The invocation was written before the value was registered. This shows that the value came between the two reads.
    expect((await target.invocation(invocationId)).argumentsSummary?.summary).toContain(value);
    for (const [table, rows] of Object.entries(await target.records())) expect(rows.filter(row => row.includes(value)), table).toEqual([]);
  });

  it.each(kinds)("masks %s registered between two reads on the approval card", async (kind) => {
    const target = await setup();
    await db.insert(toolPolicies).values({ companyId: target.companyId, name: "Ask first", policyType: "require_approval", selectors: {}, priority: 1 });
    const value = `made-up-card-${randomUUID()}`;
    await registerRightAfterTheInvocation(target, kind, value);
    await expect(target.call(`use ${value} now`)).rejects.toMatchObject({ reasonCode: "approval_required" });
    const [request] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, target.companyId));
    expect((await target.invocation(request!.invocationId)).argumentsSummary?.summary).toContain(value);
    expect(request!.canonicalArgumentsSummary?.summary).toContain("use ");
    expect(JSON.stringify(request)).not.toContain(value);
    const cards = await db.execute<{ row: string }>(sql`select to_jsonb(t)::text as row from issue_thread_interactions t where company_id = ${target.companyId}`);
    expect(cards.length).toBeGreaterThan(0);
    expect(JSON.stringify([...cards])).not.toContain(value);
  });

  it.each(kinds)("masks %s registered while the tool runs in the stored result", async (kind) => {
    const { companyId, runId, call, records, invocation } = await setup();
    const value = `made-up-during-${randomUUID()}`;
    answer = async () => { await registers[kind](companyId, runId, value); return `the value is ${value}`; };
    const { invocationId } = await call("x");
    const stored = await invocation(invocationId);
    expect(stored.status).toBe("succeeded");
    expect(stored.resultSummary?.summary).toContain("the value is ");
    expect(JSON.stringify(stored)).not.toContain(value);
    expect(JSON.stringify(await records())).not.toContain(value);
  });

  it("withholds every text when the run's values cannot be read", async () => {
    const { runId, call, records, invocation } = await setup();
    await db.execute(sql`update heartbeat_runs set context_snapshot = context_snapshot || ${unreadable}::jsonb where id = ${runId}`);
    answer = async () => "made-up answer text";
    const { invocationId } = await call("made-up argument text");
    const stored = await invocation(invocationId);
    expect(stored.status).toBe("succeeded");
    for (const text of ["made-up argument text", "made-up answer text"]) {
      expect(JSON.stringify(stored)).not.toContain(text);
      expect(JSON.stringify(await records())).not.toContain(text);
    }
  });

  it("withholds what is written after the values stop being readable between two reads", async () => {
    const { runId, call, records, invocation } = await setup();
    await rightAfterTheInvocation(runId, `'${unreadable}'::jsonb`);
    const { invocationId } = await call("made-up argument text");
    expect((await invocation(invocationId)).argumentsSummary?.summary).toContain("made-up argument text");
    expect(JSON.stringify(await records())).not.toContain("made-up argument text");
  });
});
