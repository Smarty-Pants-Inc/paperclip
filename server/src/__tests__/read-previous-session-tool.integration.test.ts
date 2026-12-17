import { createHmac, randomBytes, randomUUID, timingSafeEqual } from "node:crypto";
import { createServer, type Server } from "node:http";
import type { AddressInfo } from "node:net";
import { mkdtemp, rm } from "node:fs/promises";
import { join } from "node:path";
import { tmpdir } from "node:os";
import { afterAll, beforeAll, beforeEach, describe, expect, it, vi } from "vitest";
import * as schema from "@paperclipai/db";
import { REDACTED_EVENT_VALUE } from "../redaction.js";
import { createRunOutputSecretStore, createRunSecretRedactionRegistry } from "../services/run-secret-redaction.js";
import {
  READ_PREVIOUS_SESSION, callReadPreviousSession, previousSessionDefinition,
} from "../services/native-runtime/previous-session-tool.js";
import { startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// read_previous_session: an agent whose kept conversation started over reads its OWN previous session. Real Postgres,
// the product's real secret registration and decryption, and the tool. The history service that reads the archive is
// proved on the real store in its own repository; here a loopback HTTP server answers its documented contract
// (POST /v1/previous-session, a pps1 bearer: HMAC-SHA-256 over company, agent, run and Pi session id) and checks the
// MAC exactly as the service does, so this test sees what the server asked for and signed.

// FAKE values with no credential shape, so only the product's registries can catch them.
const PREVIOUS_RUN_VALUE = "amber-quill-harbor-seventeen";
const OUTPUT_VALUE = "violet-meadow-compass-ninety";

type Page = { sessionId: string; total: number; from: number; next: number | null; earlier: number | null;
  tip: Record<string, unknown>; entries: Array<Record<string, unknown>> };

describe("read_previous_session", () => {
  let db: schema.Db;
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let directory: string;
  let reader: Server;
  const key = randomBytes(32);
  const requests: Array<Record<string, unknown>> = [];
  let answer: (body: Record<string, unknown>) => { status: number; body: unknown };
  const ids = {} as Record<"company" | "otherCompany" | "agent" | "otherAgent" | "caller" | "previous" | "older" | "otherAgentRun"
    | "otherCompanyRun" | "nativeSession" | "piSession" | "otherNativeSession" | "otherPiSession" | "fresh", string>;

  const page = (sessionId: string): Page => ({
    sessionId, total: 6, from: 2, next: null, earlier: 0,
    tip: { runId: ids.previous, part: null, settled: true, committedAt: "2026-12-17T06:12:00.000Z" },
    entries: [
      { index: 2, kind: "user", ts: "2026-12-17T06:10:00.000Z", text: "Any progress?" },
      { index: 3, kind: "assistant", ts: "2026-12-17T06:11:00.000Z", text: "Running the tests now." },
      { index: 4, kind: "tool_call", ts: "2026-12-17T06:11:00.000Z", text: `{"command":"deploy --token ${PREVIOUS_RUN_VALUE}"}`,
        toolName: "bash", toolCallId: "call_7" },
      { index: 5, kind: "tool_result", ts: "2026-12-17T06:12:00.000Z", text: `2 failed; env said ${OUTPUT_VALUE}`,
        toolName: "bash", toolCallId: "call_7", isError: true },
    ],
  });

  const call = (runId: string, input: unknown, companyId = ids.company, agentId = ids.agent) =>
    callReadPreviousSession(db, { companyId, agentId, runId }, input) as Promise<Record<string, unknown>>;

  beforeAll(async () => {
    directory = await mkdtemp(join(tmpdir(), "read-previous-session-"));
    vi.stubEnv("PAPERCLIP_HOME", directory);
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY_FILE", join(directory, "master.key"));
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "");
    database = await startEmbeddedPostgresTestDatabase("read-previous-session-");
    db = schema.createDb(database.connectionString);

    reader = createServer((request, response) => {
      const chunks: Buffer[] = [];
      request.on("data", chunk => chunks.push(chunk));
      request.on("end", () => {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8")) as Record<string, unknown>;
        const match = /^Bearer pps1\.([1-9][0-9]{0,11})\.([A-Za-z0-9_-]{43})$/.exec(request.headers.authorization ?? "");
        const want = createHmac("sha256", key).update(`pi-previous-session-v1\n${body.company}\n${body.agent}\n${body.runId}\n`
          + `${body.sessionId}\n${match?.[1]}`).digest();
        const signed = !!match && timingSafeEqual(Buffer.from(match[2]!, "base64url"), want)
          && Number(match[1]) > Date.now() / 1000 && Number(match[1]) <= Date.now() / 1000 + 300;
        requests.push({ ...body, signed, path: request.url, method: request.method });
        const reply = signed ? answer(body) : { status: 403, body: { code: "previous_session_refused" } };
        response.writeHead(reply.status, { "content-type": "application/json" }).end(JSON.stringify(reply.body));
      });
    });
    await new Promise<void>(resolve => reader.listen(0, "127.0.0.1", resolve));
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_URL", `http://127.0.0.1:${(reader.address() as AddressInfo).port}`);
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_KEY", key.toString("hex"));

    const [company, otherCompany] = await db.insert(schema.companies)
      .values([{ name: "PrevCo", issuePrefix: "PRV" }, { name: "OtherCo", issuePrefix: "OTH" }]).returning();
    ids.company = company!.id; ids.otherCompany = otherCompany!.id;
    vi.stubEnv("PAPERCLIP_PREVIOUS_SESSION_COMPANY_IDS", `${ids.company},${ids.otherCompany}`);
    const [agent, otherAgent] = await db.insert(schema.agents).values([
      { companyId: ids.company, name: "Builder", adapterType: "pi_local" },
      { companyId: ids.company, name: "Reviewer", adapterType: "pi_local" }]).returning();
    ids.agent = agent!.id; ids.otherAgent = otherAgent!.id;
    const [stranger] = await db.insert(schema.agents).values({ companyId: ids.otherCompany, name: "Stranger", adapterType: "pi_local" }).returning();
    Object.assign(ids, { nativeSession: randomUUID(), piSession: randomUUID(), otherNativeSession: randomUUID(), otherPiSession: randomUUID() });
    const native = { status: "succeeded", scopeKind: "company" as const, runtimeMode: "native", driverKind: "pi_rpc" };
    const at = (minute: number) => new Date(Date.UTC(2026, 11, 17, 6, minute));
    const [older, previous, caller, fresh, otherAgentRun, otherCompanyRun] = await db.insert(schema.heartbeatRuns).values([
      // The previous session ran over two runs; the later one holds its tip.
      { ...native, companyId: ids.company, agentId: ids.agent, nativeSessionId: ids.nativeSession, sessionIdAfter: ids.piSession, createdAt: at(0) },
      { ...native, companyId: ids.company, agentId: ids.agent, nativeSessionId: ids.nativeSession, sessionIdAfter: ids.piSession, createdAt: at(10) },
      // This run started over: its own fresh-session selection names the previous session.
      { ...native, status: "running", companyId: ids.company, agentId: ids.agent, nativeSessionId: randomUUID(), createdAt: at(20),
        runnerProfileJson: { sessionContinuity: { freshWithPriorConversation: true, reason: "checkpoint_rejected",
          previousNativeSessionId: ids.nativeSession, previousProviderSessionId: ids.piSession } } },
      // A run that did not start over.
      { ...native, status: "running", companyId: ids.company, agentId: ids.agent, nativeSessionId: randomUUID(), createdAt: at(21) },
      { ...native, companyId: ids.company, agentId: ids.otherAgent, nativeSessionId: ids.otherNativeSession, sessionIdAfter: ids.otherPiSession, createdAt: at(5) },
      { ...native, companyId: ids.otherCompany, agentId: stranger!.id, nativeSessionId: randomUUID(), sessionIdAfter: randomUUID(), createdAt: at(5) },
    ]).returning();
    Object.assign(ids, { older: older!.id, previous: previous!.id, caller: caller!.id, fresh: fresh!.id,
      otherAgentRun: otherAgentRun!.id, otherCompanyRun: otherCompanyRun!.id });
    // Real product writes: a value registered for the previous run, and an environment value of the previous session's
    // earlier run under the output registry.
    await createRunSecretRedactionRegistry(db).register(ids.company, ids.previous, PREVIOUS_RUN_VALUE);
    await createRunOutputSecretStore(db).registerAll(ids.company, ids.older, [OUTPUT_VALUE]);
  });

  beforeEach(() => {
    requests.length = 0;
    answer = body => ({ status: 200, body: page(String(body.sessionId)) });
  });

  afterAll(async () => {
    await new Promise<void>(resolve => reader?.close(() => resolve()));
    await database?.cleanup();
    vi.unstubAllEnvs();
    if (directory) await rm(directory, { recursive: true, force: true });
  });

  it("is offered only where it is configured, with the start-over line's name", () => {
    expect(READ_PREVIOUS_SESSION).toBe("read_previous_session");
    expect(previousSessionDefinition(ids.company)?.name).toBe(READ_PREVIOUS_SESSION);
    expect(previousSessionDefinition(randomUUID())).toBeNull();
  });

  it("an agent whose conversation started over reads its previous session's last turn, tool call and result included", async () => {
    const result = await call(ids.caller, {});
    // The server asked for the previous session's LAST run, by its Pi id, for this company and agent, and signed it.
    expect(requests).toEqual([{ company: ids.company, agent: ids.agent, runId: ids.previous, sessionId: ids.piSession,
      signed: true, path: "/v1/previous-session", method: "POST" }]);
    expect(result.outcome).toBeUndefined();
    expect(result.sessionId).toBe(ids.piSession);
    expect(result.total).toBe(6);
    const entries = result.entries as Array<Record<string, unknown>>;
    expect(entries.map(entry => [entry.index, entry.kind, entry.toolCallId ?? null])).toEqual([
      [2, "user", null], [3, "assistant", null], [4, "tool_call", "call_7"], [5, "tool_result", "call_7"]]);
  });

  it("masks every registered value of the previous session's runs in the text, never an id", async () => {
    const result = await call(ids.caller, { sessionId: ids.piSession });
    const served = JSON.stringify(result);
    expect(served).not.toContain(PREVIOUS_RUN_VALUE);
    expect(served).not.toContain(OUTPUT_VALUE);
    const entries = result.entries as Array<Record<string, unknown>>;
    expect(entries[2]!.text).toBe(`{"command":"deploy --token ${REDACTED_EVENT_VALUE}"}`);
    expect(entries[3]!.text).toBe(`2 failed; env said ${REDACTED_EVENT_VALUE}`);
    expect(entries[3]!.toolCallId).toBe("call_7");
    expect(result.sessionId).toBe(ids.piSession);
  });

  it("masks a value cut at the 4,000-character edge, then marks the cut after the mask", async () => {
    // The service cuts without a marker and says how much it cut; the cut ends inside a registered value.
    const cutText = `${"y".repeat(3_985)}${PREVIOUS_RUN_VALUE.slice(0, 15)}`;
    answer = body => ({ status: 200, body: { ...page(String(body.sessionId)), entries: [
      { index: 5, kind: "tool_result", ts: "2026-12-17T06:12:00.000Z", text: cutText, truncated: true, cutChars: 120,
        toolName: "bash", toolCallId: "call_7", isError: false }] } });
    const result = await call(ids.caller, {});
    const [entry] = result.entries as Array<Record<string, unknown>>;
    expect(entry!.text).toBe(`${"y".repeat(3_985)}${REDACTED_EVENT_VALUE}…[cut: 120 more characters]`);
    expect(entry).toMatchObject({ truncated: true, toolCallId: "call_7" });
    expect(entry).not.toHaveProperty("cutChars");
    expect(JSON.stringify(result)).not.toContain(PREVIOUS_RUN_VALUE.slice(0, 8));
  });

  it("accepts the previous session by its Paperclip native id too, and reads the same Pi session", async () => {
    const result = await call(ids.caller, { sessionId: ids.nativeSession, from: 0, limit: 2 });
    expect(result.outcome).toBeUndefined();
    expect(requests).toMatchObject([{ runId: ids.previous, sessionId: ids.piSession, from: 0, limit: 2, signed: true }]);
  });

  it("refuses another agent's session, another company's, and a run that did not start over, without asking the store", async () => {
    for (const [runId, input, companyId] of [
      [ids.caller, { sessionId: ids.otherPiSession }, ids.company],
      [ids.caller, { sessionId: ids.otherNativeSession }, ids.company],
      [ids.caller, { sessionId: randomUUID() }, ids.company],
      [ids.caller, {}, ids.otherCompany],
      [ids.fresh, {}, ids.company],
    ] as const) {
      const result = await call(runId, input, companyId);
      expect(result).toMatchObject({ outcome: "failed", code: "read_previous_session_not_yours" });
      expect(String(result.message)).toMatch(/only the session this conversation started over from/);
    }
    expect(requests).toEqual([]);
  });

  it("fails closed when the store holds the session incompletely: an error that says so, and no entries", async () => {
    answer = () => ({ status: 409, body: { code: "previous_session_incomplete", message: "part 2 was exported but never sealed" } });
    const result = await call(ids.caller, {});
    expect(result).toMatchObject({ outcome: "failed", code: "read_previous_session_incomplete" });
    expect(String(result.message)).toMatch(/not stored whole/);
    expect(result).not.toHaveProperty("entries");
  });

  it("says so when the store holds the session only up to a mid-turn cut", async () => {
    answer = body => ({ status: 200, body: { ...page(String(body.sessionId)), tip: { runId: ids.previous, part: 2, settled: false,
      committedAt: "2026-12-17T06:12:00.000Z" } } });
    const result = await call(ids.caller, {});
    expect(result.note).toMatch(/This session may have continued after this point \(not sealed\)/);
    expect((result.entries as unknown[]).length).toBe(4);
  });

  it("fails closed when the store cannot be read", async () => {
    answer = () => ({ status: 503, body: { code: "previous_session_unavailable" } });
    expect(await call(ids.caller, {})).toMatchObject({ outcome: "failed", code: "read_previous_session_unavailable" });
  });
});
