import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { chatActions, chatEndpoints, connectionGrants, createDb, toolCatalogEntries, toolConnections, toolInvocations, toolPolicies } from "@paperclipai/db";
import type { VercelConnectClient } from "../services/vercel-connect.js";
import {
  createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres, runSessionInput,
} from "./helpers/tool-gateway-service-harness.js";
import { remoteCallNeverSent, saysSessionEnded, slackWriteNotRepeated } from "../services/tool-failed-replay.fork.js";

// An agent saves a note, the save fails, Paperclip says "Retry the action explicitly", and the agent sends the same call again.
type Call = { method?: string; id?: string; params?: { arguments?: { content?: string } } };
type Trouble = "none" | "away" | "refused" | "breaks off after saving" | "network goes away after saving" | "bad gateway" | "app's own 404 after saving";

/** A memory server with sessions, as MCP describes them: an unknown session number answers 404 and nothing runs. */
function memoryServer() {
  const state = { trouble: "none" as Trouble, session: 1, saved: [] as string[], calls: 0 };
  const refused = () => Object.assign(new TypeError("fetch failed"), { cause: Object.assign(new Error("connect ECONNREFUSED"), { code: "ECONNREFUSED", syscall: "connect" }) });
  return {
    state,
    restart() { state.session += 1; state.trouble = "none"; },
    async request(_url: string, init: RequestInit) {
      const call = JSON.parse(String(init.body ?? "{}")) as Call;
      if (state.trouble === "away") return new Response("<html>502</html>", { status: 502 });
      if (state.trouble === "refused") throw refused();
      const answer = (result: unknown) => Response.json({ jsonrpc: "2.0", id: call.id, result }, { headers: { "mcp-session-id": `session-${state.session}` } });
      if (call.method === "initialize") return answer({ protocolVersion: "2025-06-18", capabilities: { tools: {} }, serverInfo: { name: "memory", version: "1" } });
      if (new Headers(init.headers).get("mcp-session-id") !== `session-${state.session}`) {
        return Response.json({ jsonrpc: "2.0", id: "server-error", error: { code: -32600, message: "Session not found" } }, { status: 404 });
      }
      if (call.method !== "tools/call") return new Response(null, { status: 202 });
      state.calls += 1;
      if (state.trouble === "bad gateway") return new Response("<html>502</html>", { status: 502 });
      state.saved.push(call.params?.arguments?.content ?? "");
      if (state.trouble === "breaks off after saving") throw Object.assign(new TypeError("fetch failed"), { cause: Object.assign(new Error("other side closed"), { code: "UND_ERR_SOCKET" }) });
      if (state.trouble === "network goes away after saving") throw Object.assign(new TypeError("fetch failed"), { cause: Object.assign(new Error("read EHOSTUNREACH"), { code: "EHOSTUNREACH", syscall: "read" }) });
      if (state.trouble === "app's own 404 after saving") return Response.json({ jsonrpc: "2.0", id: call.id, error: { code: -32000, message: "Checkout session not found" } }, { status: 404 });
      return answer({ content: [{ type: "text", text: "accepted" }] });
    },
  };
}

describeToolGatewayEmbeddedPostgres("the same write again after it failed", () => {
  const h = createToolGatewayDbHarness();
  let db!: ReturnType<typeof createDb>;
  beforeAll(() => { db = h.db; });

  async function fixture(options: { renewsSignIn?: boolean } = {}) {
    const { company, agent, run } = await createRunFixture(db);
    const { connection, catalogEntry } = await createRemoteMcpToolFixture(db, company.id);
    await db.update(toolConnections).set({ config: { url: "https://8.8.8.8/mcp", mcpSessionRequired: true, mcpProtocolVersion: "2025-06-18" } })
      .where(eq(toolConnections.id, connection.id));
    await db.update(toolCatalogEntries).set({ name: "retain", toolName: "retain", riskLevel: "write", isReadOnly: false, isWrite: true })
      .where(eq(toolCatalogEntries.id, catalogEntry.id));
    await db.insert(toolPolicies).values({ companyId: company.id, name: "Allow saving", policyType: "allow", selectors: { riskLevel: "write" } });
    const server = memoryServer();
    // A sign-in the provider no longer takes: it answers 401 and runs nothing, and Paperclip fetches a new one.
    let signIns = 0;
    const vercelConnectClient: VercelConnectClient = {
      getConnectorMetadata: vi.fn(), startAuthorization: vi.fn(), revoke: vi.fn(), evict: vi.fn(),
      getToken: async (_request, how) => {
        if (how?.forceRefresh) signIns += 1;
        return { token: `sign-in-${signIns}`, tokenId: `id-${signIns}`, expiresAt: Date.now() + 60_000, connector: { id: "scl_memory", uid: "memory", type: "api-key" } };
      },
    };
    if (options.renewsSignIn) {
      await db.update(toolConnections).set({ credentialSource: "vercel_connect", credentialRefs: [], credentialSecretRefs: [],
        externalCredential: { provider: "vercel_connect", connectorId: "scl_memory", connectorUid: "memory", service: "memory", connectorType: "api-key",
          principalMode: "app", headerName: "Authorization", headerPrefix: "Bearer ", scopes: ["*"] } }).where(eq(toolConnections.id, connection.id));
      await db.update(connectionGrants).set({ externalCredential: { provider: "vercel_connect", subjectType: "app" } })
        .where(eq(connectionGrants.connectionId, connection.id));
    }
    // Holds the next claim of a repeat after the repeat has read the earlier try, until it is let go.
    const held: { next: (() => void) | null; letGo: Promise<void> | null } = { next: null, letGo: null };
    const heldDb = new Proxy(db, { get(target, key) {
      const real = Reflect.get(target, key) as unknown;
      if (key !== "update") return typeof real === "function" ? real.bind(target) : real;
      return (table: typeof toolInvocations) => ({ set: (values: Partial<typeof toolInvocations.$inferInsert>) => {
        const update = target.update(table).set(values);
        const reached = held.next;
        if (!reached || table !== toolInvocations || values.status !== "authorized") return update;
        held.next = null;
        return { where: (row: Parameters<typeof update.where>[0]) => ({ returning: async (columns: { id: typeof toolInvocations.id }) => {
          reached();
          await held.letGo;
          return update.where(row).returning(columns);
        } }) };
      } });
    } }) as typeof db;
    const gateway = createTestToolGatewayService(heldDb, {
      vercelConnectClient,
      remoteHttpRequest: async (url, init) => {
        const call = JSON.parse(String(init.body ?? "{}")) as Call;
        if (options.renewsSignIn && call.method === "tools/call" && new Headers(init.headers).get("authorization") === "Bearer sign-in-0") {
          return new Response(null, { status: 401 });
        }
        return server.request(url, init);
      },
    });
    const session = await gateway.createSession(runSessionInput(company, agent, run));
    const tool = (await gateway.listToolsForSession(session.token)).find((candidate) => candidate.providerType === "mcp_remote_http")!;
    const save = (content: string, idempotencyKey?: string) =>
      gateway.executeTool({ sessionToken: session.token, tool: tool.name, parameters: { content }, ...(idempotencyKey ? { idempotencyKey } : {}) });
    const rows = () => db.select({ status: toolInvocations.status, errorCode: toolInvocations.errorCode }).from(toolInvocations)
      .where(eq(toolInvocations.companyId, company.id));
    return { server, save, rows, held, companyId: company.id };
  }
  const notRepeated = { status: 409, reasonCode: "failed_call_not_repeated", message: expect.stringMatching(/NOT sent again.*may have gone through.*changed arguments/s) };

  it("runs once more when the server had restarted and the old session was refused", async () => {
    const f = await fixture();
    await f.save("first note");
    f.server.restart();
    await expect(f.save("second note")).rejects.toMatchObject({ message: expect.stringContaining("session expired") });
    expect(f.server.state.saved).toEqual(["first note"]);
    await expect(f.save("second note")).resolves.toMatchObject({ status: "completed" });
    expect(f.server.state.saved).toEqual(["first note", "second note"]);
    expect(await f.rows()).toEqual([{ status: "succeeded", errorCode: null }, { status: "succeeded", errorCode: null }]);
  }, 40_000);

  it.each(["away", "refused"] as const)("runs once more when the server was %s while the session was being opened", async (trouble) => {
    const f = await fixture();
    f.server.state.trouble = trouble;
    await expect(f.save("a note")).rejects.toMatchObject({ reasonCode: "mcp_remote_fetch_failed", message: expect.stringContaining("before it was sent") });
    f.server.restart();
    await expect(f.save("a note")).resolves.toMatchObject({ status: "completed" });
    expect(f.server.state.saved).toEqual(["a note"]);
  }, 40_000);

  it("runs once more when the connection for the call itself was refused, as often as it is still refused", async () => {
    const f = await fixture();
    await f.save("first note");
    f.server.state.trouble = "refused";
    await expect(f.save("second note")).rejects.toMatchObject({ message: expect.stringContaining("before it was sent") });
    await expect(f.save("second note")).rejects.toMatchObject({ message: expect.stringContaining("before it was sent") });
    f.server.state.trouble = "none";
    await expect(f.save("second note")).resolves.toMatchObject({ status: "completed" });
    expect(f.server.state.saved).toEqual(["first note", "second note"]);
  }, 40_000);

  it("is not sent again after the provider refused an old sign-in and Paperclip renewed it: a 401 does not say that nothing was done", async () => {
    const f = await fixture({ renewsSignIn: true });
    await expect(f.save("a note")).rejects.toMatchObject({ reasonCode: "oauth_refreshed_retry_required", message: expect.stringContaining("Look whether it went through") });
    await expect(f.save("a note")).rejects.toMatchObject(notRepeated);
    expect(f.server.state.saved).toEqual([]);
    await expect(f.save("a note, sent on purpose")).resolves.toMatchObject({ status: "completed" });
  }, 40_000);

  it.each(["breaks off after saving", "network goes away after saving", "app's own 404 after saving", "bad gateway"] as const)("never sends it twice when the call may have run (%s), and says so in words", async (trouble) => {
    const f = await fixture();
    await f.save("first note");
    f.server.state.trouble = trouble;
    await expect(f.save("a payment")).rejects.toMatchObject({ status: 502 });
    const calls = f.server.state.calls;
    f.server.state.trouble = "none";
    await expect(f.save("a payment")).rejects.toMatchObject(notRepeated);
    expect(f.server.state.calls).toBe(calls);
    await expect(f.save("a payment, sent on purpose")).resolves.toMatchObject({ status: "completed" });
    expect(f.server.state.calls).toBe(calls + 1);
  }, 40_000);

  it("runs once more when Paperclip's own limit had refused it, and says 'not sent' while the limit still holds", async () => {
    const f = await fixture();
    const [limit] = await db.insert(toolPolicies).values({ companyId: f.companyId, name: "One save a minute", policyType: "rate_limit", priority: 0,
      selectors: { riskLevel: "write" }, config: { rateLimit: { limit: 1, windowSeconds: 3600 } } }).returning();
    await f.save("first note");
    await expect(f.save("second note")).rejects.toMatchObject({ status: 429 });
    await expect(f.save("second note")).rejects.toMatchObject({ status: 429, message: expect.stringMatching(/was NOT sent.*same call again later/s) });
    expect(f.server.state.saved).toEqual(["first note"]);
    await db.delete(toolPolicies).where(eq(toolPolicies.id, limit!.id));
    await expect(f.save("second note")).resolves.toMatchObject({ status: "completed" });
    await expect(f.save("second note")).resolves.toMatchObject({ status: "replayed" });
    expect(f.server.state.saved).toEqual(["first note", "second note"]);
  }, 40_000);

  it("says today's rule when the limit that had refused it is gone but the call is forbidden or needs an approval by now", async () => {
    const f = await fixture();
    const [limit] = await db.insert(toolPolicies).values({ companyId: f.companyId, name: "One save a minute", policyType: "rate_limit", priority: 0,
      selectors: { riskLevel: "write" }, config: { rateLimit: { limit: 1, windowSeconds: 3600 } } }).returning();
    await f.save("first note");
    await expect(f.save("second note")).rejects.toMatchObject({ status: 429 });
    await db.update(toolPolicies).set({ name: "Ask first", policyType: "require_approval", config: {} }).where(eq(toolPolicies.id, limit!.id));
    await expect(f.save("second note")).rejects.toMatchObject({ status: 409, message: expect.stringMatching(/was NOT sent\. Now it needs an approval.*changed arguments/s) });
    await expect(f.save("second note, changed")).rejects.toMatchObject({ reasonCode: expect.stringMatching(/approval/) });
    await db.update(toolPolicies).set({ name: "No saving", policyType: "block" }).where(eq(toolPolicies.id, limit!.id));
    await expect(f.save("second note")).rejects.toMatchObject({ status: 403, message: expect.not.stringContaining("own limit") });
    expect(f.server.state.saved).toEqual(["first note"]);
  }, 40_000);

  it("runs once more when a rule of Paperclip's own had forbidden it and allows it by now, and names the rule while it still forbids it", async () => {
    const f = await fixture();
    const [rule] = await db.insert(toolPolicies).values({ companyId: f.companyId, name: "No saving", policyType: "block", priority: 0,
      selectors: { riskLevel: "write" } }).returning();
    const forbidden = await f.save("a note").catch((error: unknown) => error as { status: number; message: string; reasonCode: string });
    expect(forbidden).toMatchObject({ status: 403 });
    await expect(f.save("a note")).rejects.toMatchObject({ status: 403, message: (forbidden as { message: string }).message });
    await db.update(toolPolicies).set({ name: "Ask first", policyType: "require_approval" }).where(eq(toolPolicies.id, rule!.id));
    await expect(f.save("a note")).rejects.toMatchObject({ status: 409, message: expect.stringMatching(/was NOT sent\. Now it needs an approval.*changed arguments/s) });
    await db.update(toolPolicies).set({ name: "Five an hour", policyType: "rate_limit", config: { rateLimit: { limit: 1, windowSeconds: 3600 } } }).where(eq(toolPolicies.id, rule!.id));
    await f.save("another note");
    await expect(f.save("a note")).rejects.toMatchObject({ status: 429, message: expect.stringMatching(/was NOT sent.*same call again later/s) });
    expect(f.server.state.saved).toEqual(["another note"]);
    await db.delete(toolPolicies).where(eq(toolPolicies.id, rule!.id));
    await expect(f.save("a note")).resolves.toMatchObject({ status: "completed" });
    await expect(f.save("a note")).resolves.toMatchObject({ status: "replayed" });
    expect(f.server.state.saved).toEqual(["another note", "a note"]);
  }, 40_000);

  it("never takes the other side's 'too many requests' for Paperclip's own limit, not even after that limit had refused it", async () => {
    const f = await fixture();
    await f.save("a note");
    const row = () => db.select().from(toolInvocations).where(eq(toolInvocations.companyId, f.companyId));
    await db.update(toolInvocations).set({ status: "rate_limited", policyDecision: "rate_limited", errorCode: "rate_limited", resultSummary: null }).where(eq(toolInvocations.companyId, f.companyId));
    f.server.state.trouble = "bad gateway";
    await expect(f.save("a note")).rejects.toMatchObject({ status: 502 });
    expect((await row())[0]).toMatchObject({ status: "failed", policyDecision: "allow" });
    await db.update(toolInvocations).set({ status: "rate_limited" }).where(eq(toolInvocations.companyId, f.companyId));
    f.server.state.trouble = "none";
    const calls = f.server.state.calls;
    await expect(f.save("a note")).rejects.toMatchObject({ status: 409, message: expect.stringMatching(/too many requests.*NOT sent again/s) });
    expect(f.server.state.calls).toBe(calls);
  }, 40_000);

  it("tells a repeated Slack write what Slack's own record says", async () => {
    const { company, agent } = await createRunFixture(db);
    const { connection } = await createRemoteMcpToolFixture(db, company.id);
    const [endpoint] = await db.insert(chatEndpoints).values({ companyId: company.id, connectionId: connection.id, provider: "slack", publicId: randomUUID(),
      assignedAgentId: agent.id, providerAccountId: "T1", botExternalId: "B1" }).returning();
    const at = (seconds: number) => new Date(Date.now() + seconds * 1000).toISOString();
    const answer = async (status: string, result: Record<string, unknown> | null) => {
      const id = randomUUID();
      await db.insert(chatActions).values({ companyId: company.id, endpointId: endpoint!.id, kind: "slack_tool_write", providerActionId: `slack-tool:${id}`,
        status, payload: { invocationId: id }, result });
      return slackWriteNotRepeated(db, company.id, { id, status: result?.code === "slack_rate_limited" ? "rate_limited" : "failed", policyDecision: "allow", approvalState: "not_required", errorCode: null, errorMessage: "Slack said no.", resultSummary: null });
    };
    const later = at(600);
    expect(await answer("failed", { code: "slack_rate_limited", retryAt: later })).toMatchObject({ state: "not_sent", retryAt: later, instruction: expect.stringMatching(/NOT sent\. Send exactly the same call again after/) });
    expect(await answer("failed", { code: "slack_rate_limited", retryAt: at(-5) })).toMatchObject({ state: "not_sent", instruction: expect.stringContaining("new idempotencyKey") });
    expect(await answer("failed", { code: "channel_not_found" })).toMatchObject({ state: "not_sent", instruction: expect.stringMatching(/Slack said no\..*new idempotencyKey/s) });
    expect(await answer("uncertain", { code: "slack_transport_uncertain" })).toMatchObject({ state: "uncertain", instruction: expect.stringMatching(/may have arrived.*slack_delivery/s) });
    expect(await answer("processed", null)).toMatchObject({ state: "delivered" });
  }, 40_000);

  it("says so when the first call never ended, for example because the server was restarted under it", async () => {
    const f = await fixture();
    await f.save("a note");
    await db.update(toolInvocations).set({ status: "executing", resultSummary: null, completedAt: null }).where(eq(toolInvocations.companyId, f.companyId));
    await expect(f.save("a note")).rejects.toMatchObject({ status: 409, reasonCode: "failed_call_not_repeated", message: expect.stringContaining("no result yet") });
    expect(f.server.state.saved).toEqual(["a note"]);
  }, 40_000);

  it("knows an ended session and a connection that was never made from everything that looks like them", () => {
    for (const text of ["Session not found", "Not Found: Session has been terminated", "session expired", "Invalid session ID", "no such session"]) {
      expect(saysSessionEnded(text)).toBe(true);
      expect(saysSessionEnded(JSON.stringify({ jsonrpc: "2.0", id: null, error: { code: -32001, message: text } }))).toBe(true);
    }
    for (const text of ["Checkout session not found", "Project not found", "", "<html>404</html>", "Session not found for order 7", "{}", "null"]) expect(saysSessionEnded(text)).toBe(false);
    const failed = (cause: object) => Object.assign(new TypeError("fetch failed"), { cause });
    const connect = { code: "ECONNREFUSED", syscall: "connect" };
    for (const cause of [connect, { code: "ETIMEDOUT", syscall: "connect" }, { code: "ENOTFOUND", syscall: "getaddrinfo" }, { code: "ECONNREFUSED", errors: [connect, connect] }]) {
      expect(remoteCallNeverSent("sending_call", failed(cause))).toBe(true);
    }
    for (const cause of [{ code: "EHOSTUNREACH", syscall: "read" }, { code: "ECONNRESET", syscall: "read" }, { code: "UND_ERR_SOCKET" }, { code: "ECONNREFUSED", errors: [connect, { code: "ECONNRESET", syscall: "read" }] }]) {
      expect(remoteCallNeverSent("sending_call", failed(cause))).toBe(false);
    }
    expect(remoteCallNeverSent("other", failed(connect))).toBe(false);
  });

  it("still answers a repeat of a call that went through from its saved result", async () => {
    const f = await fixture();
    await f.save("a note");
    await expect(f.save("a note")).resolves.toMatchObject({ status: "replayed", result: expect.anything() });
    expect(f.server.state.saved).toEqual(["a note"]);
  }, 40_000);

  it("runs one of two repeats sent at the same moment", async () => {
    const f = await fixture();
    await f.save("first note");
    f.server.restart();
    await expect(f.save("second note")).rejects.toMatchObject({ message: expect.stringContaining("session expired") });
    await Promise.allSettled([f.save("second note"), f.save("second note")]);
    expect(f.server.state.saved).toEqual(["first note", "second note"]);
  }, 40_000);

  it.each(["breaks off after saving", "bad gateway"] as const)("does not send it a second time when a repeat was held up while another one sent it (%s)", async (trouble) => {
    const f = await fixture();
    await f.save("first note");
    f.server.state.trouble = "refused";
    await expect(f.save("second note")).rejects.toMatchObject({ message: expect.stringContaining("before it was sent") });
    const calls = f.server.state.calls;
    let letGo!: () => void;
    f.held.letGo = new Promise((resolve) => { letGo = resolve; });
    const reached = new Promise<void>((resolve) => { f.held.next = resolve; });
    const slow = f.save("second note").catch((error: unknown) => error);
    await reached;
    f.server.state.trouble = trouble;
    await expect(f.save("second note")).rejects.toMatchObject({ status: 502 });
    f.server.state.trouble = "none";
    letGo();
    await slow;
    expect(f.server.state.calls - calls).toBe(1);
  }, 40_000);

  it("does not run other contents under the key of a call that was never sent", async () => {
    const f = await fixture();
    f.server.state.trouble = "refused";
    await expect(f.save("a note", "my-key")).rejects.toMatchObject({ reasonCode: "mcp_remote_fetch_failed" });
    f.server.state.trouble = "none";
    await expect(f.save("another note", "my-key")).rejects.toMatchObject({ reasonCode: "failed_call_not_repeated" });
    expect(f.server.state.saved).toEqual([]);
  }, 40_000);
});
