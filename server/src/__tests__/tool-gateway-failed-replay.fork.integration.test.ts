import { eq } from "drizzle-orm";
import { beforeAll, expect, it, vi } from "vitest";
import { connectionGrants, createDb, toolCatalogEntries, toolConnections, toolInvocations, toolPolicies } from "@paperclipai/db";
import type { VercelConnectClient } from "../services/vercel-connect.js";
import {
  createRemoteMcpToolFixture, createRunFixture, createTestToolGatewayService, createToolGatewayDbHarness,
  describeToolGatewayEmbeddedPostgres, runSessionInput,
} from "./helpers/tool-gateway-service-harness.js";
import { remoteCallNeverSent, saysSessionEnded } from "../services/tool-failed-replay.fork.js";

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
    const gateway = createTestToolGatewayService(db, {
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
    return { server, save, rows };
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

  it("runs once more after the provider refused an old sign-in and Paperclip renewed it", async () => {
    const f = await fixture({ renewsSignIn: true });
    await expect(f.save("a note")).rejects.toMatchObject({ reasonCode: "oauth_refreshed_retry_required" });
    expect(f.server.state.saved).toEqual([]);
    await expect(f.save("a note")).resolves.toMatchObject({ status: "completed" });
    expect(f.server.state.saved).toEqual(["a note"]);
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

  it("says so when the first call never ended, for example because the server was restarted under it", async () => {
    const f = await fixture();
    await f.save("a note");
    await db.update(toolInvocations).set({ status: "executing", resultSummary: null, completedAt: null });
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

  it("does not run other contents under the key of a call that was never sent", async () => {
    const f = await fixture();
    f.server.state.trouble = "refused";
    await expect(f.save("a note", "my-key")).rejects.toMatchObject({ reasonCode: "mcp_remote_fetch_failed" });
    f.server.state.trouble = "none";
    await expect(f.save("another note", "my-key")).rejects.toMatchObject({ reasonCode: "failed_call_not_repeated" });
    expect(f.server.state.saved).toEqual([]);
  }, 40_000);
});
