// Real heartbeat, native task session, tool authority, gateway and Postgres. Only the model and remote app are fixtures.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import { and, eq, like } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agentWakeupRequests, connectionGrants, toolCatalogEntries, toolPolicies } from "@paperclipai/db";
import { CALL_TOOL, SEARCH_TOOL, registerAssignedMcpGateway } from "../services/native-runtime/assigned-mcp-tools.js";
import { liveAppsForExecution } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { resolveNativeRuntimeMcpSnapshot } from "../services/native-runtime/runtime-context.js";
import { settingsChangeFixture, support, toldAbout } from "./helpers/settings-change-conversation.fork.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";

describe.skipIf(!support.supported)("connection guidance during an active turn", () => {
  const { seed, cleanups, expectStarted, expectSameConversation } = settingsChangeFixture();
  const original = "Read the calendar.";
  const updated = "Read the calendar first.\n" + "x".repeat(1950) + "\nEnd of note.";
  const refusal = (text: string) => expect.objectContaining({
    outcome: "refused", code: "connection_instructions_changed",
    message: expect.stringMatching(/nothing.*executed.*new.*call again/i),
    instructions: expect.stringContaining("\n\n" + text),
  });

  async function setup(start: string | null = original, write = false) {
    const t = await seed();
    const requests: unknown[] = [];
    const server = createServer(async (req, res) => {
      const chunks: Buffer[] = [];
      for await (const part of req) chunks.push(part);
      const rpc = JSON.parse(Buffer.concat(chunks).toString() || "{}");
      if (rpc.method === "tools/call") requests.push(rpc.params.arguments);
      const result = rpc.method === "initialize"
        ? { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "Calendar", version: "1" } }
        : rpc.method === "tools/call" ? { content: [{ type: "text", text: "Calendar result" }] } : null;
      if (!result) { res.writeHead(req.method === "DELETE" ? 204 : 202).end(); return; }
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({ jsonrpc: "2.0", id: rpc.id, result }));
    });
    await new Promise<void>(resolve => server.listen(0, "127.0.0.1", resolve));
    cleanups.push(() => new Promise<void>(resolve => server.close(() => resolve())));
    const address = server.address();
    if (!address || typeof address === "string") throw new Error("Calendar did not listen");
    registerAssignedMcpGateway(t.db, createTestToolGatewayService(t.db, {
      remoteHttpRequest: (_url, init) => fetch(`http://127.0.0.1:${address.port}/mcp`, init),
    }));
    const app = await t.connectApp("Calendar", start);
    if (write) await t.db.update(toolCatalogEntries).set({ riskLevel: "write", isReadOnly: false, isWrite: true })
      .where(eq(toolCatalogEntries.connectionId, app.connection.id));

    const wakes = () => t.db.select({ key: agentWakeupRequests.idempotencyKey }).from(agentWakeupRequests)
      .where(and(eq(agentWakeupRequests.agentId, t.agentId), like(agentWakeupRequests.idempotencyKey, "connection-intent:tools:%")));
    const run = async (exercise: (call: (tool: string, args?: unknown) => Promise<unknown>, direct: string) => Promise<void>) => {
      let failure: unknown;
      let finished = false;
      t.gate.duringTurn = async () => {
        t.gate.duringTurn = undefined;
        const { launch } = t.programs.at(-1)!;
        const { companyId, agentId, issueId, runId } = launch.binding;
        const apps = (await liveAppsForExecution(t.db, launch))!;
        const authority = new PaperclipRunnerToolAuthority(t.db, { companyId, agentId, issueId, runId,
          assignedMcpTools: apps, enqueueWakeup: t.heartbeat.wakeup, codeModeEnabled: true });
        try {
          await authority.prepareDirectTools();
          const direct = apps.directToolNames!.find(name => name.includes("needs_input"))!;
          expect(direct).toBeTruthy();
          await exercise((tool, args = {}) => authority.execute({ tool, arguments: args, callId: randomUUID() }), direct);
          finished = true;
        } catch (error) { failure = error; } finally { authority.close(); }
      };
      const first = await t.run();
      expect.soft(await wakes()).toEqual([]);
      if (failure) throw failure;
      expect(finished).toBe(true);
      expectStarted(first, t.first);
      expect(await t.runs()).toHaveLength(1);
      return first;
    };
    return { t, app, requests, run, wakes };
  }

  it.each(["read", "write", "first note"])("%s: refuse once, then execute once and resume with the new note", async kind => {
    const { t, app, requests, run } = await setup(kind === "first note" ? null : original, kind === "write");
    const first = await run(async (call, direct) => {
      const { tools } = await call(SEARCH_TOOL, { query: "needs_input" }) as { tools: { name: string; ref: string }[] };
      const { name, ref } = tools[0]!;
      await app.guide(updated);
      expect(await call(direct)).toEqual(refusal(updated));
      expect(requests).toEqual([]);
      expect(JSON.stringify(await call(CALL_TOOL, { name, ref, arguments: {} }))).toContain("Calendar result");
      expect(requests).toHaveLength(1);
    });
    const next = await t.run();
    expectSameConversation(first, next, t.first);
    expect(toldAbout(next)).toBe(`app note ${kind === "first note" ? "added" : "changed"}: "Calendar"`);
    const launch = next.turn!.program.launch;
    expect("runtimeContext" in launch && launch.runtimeContext.connectionInstructions?.text).toContain(updated);
  }, 120_000);

  it("concurrent calls see the change; reverting to the original text is another change", async () => {
    const { run, app, requests } = await setup(original, true);
    await run(async (call, direct) => {
      await app.guide(updated);
      const morning = { slot: "morning" }, evening = { slot: "evening" };
      const results = await Promise.all([call(direct, morning), call(direct, evening)]);
      expect(results).toEqual([refusal(updated), refusal(updated)]);
      expect(requests).toEqual([]);
      expect(JSON.stringify(await call(direct, morning))).toContain("Calendar result");
      await app.guide(original);
      expect(await call(direct, evening)).toEqual(refusal(original));
      expect(requests).toEqual([morning]);
      expect(JSON.stringify(await call(direct, evening))).toContain("Calendar result");
      expect(requests).toEqual([morning, evening]);
    });
  }, 120_000);

  it("delivers the change inside a script and dispatches only its next call", async () => {
    vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "true");
    cleanups.push(async () => { vi.unstubAllEnvs(); });
    const { run, app, requests } = await setup();
    await run(async (call, direct) => {
      await app.guide(updated);
      const { result } = await call("run_paperclip_script", { readOnly: true, args: { direct },
        code: "return [await paperclip[args.direct]({}), await paperclip[args.direct]({})];" }) as { result: unknown[] };
      expect(result[0]).toEqual(refusal(updated));
      expect(JSON.stringify(result[1])).toContain("Calendar result");
      expect(requests).toHaveLength(1);
    });
  }, 120_000);

  it.each(["connection", "tool", "grant", "policy"])("withholds new guidance when the %s is withdrawn", async kind => {
    const { t, run, app, requests } = await setup();
    await run(async (call, direct) => {
      await app.guide(updated);
      expect(await call(direct)).toEqual(refusal(updated));
      await app.guide("Withdrawn note");
      if (kind === "connection") await app.disconnect();
      else if (kind === "tool") await app.dropTool("needs_input");
      else if (kind === "grant") await t.db.update(connectionGrants).set({ status: "revoked" })
        .where(eq(connectionGrants.connectionId, app.connection.id));
      else await t.db.insert(toolPolicies).values({ companyId: t.companyId, name: "Block calendar", policyType: "block",
        priority: 1000, selectors: { connectionId: app.connection.id } });
      const denied = await call(direct).then(() => null, error => error);
      expect(denied).toMatchObject({ reasonCode: "run_tool_unavailable" });
      expect(String(denied) + JSON.stringify(denied)).not.toContain("Withdrawn note");
      expect(requests).toEqual([]);
    });
  }, 120_000);

  it("still queues a refresh for connection_request on a pinned tool list", async () => {
    const { t, app, run, wakes } = await setup();
    const first = await run(async (call, direct) => {
      await app.guide(updated);
      expect(await call(direct)).toEqual(refusal(updated));
    });
    let reply: unknown;
    t.gate.duringTurn = async () => {
      t.gate.duringTurn = undefined;
      const { companyId, agentId, issueId, runId } = t.programs.at(-1)!.launch.binding;
      const snapshot = await resolveNativeRuntimeMcpSnapshot({ db: t.db, agent: { id: agentId, companyId }, runId });
      const added = await t.connectApp("New app", null);
      const authority = new PaperclipRunnerToolAuthority(t.db, { companyId, agentId, issueId, runId,
        pinnedMcpDigest: snapshot.digest, enqueueWakeup: t.heartbeat.wakeup });
      try {
        reply = await authority.execute({ tool: "connection_request", callId: randomUUID(),
          arguments: { service: `connection:${added.connection.id}` } });
      } finally { authority.close(); }
    };
    const next = await t.run();
    expect(reply).toMatchObject({ state: "ready", instruction: expect.stringContaining("continuation with updated tools") });
    expect(await wakes()).toEqual([{ key: expect.stringContaining(`connection-intent:tools:${next.row.id}:`) }]);
    expect(next.row.nativeSessionId).toBe(first.row.nativeSessionId);
  }, 120_000);
});
