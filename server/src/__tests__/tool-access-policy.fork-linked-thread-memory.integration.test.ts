import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  authUsers, companyMemberships, connectionGrants, heartbeatRuns, instanceUserRoles, issues,
  toolActionRequests, toolApplications, toolCatalogEntries,
  toolConnectionInstalls, toolConnections, toolInvocations, toolPolicies, toolProfileBindings, toolProfiles,
} from "@paperclipai/db";
import { MEMORY_CONNECTOR_IDS, PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { hold, waitForBlocker } from "./helpers/private-work-switch.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { createTestToolGatewayService } from "./helpers/tool-gateway-service-harness.js";
import { createLiveAssignedMcpTools } from "../services/native-runtime/live-assigned-mcp-tools.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { toolAccessService } from "../services/tool-access.js";
import { commitToolActionReview } from "../services/tool-action-review.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;

beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_NATIVE_RUN_PAPERCLIP_SCRIPT", "true");
  vi.stubEnv("BETTER_AUTH_SECRET", randomUUID());
  server = await startRunnerApiTestServer({ humanSessions: true });
}, 90_000);

afterAll(async () => {
  vi.unstubAllEnvs();
  await server?.close();
});

it("keeps shared memory read-only in a link thread and its private descendants, including at dispatch", async () => {
  const { db } = server;
  const f = await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true });
  const { companyId, agentId, issueId, runId, responsibleUserId } = f;
  const calls: string[] = [];
  // Only the external memory provider is a fixture. Record what actually reaches it.
  const remoteHttpRequest = async (_url: string, init: RequestInit) => {
    const { id, method, params } = JSON.parse(String(init.body));
    if (method === "notifications/initialized") return new Response(null, { status: 202 });
    if (method === "tools/call") calls.push(params.name);
    const result = method === "initialize"
      ? { protocolVersion: "2025-03-26", capabilities: { tools: {} }, serverInfo: { name: "Notes", version: "1" } }
      : method === "tools/list" ? { tools: [{ name: "save_note", annotations: { readOnlyHint: false } }] }
      : { content: [{ type: "text", text: "ok" }] };
    return Response.json({ jsonrpc: "2.0", id, result });
  };
  const gateway = createTestToolGatewayService(db, { remoteHttpRequest });
  const [profile] = await db.insert(toolProfiles).values({ companyId, profileKey: "all", name: "All", defaultAction: "allow" }).returning();
  await db.insert(toolProfileBindings).values({ companyId, profileId: profile!.id, targetType: "agent", targetId: agentId });
  const config = { url: "https://8.8.8.8/mcp" };
  async function connect(name: string, sourceTemplateKey?: string) {
    const [app] = await db.insert(toolApplications).values({ companyId, name, applicationKey: name, type: "mcp_http" }).returning();
    const applicationId = app!.id;
    const [connection] = await db.insert(toolConnections).values({
      companyId, applicationId, name, uid: randomUUID(), transport: "mcp_remote", enabled: true,
      status: "active", healthStatus: "ok", config: { ...config, sourceTemplateKey },
    }).returning();
    const connectionId = connection!.id;
    await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", isDefault: true });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
    const tool = async (toolName: string, riskLevel: "read" | "write", readOnlyHint?: boolean) => {
      const [entry] = await db.insert(toolCatalogEntries).values({
        companyId, applicationId, connectionId, entryKind: "tool", name: toolName, toolName, title: toolName,
        inputSchema: { type: "object", properties: { note: { type: "string" } } }, annotations: { readOnlyHint }, riskLevel,
        isReadOnly: riskLevel === "read", isWrite: riskLevel === "write", status: "active", versionHash: randomUUID(),
      }).returning();
      return entry!.id;
    };
    return { connectionId, tool };
  }
  const memory = await connect("notes");
  const save = await memory.tool("save_note", "write", false);
  const read = await memory.tool("read_note", "read", true);
  const silent = await memory.tool("silent", "read");
  const negative = await memory.tool("negative", "read", false);
  const mismatch = await memory.tool("mismatch", "write", true);
  const reviewed = await memory.tool("reviewed", "write", false);
  const other = await (await connect("other")).tool("other_write", "write", false);
  const builtins = await Promise.all(MEMORY_CONNECTOR_IDS.map(async key => {
    const provider = await connect(`provider-${key}`, key);
    return { id: provider.connectionId, save: await provider.tool(`save_${key}`, "write", false) };
  }));
  const admin = randomUUID();
  await db.insert(authUsers).values({ id: admin, name: "Admin", email: "admin@fixture.invalid",
    emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
  await db.insert(instanceUserRoles).values({ userId: admin, role: "instance_admin" });
  await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: admin, membershipRole: "owner", status: "active" });
  await db.update(companyMemberships).set({ membershipRole: "owner" }).where(eq(companyMemberships.companyId, companyId));
  const patch = async (user: string, body: object, id = memory.connectionId) => fetch(`${f.apiUrl}/api/tool-connections/${id}`, {
    method: "PATCH", headers: { "content-type": "application/json", origin: f.apiUrl, cookie: await server.humanSession(user) },
    body: JSON.stringify(body),
  });
  const mark = (user: string, holdsMemory?: boolean, id?: string) => patch(user, { config: { ...config, holdsMemory } }, id);
  expect.soft((await mark(responsibleUserId!, true)).status).toBe(403);

  // Queue both real requests behind the same row lock, with the admin writing first.
  const savedMemory = async () => (await db.select().from(toolConnections).where(and(
    eq(toolConnections.companyId, companyId), eq(toolConnections.id, memory.connectionId),
  )))[0]!;
  async function concurrentEdit(marked: boolean, edit: object) {
    const lock = await hold(db, sql`select id from tool_connections
      where company_id = ${companyId} and id = ${memory.connectionId} for update`);
    const change = mark(admin, marked);
    let settings: Promise<Response>;
    try {
      const writer = await waitForBlocker(db, lock.pid);
      settings = patch(responsibleUserId!, edit);
      await waitForBlocker(db, writer);
    } finally {
      await lock.release();
    }
    expect((await change).status).toBe(200);
    expect((await settings).status).toBe(200);
    expect.soft((await savedMemory()).config.holdsMemory === true).toBe(marked);
  }
  await concurrentEdit(true, { name: "Shared notes" });
  expect((await savedMemory()).name).toBe("Shared notes");
  await concurrentEdit(false, { config });
  await concurrentEdit(true, { config });
  // A settings form that replaces the URL config must not unmark a built-in provider either.
  expect((await mark(responsibleUserId!, undefined, builtins[0]!.id)).status).toBe(200);
  await db.insert(toolPolicies).values([
    { companyId, name: "Review", policyType: "require_approval", selectors: { catalogEntryId: reviewed }, priority: 1 },
    { companyId, name: "Always allow", policyType: "trust_rule", config: { trustRule: {} }, selectors: { connectionId: memory.connectionId }, priority: 2 },
  ]);

  const ordinary = await gateway.createSession({ companyId, agentId, issueId, runId });
  const tools = await gateway.listToolsForSession(ordinary.token);
  const nameOf = (entry: string) => tools.find(t => t.catalogEntryId === entry)!.name;
  const call = (token: string, entry: string, note = "sample") => gateway.executeTool({
    sessionToken: token, tool: nameOf(entry), parameters: { note },
  });
  await call(ordinary.token, save);
  await expect(call(ordinary.token, reviewed)).rejects.toMatchObject({ reasonCode: "approval_required" });
  const [request] = await db.select().from(toolActionRequests).where(eq(toolActionRequests.companyId, companyId));
  const review = { companyId, actionRequestId: request!.id, actor: { userId: responsibleUserId } };
  await commitToolActionReview(db, { ...review, decision: "approved" });

  async function task(title: string, parentId?: string, privacyOnly = false) {
    const [task] = await db.insert(issues).values({
      companyId, title, status: "in_progress", assigneeAgentId: agentId, responsibleUserId, visibility: "private",
      originKind: parentId ? "manual" : PRIMARY_AGENT_LINK_ORIGIN_KIND,
      parentId: privacyOnly ? null : parentId, privacyParentIssueId: privacyOnly ? parentId : null,
    }).returning();
    const [run] = await db.insert(heartbeatRuns).values({
      companyId, agentId, issueId: task!.id, contextSnapshot: { issueId: task!.id }, status: "running", responsibleUserId,
    }).returning();
    const { token } = await gateway.createSession({ companyId, agentId, runId: run!.id });
    return { id: task!.id, token };
  }
  const thread = await task("Link");
  const child = await task("Child", thread.id);
  const grandchild = await task("Grandchild", child.id);
  const flattened = await task("Privacy child", child.id, true);
  const refusal = /shared memory/i;
  for (const { token } of [thread, child, grandchild, flattened]) {
    await expect.soft(call(token, save)).rejects.toThrow(refusal);
  }
  for (const entry of [silent, negative, mismatch, ...builtins.map(b => b.save)]) {
    await expect.soft(call(thread.token, entry)).rejects.toThrow(refusal);
  }
  await call(thread.token, read);
  await call(thread.token, other);

  // Keep the same running agent, direct name and approval while moving the task.
  const binding = { companyId, agentId, issueId, runId };
  const apps = createLiveAssignedMcpTools({ db, binding, gateway, budget: { toolCatalog: undefined } });
  const authority = new PaperclipRunnerToolAuthority(db, { ...binding, assignedMcpTools: apps, codeModeEnabled: true });
  try {
    await authority.prepareDirectTools();
    const name = apps.directToolNames!.find(key => key.includes("save_note"));
    expect(name).toBeTruthy();
    await db.update(issues).set({ visibility: "private", parentId: child.id, responsibleUserId })
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await expect.soft(call(ordinary.token, save, "moved")).rejects.toThrow(refusal);
    await expect.soft(call(ordinary.token, save)).rejects.toThrow(refusal);
    const script = await authority.execute({ tool: "run_paperclip_script", callId: randomUUID(), arguments: {
      code: `try { await paperclip[${JSON.stringify(name)}]({note: "script"}); return "sent"; } catch (e) { return e.message; }`,
    } });
    expect.soft(script).toMatchObject({ result: expect.stringMatching(refusal) });
    // Direct dispatch by approval ID and recovery of the same still-unconsumed request.
    await expect.soft(gateway.executeTool({
      sessionToken: ordinary.token, tool: nameOf(reviewed), parameters: { note: "sample" }, approvedActionRequestId: request!.id,
    })).rejects.toThrow(refusal);
    await gateway.approveActionRequest({ ...review, recoveringApprovedReview: true });
    const [stored] = await db.select().from(toolInvocations).where(and(eq(toolInvocations.companyId, companyId), eq(toolInvocations.id, request!.invocationId)));
    expect.soft(stored).toMatchObject({ status: "failed", errorMessage: expect.stringMatching(refusal) });
    expect(calls).toEqual(["save_note", "read_note", "other_write"]);
  } finally {
    authority.close();
  }

  // Outside the thread, private tasks still have their usual access.
  await db.update(issues).set({ parentId: null }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
  await call(ordinary.token, save, "elsewhere");
  expect(calls.at(-1)).toBe("save_note");

  expect.soft((await mark(responsibleUserId!, false)).status).toBe(403);
  expect((await mark(responsibleUserId!)).status).toBe(200);
  expect.soft((await savedMemory()).config.holdsMemory).toBe(true);
  await toolAccessService(db, { remoteHttpRequest }).connectGalleryApp(companyId, {
    link: config.url, authMode: "none", reconnectConnectionId: memory.connectionId,
  }, { actorType: "user", actorId: responsibleUserId });
  expect((await savedMemory()).config.holdsMemory).toBe(true);
}, 60_000);
