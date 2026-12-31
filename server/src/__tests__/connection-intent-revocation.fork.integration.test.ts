// Fork: exercise the same gateway session before and after a connection-intent revocation.
import { randomUUID } from "node:crypto";
import { createServer } from "node:http";
import type { AddressInfo } from "node:net";
import { McpServer } from "@modelcontextprotocol/sdk/server/mcp.js";
import { StreamableHTTPServerTransport } from "@modelcontextprotocol/sdk/server/streamableHttp.js";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents, companies, companyMemberships, connectionGrantDelegations, connectionGrants, heartbeatRuns, issues, toolApplications,
  toolCatalogEntries, toolConnectionInstalls, toolConnections, toolPolicies, toolProfileBindings, toolProfileEntries, toolProfiles,
} from "@paperclipai/db";
import { createRuntimeToolsToken } from "../runtime-tools-token.js";
import { buildPaperclipRuntimeMcpServers } from "../services/heartbeat/run-preparation.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("connection-intent tool grants on a company-wide install", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET, originalApiUrl = process.env.PAPERCLIP_API_URL;
  const read = "read_notes";
  const write = "add_note";
  const entries: string[] = [];
  let reads = 0;
  const notes = createServer(async (req, res) => {
    if (req.method !== "POST") return res.writeHead(405).end();
    const mcp = new McpServer({ name: "notes", version: "1" });
    mcp.registerTool(read, { annotations: { readOnlyHint: true } }, () => {
      reads++;
      return { content: [{ type: "text", text: entries.join(", ") || "No notes" }] };
    });
    mcp.registerTool(write, {}, () => ({
      content: [{ type: "text", text: `Saved note ${entries.push("New note")}` }],
    }));
    const transport = new StreamableHTTPServerTransport({ sessionIdGenerator: undefined, enableJsonResponse: true });
    res.on("close", () => void mcp.close());
    await mcp.connect(transport);
    await transport.handleRequest(req, res);
  });

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ deploymentMode: "local_trusted" });
    process.env.PAPERCLIP_API_URL = server.apiUrl;
    await new Promise<void>(resolve => notes.listen(0, "127.0.0.1", resolve));
  }, 120_000);
  afterAll(async () => {
    await new Promise<void>(resolve => notes.close(() => resolve()));
    await server?.close();
    if (originalApiUrl === undefined) delete process.env.PAPERCLIP_API_URL;
    else process.env.PAPERCLIP_API_URL = originalApiUrl;
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function request(path: string, body?: unknown, headers: Record<string, string> = {}, method = body ? "POST" : "GET") {
    const response = await fetch(server.apiUrl + path, {
      method, headers: { "content-type": "application/json", ...headers }, body: JSON.stringify(body),
    });
    return { status: response.status, body: await response.json() };
  }

  async function fixture(kind: "organization" | "user" = "organization", lowTrust = true) {
    const { db } = server;
    const companyId = randomUUID(), agentId = randomUUID(), runId = randomUUID(), issueId = randomUUID();
    const connectionId = randomUUID(), applicationId = randomUUID(), catalogEntryId = randomUUID(), askFirstEntryId = randomUUID();
    const responsibleUserId = "local-board";
    await db.insert(companies).values({ id: companyId, name: "Notes", issuePrefix: "N" + companyId.slice(0, 7) });
    await db.insert(companyMemberships).values({
      companyId, principalType: "user", principalId: responsibleUserId, membershipRole: "owner", status: "active",
    });
    await db.insert(agents).values({
      id: agentId, companyId, name: "Reader", role: "engineer", adapterType: "process",
      status: "running", permissions: lowTrust ? { trustPreset: "low_trust_review" } : {},
    });
    await db.insert(issues).values({ id: issueId, companyId, title: "Read notes", status: "in_progress", assigneeAgentId: agentId });
    await db.insert(heartbeatRuns).values({
      id: runId, companyId, agentId, invocationSource: "assignment", status: "running", responsibleUserId, contextSnapshot: { issueId },
    });
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: "notes", name: "Notes", type: "mcp_http", status: "active" });
    await db.insert(toolConnections).values({
      id: connectionId, companyId, applicationId, name: "Notes", uid: `notes/${connectionId}`,
      transport: "mcp_remote", authKind: "none", credentialPolicy: kind === "organization" ? "shared" : "per_user", status: "active", enabled: true, healthStatus: "ok",
      config: { url: `http://127.0.0.1:${(notes.address() as AddressInfo).port}/mcp` },
    });
    const grantId = randomUUID();
    await db.insert(connectionGrants).values({
      id: grantId, companyId, connectionId, kind, status: "active",
      isDefault: kind === "organization", subjectUserId: kind === "user" ? responsibleUserId : null,
    });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await db.insert(toolCatalogEntries).values([read, write].map(toolName => ({
      companyId, applicationId, connectionId, id: toolName === read ? catalogEntryId : askFirstEntryId,
      entryKind: "tool" as const, name: toolName, toolName, title: toolName, status: "active" as const,
      riskLevel: toolName === read ? "read" as const : "write" as const, isReadOnly: toolName === read,
      versionHash: randomUUID(), schemaHash: randomUUID(),
    })));

    const scope = { companyId, agentId, runId };
    const runtime = createRuntimeToolsToken({ ...scope, responsibleUserId })!;
    const requested = await request("/runtime-tools/connections/request", {
      service: `connection:${connectionId}`, connectionId, toolNames: [read, write],
    }, { authorization: `Bearer ${runtime.token}` });
    expect(requested).toMatchObject({ status: 200, body: { interactionId: expect.any(String) } });
    const approved = await request(`/api/connection-intents/${requested.body.interactionId}/complete`, { connectionId });
    expect(approved).toMatchObject({ status: 200, body: { status: "accepted" } });
    const [profile] = await db.select().from(toolProfiles).where(and(
      eq(toolProfiles.companyId, companyId), eq(toolProfiles.profileKey, `connection-intent:${connectionId}:${agentId}`),
    ));
    const profileId = profile!.id;
    const policies = () => db.select().from(toolPolicies).where(and(
      eq(toolPolicies.companyId, companyId), eq(toolPolicies.enabled, true),
    ));
    const granted = await policies();
    expect(granted.map(row => row.policyType).sort()).toEqual(lowTrust ? ["allow", "require_approval"] : ["require_approval"]);
    const session = await request("/api/tool-gateway/sessions", { ...scope, issueId });
    expect(session.status).toBe(201);
    const headers = { "x-paperclip-tool-gateway-token": session.body.token };
    const listed = await request("/api/tool-gateway/tools", undefined, headers);
    const tool = (listed.body.tools ?? listed.body).find((entry: { catalogEntryId: string }) => entry.catalogEntryId === catalogEntryId);
    expect(tool).toBeDefined();
    const call = () => request("/api/tool-gateway/tools/call", { tool: tool.name, parameters: {} }, headers);
    const askFirst = (listed.body.tools ?? listed.body).find((entry: { catalogEntryId: string }) =>
      entry.catalogEntryId === askFirstEntryId);
    expect(askFirst).toBeDefined();
    const callAskFirst = () => request("/api/tool-gateway/tools/call", { tool: askFirst.name, parameters: {} }, headers);
    expect(await call()).toMatchObject({ status: 200, body: { status: "completed" } });
    const fresh = async () => {
      const opened = await request("/api/tool-gateway/sessions", { ...scope, issueId });
      expect(opened.status).toBe(201);
      const own = { "x-paperclip-tool-gateway-token": opened.body.token };
      const seen = await request("/api/tool-gateway/tools", undefined, own);
      const names = (seen.body.tools ?? seen.body).map((entry: { catalogEntryId: string }) => entry.catalogEntryId);
      const answer = await request("/api/tool-gateway/tools/call", { tool: tool.name, parameters: {} }, own);
      return { listed: names.includes(catalogEntryId), answer };
    };
    // A real run's own MCP server: a gateway bound to the profile of what the run was assigned, and to nothing else.
    const run = async () => {
      const [mcp] = await buildPaperclipRuntimeMcpServers({
        db, runId, agent: (await db.select().from(agents).where(eq(agents.id, agentId)))[0]!,
      });
      if (!mcp) return null;
      const send = async (method: string, params: Record<string, unknown>) => (await request(new URL(mcp.url).pathname,
        { jsonrpc: "2.0", id: 1, method, params }, { authorization: `Bearer ${mcp.token}` })).body;
      const names = (await send("tools/list", {})).result.tools.map((entry: { name: string }) => entry.name) as string[];
      return { names, call: (name: string) => send("tools/call", { name: names.find(own => own.endsWith(`:${name.replace("_", "-")}`)) ?? name, arguments: {} }) };
    };
    const archive = () => request(`/api/tool-profiles/${profileId}`, { status: "archived" }, {}, "PATCH");
    const disable = () => request(`/api/tool-profiles/${profileId}`, { status: "disabled" }, {}, "PATCH");
    const unbind = () => request(`/api/companies/${companyId}/tools/profiles/${profileId}/unbind`, { targetType: "agent", targetId: agentId });
    const remove = () => request(`/api/tool-profiles/${profileId}`, { force: true }, {}, "DELETE");
    const exclude = async () => {
      const [entry] = await db.select().from(toolProfileEntries).where(and(
        eq(toolProfileEntries.profileId, profileId), eq(toolProfileEntries.catalogEntryId, catalogEntryId),
      ));
      return request(`/api/tool-profile-entries/${entry!.id}`, { effect: "exclude" }, {}, "PATCH");
    };
    const revoke = () => request(`/api/tool-connections/${connectionId}/grants/${grantId}`, undefined, {}, "DELETE");
    return { companyId, connectionId, agentId, catalogEntryId, profileId, grantId, policies, granted, call, askFirstEntryId, callAskFirst, fresh, run, archive, disable, unbind, remove, exclude, revoke };
  }

  for (const action of ["archive", "disable", "unbind", "remove"] as const) {
    it(`denies the next call and removes the allow after ${action}`, async () => {
      const f = await fixture();
      expect(await f[action]()).toMatchObject({ status: 200 });
      const before = reads;
      expect(await f.call()).toMatchObject({ status: 403, body: { reasonCode: "low_trust_default_deny" } });
      expect(reads).toBe(before);
      expect(await f.policies()).toEqual(action === "remove" ? [] : f.granted.filter(row => row.policyType === "require_approval"));
    });
  }

  // An ordinary agent has no named allow. Where the company allows the connection's tools in general, the
  // grant's approval rule is all that makes the ask-first tool ask, so it must outlive a grant given back.
  // The tool is called only after the grant is back: an earlier parked question would answer for the later call.
  for (const way of ["archive", "disable", "unbind", "unshare"] as const) {
    it(`still asks an ordinary agent for the ask-first tool once ${way} is undone`, async () => {
      const f = await fixture(way === "unshare" ? "user" : "organization", false);
      const { db } = server;
      const [general] = await db.insert(toolPolicies).values({
        companyId: f.companyId, name: "Allow notes", policyType: "allow", priority: 50, selectors: { connectionId: f.connectionId },
      }).returning();
      if (way === "unshare") {
        const [shared] = await db.select().from(connectionGrantDelegations).where(eq(connectionGrantDelegations.grantId, f.grantId));
        const path = `/api/tool-connections/${f.connectionId}/grants/${f.grantId}/delegations/${shared!.id}`;
        expect(await request(path, undefined, {}, "DELETE")).toMatchObject({ status: 200 });
        await db.insert(connectionGrantDelegations).values(shared!);
      } else {
        expect(await f[way]()).toMatchObject({ status: 200 });
        if (way === "unbind") {
          expect(await request(`/api/companies/${f.companyId}/tools/profiles/${f.profileId}/bind`, { targetType: "agent", targetId: f.agentId }))
            .toMatchObject({ status: 201 });
        } else expect(await request(`/api/tool-profiles/${f.profileId}`, { status: "active" }, {}, "PATCH")).toMatchObject({ status: 200 });
      }
      expect.soft(await f.callAskFirst()).toMatchObject({ status: 409, body: { reasonCode: "approval_required" } });
      expect((await f.policies()).filter(row => row.id !== general!.id)).toEqual(f.granted);
    });
  }

  // Ending a grant must not cost the question it had: given back, the ask-first tool still asks.
  for (const way of ["archive", "disable", "unbind", "exclude"] as const) {
    it(`still asks for the ask-first tool, and needs a new approval for the other, once ${way} is undone`, async () => {
      const f = await fixture();
      if (way === "exclude") {
        for (const effect of ["exclude", "include"]) for (const id of [f.catalogEntryId, f.askFirstEntryId]) {
          const [entry] = await server.db.select().from(toolProfileEntries).where(and(
            eq(toolProfileEntries.profileId, f.profileId), eq(toolProfileEntries.catalogEntryId, id),
          ));
          expect(await request(`/api/tool-profile-entries/${entry!.id}`, { effect }, {}, "PATCH")).toMatchObject({ status: 200 });
        }
      } else {
        expect(await f[way]()).toMatchObject({ status: 200 });
        if (way === "unbind") {
          expect(await request(`/api/companies/${f.companyId}/tools/profiles/${f.profileId}/bind`, { targetType: "agent", targetId: f.agentId }))
            .toMatchObject({ status: 201 });
        } else expect(await request(`/api/tool-profiles/${f.profileId}`, { status: "active" }, {}, "PATCH")).toMatchObject({ status: 200 });
      }
      const before = reads;
      expect.soft(await f.callAskFirst()).toMatchObject({ status: 409, body: { reasonCode: "approval_required" } });
      expect.soft(await f.call()).toMatchObject({ status: 403, body: { reasonCode: "low_trust_default_deny" } });
      expect(reads).toBe(before);
    });
  }

  it("lists and completes in a fresh session while the grant stands", async () => {
    const f = await fixture();
    const now = await f.fresh();
    expect(now.listed).toBe(true);
    expect(now.answer).toMatchObject({ status: 200, body: { status: "completed" } });
  });

  for (const way of ["unbind", "disabled", "archived", "exclude"] as const) {
    it(`neither lists nor completes the tool in a fresh session after ${way}`, async () => {
      const f = await fixture();
      if (way === "unbind" || way === "exclude") expect(await f[way]()).toMatchObject({ status: 200 });
      else expect(await request(`/api/tool-profiles/${f.profileId}`, { status: way }, {}, "PATCH")).toMatchObject({ status: 200 });
      const before = reads;
      const after = await f.fresh();
      expect.soft(after.listed).toBe(false);
      expect.soft(after.answer.status).toBe(403);
      expect.soft(reads).toBe(before);
    });
  }

  // A real run is bound to a gateway that serves only the run's own assignment profile, never the grant's profile.
  it("lists and completes in a run's own gateway while the grant stands", async () => {
    const run = (await (await fixture()).run())!;
    expect(run.names).toContainEqual(expect.stringMatching(/:read-notes$/));
    const before = reads;
    expect(await run.call(read)).toMatchObject({ result: { isError: false } });
    expect(reads).toBe(before + 1);
  });

  for (const way of ["archive", "disable", "unbind", "remove", "exclude"] as const) {
    it(`refuses the run's own gateway after ${way}, and offers the tool to no later run`, async () => {
      const f = await fixture();
      const run = (await f.run())!;
      expect(await run.call(read)).toMatchObject({ result: { isError: false } });
      expect(await f[way]()).toMatchObject({ status: 200 });
      const before = reads;
      expect((await run.call(read)).error).toBeDefined();
      const next = await f.run();
      expect(next?.names.some(name => name.endsWith(":read-notes")) ?? false).toBe(false);
      expect(reads).toBe(before);
    });
  }

  it("leaves another company's grant alone, whichever way a grant is ended", async () => {
    const other = await fixture();
    for (const way of ["archive", "disable", "unbind", "remove", "exclude", "revoke"] as const) {
      const f = await fixture();
      expect(await f[way]()).toMatchObject({ status: 200 });
      expect((await f.policies()).filter(row => row.policyType === "allow")).toEqual([]);
      expect(await other.policies()).toEqual(other.granted);
      expect(await other.call()).toMatchObject({ status: 200, body: { status: "completed" } });
    }
  });

  it("keeps the grant when only an unrelated binding is removed", async () => {
    const f = await fixture();
    const target = { targetType: "company", targetId: f.companyId };
    const path = `/api/companies/${f.companyId}/tools/profiles/${f.profileId}`;
    expect(await request(path + "/bind", target)).toMatchObject({ status: 201 });
    expect(await request(path + "/unbind", target)).toMatchObject({ status: 200, body: { unbound: 1 } });
    expect(await f.policies()).toHaveLength(2);
    expect(await f.call()).toMatchObject({ status: 200, body: { status: "completed" } });
  });

  it("retires the allow, and keeps the approval rule, when the underlying organization grant is revoked", async () => {
    const f = await fixture();
    expect(await f.revoke()).toMatchObject({ status: 200, body: { status: "revoked" } });
    expect(await f.policies()).toEqual(f.granted.filter(row => row.policyType === "require_approval"));
  });

  it("retires the allow, and keeps the approval rule, when the grant owner removes the agent delegation", async () => {
    const f = await fixture("user");
    const [delegation] = await server.db.select().from(connectionGrantDelegations).where(eq(connectionGrantDelegations.grantId, f.grantId));
    const path = `/api/tool-connections/${f.connectionId}/grants/${f.grantId}/delegations/${delegation!.id}`;
    expect(await request(path, undefined, {}, "DELETE")).toMatchObject({ status: 200 });
    expect(await f.policies()).toEqual(f.granted.filter(row => row.policyType === "require_approval"));
  });

  it("rolls back connection removal if Postgres refuses to delete a grant policy", async () => {
    const f = await fixture();
    const { db } = server;
    // A real FK holds the policy in this disposable database. Neither the grant nor the profile may commit alone.
    await db.execute(sql`create table held_policy (id uuid primary key references tool_policies(id))`);
    await db.execute(sql`insert into held_policy values (${f.granted.find(row => row.policyType === "allow")!.id})`);
    const path = `/api/tool-connections/${f.connectionId}`;
    try {
      const failed = await request(path, undefined, {}, "DELETE");
      expect(failed.status).toBeGreaterThanOrEqual(400);
      const [grant] = await db.select().from(connectionGrants).where(eq(connectionGrants.id, f.grantId));
      expect(grant.status).toBe("active");
      expect(await db.select().from(toolProfiles).where(eq(toolProfiles.id, f.profileId))).toHaveLength(1);
      expect(await f.policies()).toHaveLength(2);
    } finally {
      await db.execute(sql`drop table held_policy`);
    }
    expect(await request(path, undefined, {}, "DELETE")).toMatchObject({ status: 200 });
    expect(await f.policies()).toHaveLength(0);
    expect(await db.select().from(toolProfiles).where(eq(toolProfiles.id, f.profileId))).toHaveLength(0);
  });

  it("only retires the affected tool when an include becomes an exclude", async () => {
    const f = await fixture();
    expect(await f.exclude()).toMatchObject({ status: 200 });
    expect(await f.call()).toMatchObject({ status: 403, body: { reasonCode: "low_trust_default_deny" } });
    expect(await f.policies()).toEqual(f.granted.filter(row => row.policyType === "require_approval"));
  });

  it("applies a later named approval at the same priority once the grant is archived", async () => {
    const f = await fixture();
    const [later] = await server.db.insert(toolPolicies).values({
      companyId: f.companyId, name: "Review reads", policyType: "require_approval", priority: 100,
      selectors: { connectionId: f.connectionId, catalogEntryId: f.catalogEntryId }, conditions: { actor: { agentId: f.agentId } },
    }).returning();
    expect(await f.archive()).toMatchObject({ status: 200 });
    expect(await f.call()).toMatchObject({ status: 409, body: { reasonCode: "approval_required" } });
    expect((await f.policies()).filter(row => row.config?.source !== "connection_intent")).toEqual([later]);
  });

  it("does not let a company binding stand in for a lost agent binding on an old grant", async () => {
    const f = await fixture();
    await server.db.update(toolProfileBindings).set({ targetType: "company", targetId: f.companyId })
      .where(eq(toolProfileBindings.profileId, f.profileId));
    expect(await f.call()).toMatchObject({ status: 403, body: { reasonCode: "low_trust_default_deny" } });
  });

  it("ignores an enabled allow orphaned before cleanup, even with another permitting profile", async () => {
    const f = await fixture();
    expect(await f.remove()).toMatchObject({ status: 200 });
    expect(await f.policies()).toHaveLength(0);
    await server.db.insert(toolPolicies).values(f.granted.find(row => row.policyType === "allow")!);
    const [other] = await server.db.insert(toolProfiles).values({
      companyId: f.companyId, profileKey: "general", name: "General", defaultAction: "allow",
    }).returning();
    await server.db.insert(toolProfileBindings).values({
      companyId: f.companyId, profileId: other!.id, targetType: "agent", targetId: f.agentId,
    });
    expect(await f.policies()).toHaveLength(1);
    expect(await f.call()).toMatchObject({ status: 403, body: { reasonCode: "low_trust_default_deny" } });
  });
});
