import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { WebSocket } from "ws";
import { authUsers, connectionGrants, principalPermissionGrants, toolApplications, toolConnections } from "@paperclipai/db";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { accessService } from "../services/access.js";

// A draft connection is shown only to those who manage connections and to the person who made it
// (filterVisibleToolConnections). Its activity rows name it by its full id, so a reader who cannot see the
// connection must not get those rows from the company activity feed either. Requests go through the assembled
// server, with real sessions, routes and PostgreSQL.
describe("activity of a draft connection, read by a member who cannot see it", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true, liveEvents: true });
  }, 90_000);
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  async function member(companyId: string, role: "owner" | "viewer") {
    const id = randomUUID();
    await server.db.insert(authUsers).values({ id, name: `Fixture ${role}`, email: `${id}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const access = accessService(server.db);
    await access.ensureMembership(companyId, "user", id, role, "active");
    await access.ensureRoleDefaultGrants(companyId, id, role, id);
    return { id, cookie: await server.humanSession(id) };
  }

  async function draftConnection(companyId: string, createdByUserId: string) {
    const applicationId = randomUUID(), connectionId = randomUUID(), grantId = randomUUID();
    await server.db.insert(toolApplications).values({ id: applicationId, companyId, name: `Drive ${applicationId}`, type: "mcp_http" });
    await server.db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Board drive (draft)", uid: randomUUID(),
      transport: "mcp_remote", status: "draft", createdByUserId, config: { url: "https://93.184.216.34/mcp" } });
    await server.db.insert(connectionGrants).values({ id: grantId, companyId, connectionId, kind: "organization", status: "active" });
    return { connectionId, grantId };
  }

  // An open page: the live stream of a signed-in person, with each message as the server sent it.
  async function openPage(cookie: string, companyId: string) {
    const socket = new WebSocket(`${server.apiUrl.replace("http", "ws")}/api/companies/${companyId}/events/ws`, { headers: { cookie, origin: server.apiUrl } });
    const messages: string[] = [];
    socket.on("message", (bytes) => { messages.push(bytes.toString()); });
    await new Promise<void>((resolve, reject) => { socket.once("open", () => resolve()); socket.once("error", reject); });
    return {
      messages,
      payloads: () => messages.map((text) => JSON.parse(text) as { type: string; payload?: Record<string, unknown> })
        .filter((event) => event.type === "activity.logged").map((event) => event.payload!),
      close: () => socket.terminate(),
    };
  }

  async function read(cookie: string, path: string) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { headers: { cookie } });
    return { status: response.status, text: await response.text() };
  }

  it("leaves a revoked grant's row out of the feed and the all-actors audit read for a viewer, and keeps it for a manager", async () => {
    const { companyId } = await server.fixture();
    const owner = await member(companyId, "owner");
    const viewer = await member(companyId, "viewer");
    const { connectionId, grantId } = await draftConnection(companyId, owner.id);

    const revoked = await fetch(`${server.apiUrl}/api/tool-connections/${connectionId}/grants/${grantId}`, {
      method: "DELETE", headers: { cookie: owner.cookie, origin: server.apiUrl },
    });
    expect(revoked.status, await revoked.text()).toBe(200);

    // The viewer cannot see the draft connection in the connection list.
    const listed = await read(viewer.cookie, `/companies/${companyId}/tools/connections`);
    expect(listed.status, listed.text).toBe(200);
    expect(listed.text).not.toContain(connectionId);

    // Nor in the company activity feed: the grant row names it in its details.
    const viewerFeed = await read(viewer.cookie, `/companies/${companyId}/activity`);
    expect(viewerFeed.status, viewerFeed.text).toBe(200);
    expect(viewerFeed.text).not.toContain(connectionId);

    // Its manager still reads the row whole.
    const ownerFeed = await read(owner.cookie, `/companies/${companyId}/activity`);
    expect(ownerFeed.status, ownerFeed.text).toBe(200);
    const rows = JSON.parse(ownerFeed.text) as Array<{ action: string; entityId: string; details: { connectionId?: string } | null }>;
    expect(rows.find((row) => row.action === "tool_connection.grant_revoked" && row.entityId === grantId)?.details?.connectionId).toBe(connectionId);

    // The all-actors audit read (the Activity page's feed) and its export follow the same rule. The owner's reads are
    // the positive control: the grant row is there, with the connection's id.
    // The owner role holds no audit permission by default; given it, the owner reads the full tier, with details.
    await server.db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: owner.id,
      permissionKey: "audit:view_agent_actions", grantedByUserId: owner.id });
    const all = `/companies/${companyId}/audit/agent-actions?actorScope=all`;
    const allCsv = `/companies/${companyId}/audit/agent-actions.csv?actorScope=all`;
    const ownerAudit = await read(owner.cookie, all);
    expect(ownerAudit.status, ownerAudit.text).toBe(200);
    expect(ownerAudit.text).toContain(grantId);
    expect(ownerAudit.text).toContain(connectionId);
    const ownerCsv = await read(owner.cookie, allCsv);
    expect(ownerCsv.status, ownerCsv.text).toBe(200);
    // The export has no details column: the row is there by its grant id.
    expect(ownerCsv.text).toContain(grantId);
    // A viewer without audit permission reads the basic tier of the list, which carries no details.
    const viewerAudit = await read(viewer.cookie, all);
    expect(viewerAudit.status, viewerAudit.text).toBe(200);
    expect(viewerAudit.text).not.toContain(connectionId);
    // A viewer given audit permission alone reads the full tier and the export, still without managing connections.
    const auditor = await member(companyId, "viewer");
    await server.db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: auditor.id,
      permissionKey: "audit:view_agent_actions", grantedByUserId: owner.id });
    const auditorList = await read(auditor.cookie, `/companies/${companyId}/tools/connections`);
    expect(auditorList.status, auditorList.text).toBe(200);
    expect(auditorList.text).not.toContain(connectionId);
    const auditorAudit = await read(auditor.cookie, all);
    expect(auditorAudit.status, auditorAudit.text).toBe(200);
    expect(auditorAudit.text).not.toContain(connectionId);
    const auditorCsv = await read(auditor.cookie, allCsv);
    expect(auditorCsv.status, auditorCsv.text).toBe(200);
    expect(auditorCsv.text).not.toContain(connectionId);
  }, 90_000);

  it("tells an open page that a draft connection changed, without the connection's id", async () => {
    const { companyId } = await server.fixture();
    const owner = await member(companyId, "owner");
    const viewer = await member(companyId, "viewer");
    const { connectionId, grantId } = await draftConnection(companyId, owner.id);
    const pages = { owner: await openPage(owner.cookie, companyId), viewer: await openPage(viewer.cookie, companyId) };
    try {
      const headers = { cookie: owner.cookie, origin: server.apiUrl, "content-type": "application/json" };
      // The grant's row names the connection in its details; the renamed connection's own row names it as its entity.
      const revoked = await fetch(`${server.apiUrl}/api/tool-connections/${connectionId}/grants/${grantId}`, { method: "DELETE", headers });
      expect(revoked.status, await revoked.text()).toBe(200);
      const renamed = await fetch(`${server.apiUrl}/api/tool-connections/${connectionId}`, {
        method: "PATCH", headers, body: JSON.stringify({ name: "Board drive (renamed draft)" }),
      });
      expect(renamed.status, await renamed.text()).toBe(200);

      // Both pages hear of both changes: on each such message a page reads its activity again.
      for (const page of Object.values(pages)) {
        await vi.waitFor(() => expect(page.payloads().map((payload) => payload.action))
          .toEqual(expect.arrayContaining(["tool_connection.grant_revoked", "tool_connection.updated"])), { timeout: 15_000 });
      }
      expect(pages.viewer.messages.filter((text) => text.includes(connectionId))).toEqual([]);

      // What the manager's page then reads holds both rows, and the viewer's holds neither.
      const ownerFeed = await read(owner.cookie, `/companies/${companyId}/activity`);
      expect((JSON.parse(ownerFeed.text) as Array<{ action: string }>).map((row) => row.action))
        .toEqual(expect.arrayContaining(["tool_connection.grant_revoked", "tool_connection.updated"]));
      expect((await read(viewer.cookie, `/companies/${companyId}/activity`)).text).not.toContain(connectionId);
    } finally { for (const page of Object.values(pages)) page.close(); }
  }, 90_000);
});
