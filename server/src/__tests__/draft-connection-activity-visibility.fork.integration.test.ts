import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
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
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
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

  async function read(cookie: string, path: string) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { headers: { cookie } });
    return { status: response.status, text: await response.text() };
  }

  it("leaves a revoked grant's row out of the feed and the all-actors audit read for a viewer, and keeps it for a manager", async () => {
    const { companyId } = await server.fixture();
    const owner = await member(companyId, "owner");
    const viewer = await member(companyId, "viewer");
    const applicationId = randomUUID();
    await server.db.insert(toolApplications).values({ id: applicationId, companyId, name: `Drive ${applicationId}`, type: "mcp_http" });
    const connectionId = randomUUID();
    await server.db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Board drive (draft)", uid: randomUUID(),
      transport: "mcp_remote", status: "draft", createdByUserId: owner.id, config: {} });
    const grantId = randomUUID();
    await server.db.insert(connectionGrants).values({ id: grantId, companyId, connectionId, kind: "organization", status: "active" });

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
});
