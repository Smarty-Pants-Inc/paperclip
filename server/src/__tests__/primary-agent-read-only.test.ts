import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { agents, authUsers, companyMemberships, instanceUserRoles, issues, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * Another person's main agent is read-only for a company member. These are real
 * routes on a real database, signed in as real sessions. They state the wanted
 * behavior, so each "refused" assertion FAILS today: that is the point of this file.
 * The owner and an instance admin stay allowed (the controls below pass today and
 * must keep passing, so a fix cannot get there by refusing everyone).
 */
if (!support.supported) console.warn(`Skipping primary agent read-only tests: ${support.reason}`);
describe.skipIf(!support.supported)("another person's main agent is read-only", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const cookies = new Map<string, string>();
  let owner: string, member: string, admin: string;
  // What a signed-in member of a company holds by default on a real instance (read from a live one).
  const MEMBER_GRANTS = ["agents:create", "agents:configure", "skills:create", "environments:manage", "users:invite", "tasks:assign",
    "tools:manage_connections", "tools:manage_profiles", "tools:manage_runtime", "tools:use"];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
    companyId = (await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true })).companyId;
    // One sign-in each: the auth endpoint rate-limits repeated sign-ins.
    [owner, member, admin] = [await person("owner"), await person("member"), await person("admin")];
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function person(role: "owner" | "member" | "admin") {
    const id = `${role}-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name: `${role} person`, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "member" });
    await server.db.insert(principalPermissionGrants).values(MEMBER_GRANTS.map(permissionKey => ({ companyId, principalType: "user", principalId: id, permissionKey })));
    if (role === "admin") await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    cookies.set(id, await server.humanSession(id));
    return id;
  }
  /** A person's main agent: created by them and set as their primary. */
  async function mainAgent(ownerId: string) {
    const id = randomUUID();
    await server.db.insert(agents).values({
      id, companyId, name: `Main ${id.slice(0, 6)}`, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle", createdByUserId: ownerId,
    });
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: ownerId, primaryAgentId: id, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    return id;
  }
  const call = (userId: string, method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { "Content-Type": "application/json", Cookie: cookies.get(userId)!, Origin: server.apiUrl },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const status = async (userId: string, method: string, path: string, body?: unknown) => {
    const response = await call(userId, method, path, body);
    if (process.env.DEBUG_RO) console.log(method, path.replace(/[0-9a-f-]{36}/g, ":id"), response.status, (await response.clone().text()).slice(0, 160));
    return response.status;
  };
  async function chatWith(ownerId: string, agentId: string) {
    const response = await call(ownerId, "POST", `/companies/${companyId}/chats/${agentId}`, {});
    expect(response.status, "the owner can open their own chat").toBe(200);
    return (await response.json()).id as string;
  }

  it("(1) refuses a non-owner editing, pausing or terminating it; the owner and an instance admin may", async () => {
    const agentId = await mainAgent(owner);
    // controls: these pass today and must keep passing
    expect(await status(owner, "PATCH", `/agents/${agentId}`, { title: "Set by the owner" })).toBe(200);
    expect(await status(admin, "PATCH", `/agents/${agentId}`, { title: "Set by an instance admin" })).toBe(200);
    // wanted: refused
    expect.soft(await status(member, "PATCH", `/agents/${agentId}`, { title: "Hijacked" }), "edit").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/pause`, {}), "pause").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/terminate`, {}), "terminate").toBe(403);
    const [row] = await server.db.select().from(agents).where(eq(agents.id, agentId));
    expect(row.title).not.toBe("Hijacked");
    expect(row.status).toBe("idle");
  });

  it("(2) refuses a non-owner waking, invoking or assigning work to it; the owner may", async () => {
    const agentId = await mainAgent(owner);
    // control: the owner is not refused (the route may still answer that nothing can run)
    expect(await status(owner, "POST", `/agents/${agentId}/wakeup`, { source: "on_demand", reason: "owner" })).not.toBe(403);
    // wanted: refused
    expect.soft(await status(member, "POST", `/agents/${agentId}/wakeup`, { source: "on_demand", reason: "other person" }), "wakeup").toBe(403);
    expect.soft(await status(member, "POST", `/agents/${agentId}/heartbeat/invoke`, {}), "invoke").toBe(403);
    const assigned = await call(member, "POST", `/companies/${companyId}/issues`, { title: "Work for someone else's agent", assigneeAgentId: agentId });
    expect.soft(assigned.status, "assign").toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId)))).toHaveLength(0);
  });

  it("(3) refuses a non-owner reading, commenting on or renaming another person's chat with it; the owner may read", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    // control
    expect(await status(owner, "GET", `/issues/${chatId}`)).toBe(200);
    // wanted: refused (not found would also hide it; the point is that it is not served or changed).
    // Commenting is already refused here ("Only the conversation owner can send messages"); it stays as a guard.
    expect.soft([403, 404], "read").toContain(await status(member, "GET", `/issues/${chatId}`));
    expect.soft([403, 404], "comment").toContain(await status(member, "POST", `/issues/${chatId}/comments`, { body: "Hello from someone else", clientRequestId: randomUUID() }));
    expect.soft([403, 404], "rename").toContain(await status(member, "PATCH", `/issues/${chatId}`, { title: "Renamed by someone else" }));
    const [row] = await server.db.select().from(issues).where(eq(issues.id, chatId));
    expect(row.title).not.toBe("Renamed by someone else");
  });

  it("(4) keeps other people's chats out of the scope=chat list", async () => {
    const agentId = await mainAgent(owner);
    const chatId = await chatWith(owner, agentId);
    const ids = async (userId: string) => ((await (await call(userId, "GET", `/companies/${companyId}/issues?scope=chat&limit=100`)).json()) as Array<{ id: string }>).map(item => item.id);
    expect(await ids(owner), "control: the owner sees their own chat").toContain(chatId);
    expect.soft(await ids(member), "another person does not").not.toContain(chatId);
  });
});
