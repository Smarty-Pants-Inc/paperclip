import { createHash, randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { and, eq } from "drizzle-orm";
import { agentApiKeys, agents, authUsers, companyMemberships, instanceUserRoles, principalPermissionGrants, userCompanyPreferences } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * A person's main agent stays protected while the person's membership is suspended or pending.
 * Everyone else keeps the read-only rule on its chats and cannot control, wake or assign it.
 * The person gets nothing while away; when active again, everything returns.
 * Membership states change through the real company members route. Real routes, real database.
 */
if (!support.supported) console.warn(`Skipping primary agent suspended-owner tests: ${support.reason}`);
describe.skipIf(!support.supported)("a suspended or pending owner keeps their main agent protected", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  const originalSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const cookies = new Map<string, string>();
  let owner: string, member: string, admin: string;
  const ownerName = `Owner Distinct ${randomUUID()}`;
  // What a signed-in member of a company holds by default on a real instance (read from a live one).
  const MEMBER_GRANTS = ["agents:create", "agents:configure", "skills:create", "environments:manage", "users:invite", "tasks:assign",
    "tools:manage_connections", "tools:manage_profiles", "tools:manage_runtime", "tools:use"];

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    server = await startRunnerApiTestServer({ humanSessions: true, manualScheduledPosts: true });
    await instanceSettingsService(server.db).updateExperimental({ enableAgentChat: true });
    companyId = (await server.fixture({ connectionScenario: "fresh", disableWakeOnDemand: true })).companyId;
    [owner, member, admin] = [await person("owner", false, ownerName), await person("member"), await person("admin", true)];
  }, 90_000);
  afterAll(async () => {
    await server?.close();
    if (originalSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = originalSecret;
  });

  async function person(role: "owner" | "member" | "admin", isInstanceAdmin = false, displayName = `${role} person`) {
    const id = `${role}-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name: displayName, email: `${id}@fixture.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: role === "admin" ? "admin" : "member" });
    await server.db.insert(principalPermissionGrants).values(MEMBER_GRANTS.map(permissionKey => ({ companyId, principalType: "user", principalId: id, permissionKey })));
    if (isInstanceAdmin) await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    cookies.set(id, await server.humanSession(id));
    return id;
  }
  async function agent(createdByUserId: string, name: string) {
    const id = randomUUID();
    await server.db.insert(agents).values({
      id, companyId, name, adapterType: "paperclip_runner", adapterConfig: { provider: "codex" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle", createdByUserId,
    });
    return id;
  }
  async function mainAgent(ownerId: string, name: string) {
    const id = await agent(ownerId, name);
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: ownerId, primaryAgentId: id, primaryAgentInitialized: true })
      .onConflictDoUpdate({ target: [userCompanyPreferences.companyId, userCompanyPreferences.userId], set: { primaryAgentId: id } });
    return id;
  }
  const call = (userId: string, method: string, path: string, body?: unknown) => fetch(`${server.apiUrl}/api${path}`, {
    method, headers: { "Content-Type": "application/json", Cookie: cookies.get(userId)!, Origin: server.apiUrl },
    ...(body === undefined ? {} : { body: JSON.stringify(body) }),
  });
  const respond = async (userId: string, method: string, path: string, body?: unknown) => {
    const response = await call(userId, method, path, body);
    const text = await response.text();
    if (process.env.DEBUG_SUSPENDED) console.log(method, path.replace(/[0-9a-f-]{36}/g, ":id"), response.status, text.slice(0, 200));
    return { status: response.status, text };
  };
  const status = async (userId: string, method: string, path: string, body?: unknown) =>
    (await respond(userId, method, path, body)).status;
  async function chatWith(userId: string, agentId: string) {
    const response = await call(userId, "POST", `/companies/${companyId}/chats/${agentId}`, {});
    expect(response.status, "a person can open their own chat").toBe(200);
    return (await response.json()).id as string;
  }
  async function setMembershipStatus(userId: string, statusValue: "active" | "suspended" | "pending") {
    const [row] = await server.db.select({ id: companyMemberships.id }).from(companyMemberships)
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalType, "user"),
        eq(companyMemberships.principalId, userId)));
    expect(row?.id, "the person's membership").toBeTruthy();
    const response = await call(admin, "PATCH", `/companies/${companyId}/members/${row!.id}`, { status: statusValue });
    expect(response.status, await response.clone().text()).toBe(200);
  }

  /** A fresh owner U with main agent A and chat, another member M with main agent B and chat, and A's agent key acting for U. */
  async function team() {
    const ownerAgent = await mainAgent(owner, `Owner main ${randomUUID().slice(0, 6)}`);
    const ownerChat = await chatWith(owner, ownerAgent);
    const memberAgent = await mainAgent(member, `Member main ${randomUUID().slice(0, 6)}`);
    const memberChat = await chatWith(member, memberAgent);
    const agentToken = `pcp_${randomUUID()}`;
    await server.db.insert(agentApiKeys).values({ companyId, agentId: ownerAgent, name: "Acting for the owner",
      responsibleUserId: owner, scopeConfig: { kind: "standard" }, keyHash: createHash("sha256").update(agentToken).digest("hex") });
    const memberWrite = (title: string) => respond(member, "PATCH", `/issues/${ownerChat}`, { title });
    const ownerWrite = (title: string) => respond(owner, "PATCH", `/issues/${ownerChat}`, { title });
    const ownerAgentPost = async () => {
      const response = await fetch(`${server.apiUrl}/api/issues/${memberChat}/comments`, {
        method: "POST", headers: { "Content-Type": "application/json", Authorization: `Bearer ${agentToken}` },
        body: JSON.stringify({ body: "A peer message", clientRequestId: randomUUID() }),
      });
      if (process.env.DEBUG_SUSPENDED) console.log("ownerAgentPost", response.status, await response.clone().text());
      return response.status;
    };
    return { ownerAgent, ownerChat, memberAgent, memberChat, memberWrite, ownerWrite, ownerAgentPost };
  }

  it("(a) while the owner is suspended, another member cannot write in the main agent's chat and the owner's agent is refused in another person's main-agent chat", async () => {
    const t = await team();
    try {
      await setMembershipStatus(owner, "suspended");
      const write = await t.memberWrite("From another member while suspended");
      expect.soft(write.status, "the member's write is refused").toBe(403);
      expect.soft(write.text, "the refusal does not disclose an inactive owner's name").not.toContain(ownerName);
      expect.soft([403, 404], "the owner's agent posting into another person's main-agent chat is refused").toContain(await t.ownerAgentPost());
    } finally {
      await setMembershipStatus(owner, "active");
    }
  });

  it("(b) while the owner is pending, the same two refusals hold", async () => {
    const t = await team();
    try {
      await setMembershipStatus(owner, "pending");
      const write = await t.memberWrite("From another member while pending");
      expect.soft(write.status, "the member's write is refused").toBe(403);
      expect.soft(write.text, "the refusal does not disclose an inactive owner's name").not.toContain(ownerName);
      expect.soft([403, 404], "the owner's agent posting into another person's main-agent chat is refused").toContain(await t.ownerAgentPost());
    } finally {
      await setMembershipStatus(owner, "active");
    }
  });

  it("(c) once the owner is active again, the owner writes in their chat and the refusals remain", async () => {
    const t = await team();
    await setMembershipStatus(owner, "suspended");
    await setMembershipStatus(owner, "active");
    expect.soft((await t.ownerWrite("From the owner after returning")).status, "the owner's write is allowed").toBe(200);
    expect.soft((await t.memberWrite("From another member after the owner returned")).status, "the member's write is refused").toBe(403);
    expect.soft([403, 404], "the owner's agent posting into another person's main-agent chat is refused").toContain(await t.ownerAgentPost());
  });

  it("(d) control: with the owner active throughout, the member's write is refused and the owner's is allowed", async () => {
    const t = await team();
    const write = await t.memberWrite("From another member while active");
    expect.soft(write.status, "the member's write is refused").toBe(403);
    expect.soft(write.text, "an active owner's name stays in the refusal").toContain(ownerName);
    expect.soft((await t.ownerWrite("From the active owner")).status, "the owner's write is allowed").toBe(200);
  });
});
