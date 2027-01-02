import { randomUUID } from "node:crypto";
import { and, asc, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agentApiKeys, agents, authUsers, companyMemberships, instanceUserRoles, principalPermissionGrants } from "@paperclipai/db";
import { recoveryPostgresSupport as support } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

/**
 * An agent may not raise its own rights, and may not pass on what it doesn't have. A real server on a real database; the
 * agents use real keys that a signed-in person made for them. After each refusal the saved rights are compared, so a
 * server that answers "no" and saves it all the same is found, too.
 */
if (!support.supported) console.warn(`Skipping agent rights tests: ${support.reason}`);
describe.skipIf(!support.supported)("an agent and its rights", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  let companyId: string;
  type Caller = (method: string, path: string, body?: unknown) => Promise<{ status: number; body: any }>;
  let person: Caller;

  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    server = await startRunnerApiTestServer({ humanSessions: true });
    companyId = (await server.fixture({ disableWakeOnDemand: true })).companyId;
    const id = `person-${randomUUID()}`;
    await server.db.insert(authUsers).values({ id, name: "A person", email: `${id}@example.invalid`, emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: "owner" });
    await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
    // An agent acts for the person who made its key. The person may do all of this, so only the agent's own limits can refuse it.
    await server.db.insert(principalPermissionGrants).values((["agents:configure", "agents:create", "users:manage_permissions", "tasks:assign"] as const)
      .map(permissionKey => ({ companyId, principalType: "user" as const, principalId: id, permissionKey })));
    person = caller({ Cookie: await server.humanSession(id), Origin: server.apiUrl });
  }, 90_000);
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  const caller = (headers: Record<string, string>): Caller => async (method, path, body) => {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "Content-Type": "application/json", ...headers }, ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
    return { status: response.status, body: await response.json() };
  };
  /** An agent with a key of its own. */
  async function agent(role: "ceo" | "engineer", permissions: Record<string, unknown> = {}, grants: Array<typeof principalPermissionGrants.$inferInsert["permissionKey"]> = []) {
    const id = randomUUID();
    await server.db.insert(agents).values({ id, companyId, name: `${role} ${id.slice(0, 8)}`, role, adapterType: "codex_local", adapterConfig: {}, permissions: { canCreateAgents: role === "ceo" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, status: "idle" });
    await server.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, status: "active", membershipRole: "member" });
    if (grants.length) await server.db.insert(principalPermissionGrants).values(grants.map(permissionKey => ({ companyId, principalType: "agent" as const, principalId: id, permissionKey })));
    if (Object.keys(permissions).length) {
      const set = await person("PATCH", `/agents/${id}/permissions`, { canCreateAgents: false, canAssignTasks: false, ...permissions });
      expect(set.status, JSON.stringify(set.body)).toBe(200);
    }
    const key = await person("POST", `/agents/${id}/keys`, { name: "its own" });
    expect(key.status).toBe(201);
    const [member] = await server.db.select().from(companyMemberships).where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, id)));
    return { id, memberId: member!.id, call: caller({ Authorization: `Bearer ${key.body.token}` }) };
  }
  /** Everything that says what an agent may do, and what it may spend. */
  async function rights(id: string) {
    const [row] = await server.db.select().from(agents).where(eq(agents.id, id));
    return {
      role: row!.role, icon: row!.icon, permissions: row!.permissions, budget: row!.budgetMonthlyCents,
      member: await server.db.select({ role: companyMemberships.membershipRole, status: companyMemberships.status }).from(companyMemberships).where(eq(companyMemberships.principalId, id)),
      grants: await server.db.select({ key: principalPermissionGrants.permissionKey, scope: principalPermissionGrants.scope }).from(principalPermissionGrants)
        .where(eq(principalPermissionGrants.principalId, id)).orderBy(asc(principalPermissionGrants.permissionKey)),
      keys: (await server.db.select({ id: agentApiKeys.id }).from(agentApiKeys).where(eq(agentApiKeys.agentId, id))).length,
    };
  }

  it.each(["engineer", "ceo"] as const)("can't raise its own rights (%s)", async role => {
    const self = await agent(role, { canCreateAgents: false });
    const before = await rights(self.id);
    const grants = [{ permissionKey: "agents:create" }, { permissionKey: "users:manage_permissions" }];
    const ways: Array<[string, string, unknown]> = [
      ["PATCH", `/agents/${self.id}/permissions`, { canCreateAgents: true, canAssignTasks: true }],
      ["PATCH", `/agents/${self.id}`, { permissions: { canCreateAgents: true } }],
      ["PATCH", `/agents/${self.id}`, { icon: "bot", permissions: { canCreateAgents: true } }],
      ["PATCH", `/agents/${self.id}`, { role: role === "ceo" ? "general" : "ceo" }],
      // Beside a field that it may change, the role must be checked as if it came alone.
      ["PATCH", `/agents/${self.id}`, { role: role === "ceo" ? "general" : "ceo", icon: "bot" }],
      ["PATCH", `/agents/${self.id}`, { budgetMonthlyCents: 1_000_000 }],
      ["PATCH", `/agents/${self.id}/budgets`, { budgetMonthlyCents: 1_000_000 }],
      ["POST", `/agents/${self.id}/keys`, { name: "one more" }],
      ["PATCH", `/companies/${companyId}/members/${self.memberId}/permissions`, { grants }],
      ["PATCH", `/companies/${companyId}/members/${self.memberId}/role-and-grants`, { membershipRole: "owner", status: "active", grants }],
      ["PATCH", `/companies/${companyId}/members/${self.memberId}`, { membershipRole: "owner" }],
    ];
    for (const [method, path, body] of ways) {
      const saved = await rights(self.id), way = `${method} ${path.replaceAll(self.id, ":self")} ${JSON.stringify(body)}`;
      expect.soft([400, 403, 422], way).toContain((await self.call(method, path, body)).status);
      expect.soft(await rights(self.id), `${way} saves nothing`).toEqual(saved);
    }
    // Beside them: what it may change, it still changes.
    expect((await self.call("PATCH", `/agents/${self.id}`, { icon: "bot" })).status).toBe(200);
    expect(await rights(self.id)).toEqual({ ...before, icon: "bot" });
  }, 60_000);

  it("gives rights to another agent only as a lead that has them and is trusted", async () => {
    const hiring = { canCreateAgents: true, canAssignTasks: true }, tasksOnly = { canCreateAgents: false, canAssignTasks: true };
    const peer = await agent("engineer");
    const before = await rights(peer.id);
    for (const [who, from, wanted] of [
      ["an engineer", await agent("engineer", { canCreateAgents: true }, ["agents:configure"]), tasksOnly],
      ["a lead of low trust", await agent("ceo", { trustPreset: "low_trust_review" }, ["agents:configure"]), tasksOnly],
      ["a lead that may not hire", await agent("ceo", { canCreateAgents: false }, ["agents:configure"]), hiring],
    ] as const) {
      expect.soft((await from.call("PATCH", `/agents/${peer.id}/permissions`, wanted)).status, who).toBe(403);
      expect.soft(await rights(peer.id), `${who} saves nothing`).toEqual(before);
    }
    const lead = await agent("ceo", {}, ["agents:configure"]);
    expect((await lead.call("PATCH", `/agents/${peer.id}/permissions`, hiring)).status, "a lead").toBe(200);
    expect((await rights(peer.id)).permissions).toMatchObject({ canCreateAgents: true });
    const other = await agent("engineer");
    expect((await person("PATCH", `/agents/${other.id}`, { role: "qa", icon: "bot" })).status, "a person").toBe(200);
    expect(await rights(other.id)).toMatchObject({ role: "qa", icon: "bot" });
  }, 60_000);
});
