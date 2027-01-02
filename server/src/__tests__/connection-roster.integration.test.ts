import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  agents, authUsers, companyMemberships, connectionGrants, issues, nativeRunFinalizations, principalPermissionGrants, userCompanyPreferences,
  toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { connectionManagementService } from "../services/connection-management.js";
import type { ConnectionManagementResource } from "../services/connection-management-policy.js";
import type { AuthorizationActor } from "../services/authorization.js";
import { withFreshAuthorizationReads } from "../services/authorization-read-scope.js";
import { currentControllerBootId } from "../services/controller-process-identity.js";
import { admittedRunCallsSettled } from "../services/heartbeat/shutdown-handoff.js";
import { bindNativeExecutionLease, setNativeExecutionActive } from "../services/native-runtime/native-active-runs.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
beforeAll(async () => {
  vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
  server = await startRunnerApiTestServer({ liveRunAdmission: true });
}, 90_000);
afterAll(async () => {
  await server?.close();
  vi.unstubAllEnvs();
});

async function roster(size: number) {
  const { db } = server;
  const f = await server.fixture({ connectionScenario: "fresh" });
  const { companyId, agentId, issueId, runId } = f;
  const userId = f.responsibleUserId!;
  const peers = Array.from({ length: size - 1 }, () => randomUUID());
  if (peers.length) await db.insert(agents).values(peers.map((id, i) => ({
    companyId, id, name: `Peer ${i}`, adapterType: "process", status: "idle",
  })));
  const people = Array.from({ length: 39 }, () => randomUUID());
  await db.insert(authUsers).values(people.map(id => ({
    id, name: "Member", email: id + "@fixture.invalid", emailVerified: true, createdAt: new Date(), updatedAt: new Date(),
  })));
  await db.insert(companyMemberships).values([...people.map(principalId => ({
    companyId, principalType: "user" as const, principalId, membershipRole: "member", status: "active",
  })), { companyId, principalType: "agent", principalId: agentId, membershipRole: "member", status: "active" }]);
  for (const principalType of ["user", "agent"] as const) {
    await db.insert(principalPermissionGrants).values([
      "tools:manage_connections", "tools:manage_profiles", "agents:configure", "tools:use", "tasks:assign",
    ].map(permissionKey => ({ companyId, principalType, principalId: principalType === "agent" ? agentId : userId, permissionKey })));
  }
  const [app] = await db.insert(toolApplications).values({ companyId, name: "Example", type: "mcp_http" }).returning();
  const [connection] = await db.insert(toolConnections).values({
    companyId, applicationId: app.id, uid: randomUUID(), name: "Example", transport: "mcp_remote", authKind: "none", status: "active",
  }).returning();
  const connectionId = connection.id;
  await db.insert(connectionGrants).values({ companyId, connectionId, kind: "organization", status: "active" });
  await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: agentId });
  await db.insert(toolCatalogEntries).values({ companyId, applicationId: app.id, connectionId, name: "list", toolName: "list", versionHash: "v1" });
  const binding = { runId, companyId, leaseOwner: "native-execution:fixture", controllerGeneration: 1 };
  await db.insert(nativeRunFinalizations).values({ ...binding, issueId, phase: "running",
    controllerBootId: currentControllerBootId(), leaseExpiresAt: new Date(Date.now() + 120_000) });
  const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, userId)!;
  const get = (route: string, signal?: AbortSignal) => fetch(`${server.apiUrl}/api/tool-connections/${connectionId}/${route}`, {
    headers: { authorization: `Bearer ${token}` }, signal,
  });
  return { binding, get, otherUser: people[0], ids: [agentId, ...peers], agentId, connectionId, userId };
}

it.each(["grants", "test-agents"])("starts no new database group after %s disconnects", async route => {
  const { binding, get } = await roster(20);
  setNativeExecutionActive(binding.runId, true);
  bindNativeExecutionLease(binding);
  const options = server.db.$client.options;
  const previous = options.debug;
  const abort = new AbortController();
  const closed = Promise.withResolvers<void>();
  let statements = 0;
  let atClose = -1;
  let newGroups = 0;
  server.http.once("request", (_req, res) => {
    res.once("close", () => {
      if (!res.writableEnded) atClose = statements;
      closed.resolve();
    });
  });
  // Interrupt a live roster read, not request setup. Already dispatched
  // transactions may finish, but no later batch may start a transaction.
  options.debug = (_id, query) => {
    statements++;
    if (atClose !== -1 && /^begin/i.test(query)) newGroups++;
    if (query.includes('from "agents"') && !query.includes(" limit ") && !query.includes('"agents"."id" =')
      && query.includes('"company_id" =')) abort.abort();
  };
  try {
    await expect(get(route, abort.signal)).rejects.toMatchObject({ name: "AbortError" });
    await closed.promise;
    expect(atClose).toBeGreaterThan(0);
    expect(await admittedRunCallsSettled([binding])).toBe(true);
    expect(newGroups, `${statements - atClose} driver statements after close`).toBe(0);
  } finally {
    options.debug = previous;
    setNativeExecutionActive(binding.runId, false, binding.companyId);
  }
});

it("preserves each install decision and refusal for a person and a delegated agent", async () => {
  const { binding, get, ids, agentId, connectionId, userId, otherUser } = await roster(4);
  const { companyId, runId } = binding;
  const { db } = server;
  const service = connectionManagementService(db);
  const resource = { type: "connection_management" as const, companyId, connectionId, operation: "configure", readOnly: false };
  const user: AuthorizationActor = { type: "board", source: "cloud_tenant", userId };
  const agent: AuthorizationActor = { type: "agent", companyId, agentId, runId, onBehalfOfUserId: userId };
  const candidates = [ids[1], agentId, ids[2], ids[3], ids[1]];
  async function compare(actor: AuthorizationActor, base: ConnectionManagementResource = resource) {
    const ordinary = [];
    for (const targetAgentId of candidates) {
      ordinary.push(await service.capability(actor, "connections:profiles", { ...base, targetAgentId }));
    }
    const batch = await withFreshAuthorizationReads(() =>
      service.describeAgentInstallCapabilities(actor, base, candidates));
    expect(batch).toEqual(ordinary);
    return batch.map(item => item.allowed);
  }
  const narrow = (principalId: string, permissionKey: string, targets: string[] | null) =>
    db.update(principalPermissionGrants).set({ scope: targets && { targetAgentIds: targets } }).where(and(
      eq(principalPermissionGrants.companyId, companyId), eq(principalPermissionGrants.principalId, principalId),
      eq(principalPermissionGrants.permissionKey, permissionKey),
    ));
  await narrow(userId, "tools:manage_profiles", ids.slice(0, 3));
  await narrow(agentId, "tools:manage_profiles", ids.slice(0, 2));
  expect(await compare(user)).toEqual([true, true, true, false, true]);
  expect(await compare(agent)).toEqual([true, true, false, false, true]);
  await narrow(userId, "agents:configure", [agentId]);
  expect(await compare(agent)).toEqual([false, true, false, false, false]);
  await narrow(userId, "agents:configure", null);
  await narrow(agentId, "tools:manage_profiles", null);
  await narrow(userId, "tools:manage_profiles", null);
  await db.insert(userCompanyPreferences).values({ companyId, userId: otherUser, primaryAgentId: ids[3] });
  await db.update(agents).set({ permissions: { interactions: { canReceiveConfigurationChangesFromAgents: false } } })
    .where(eq(agents.id, ids[1]));
  expect(await compare(agent)).toEqual([false, true, true, false, false]);
  await compare(agent, { ...resource, requestedProvider: "different" });
  await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: ids[1] });
  // A retained peer's incoming switch blocks naming it, not every other candidate.
  expect(await compare(agent)).toEqual([false, true, true, false, false]);
  await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
  expect(await compare(agent)).toEqual(candidates.map(() => false));
  expect(await compare(user)).toEqual(candidates.map(() => true));
  await db.delete(toolConnectionInstalls).where(eq(toolConnectionInstalls.connectionId, connectionId));
  await db.update(toolConnections).set({ credentialPolicy: "per_user", createdByUserId: otherUser })
    .where(eq(toolConnections.id, connectionId));
  expect(await compare(agent)).toEqual(candidates.map(() => false));
  await compare(user);
  expect((await get("grants")).status).toBe(403);
  await db.insert(connectionGrants).values({ companyId, connectionId, kind: "user", subjectUserId: userId, status: "active" });
  expect(await compare(agent)).toEqual([false, true, true, false, false]);
  await compare(user);
  const response = await get("grants");
  expect(response.status).toBe(200);
  expect((await response.json()).capabilities.editableAgentIds.sort()).toEqual([agentId, ids[2]].sort());
  const available = await get("test-agents");
  expect(available.status).toBe(200);
  expect((await available.json()).agents.map((row: { id: string }) => row.id)).toContain(agentId);
  await db.update(issues).set({ assigneeAgentId: ids[2] }).where(eq(issues.executionRunId, runId));
  expect((await get("grants")).status).toBe(403);
});

it.each([
  { size: 1, mixed: false }, { size: 300, mixed: false }, { size: 300, mixed: true },
])("bounds the delegated grants read for $size agents (mixed: $mixed)", async ({ size, mixed }) => {
  const { binding, get, ids, connectionId, agentId, userId } = await roster(size);
  if (mixed) {
    const { companyId } = binding;
    await server.db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "company", targetId: companyId });
    await server.db.update(companyMemberships).set({ membershipRole: "owner" })
      .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, userId)));
    await server.db.insert(userCompanyPreferences).values({ companyId, userId, primaryAgentId: agentId });
  }
  setNativeExecutionActive(binding.runId, true);
  bindNativeExecutionLease(binding);
  const options = server.db.$client.options;
  const previous = options.debug;
  let total = 0;
  let ownerChecks = 0;
  options.debug = (_id, query) => {
    total++;
    if (query.includes("from native_run_finalizations")) ownerChecks++;
  };
  try {
    const response = await get("grants");
    const body = await response.json();
    expect(response.status).toBe(200);
    expect(body.capabilities.editableAgentIds.sort()).toEqual(ids.sort());
    expect(body.members).toHaveLength(40);
    expect(body.grants).toHaveLength(1);
    expect(ownerChecks).toBeGreaterThan(0);
    expect(total).toBeLessThan(1000);
  } finally {
    options.debug = previous;
    setNativeExecutionActive(binding.runId, false, binding.companyId);
  }
});
