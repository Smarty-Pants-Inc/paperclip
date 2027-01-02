import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it, vi } from "vitest";
import {
  agents, authUsers, companyMemberships, connectionGrants, nativeRunFinalizations, principalPermissionGrants,
  toolApplications, toolCatalogEntries, toolConnectionInstalls, toolConnections,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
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
  return { binding, get, ids: [agentId, ...peers], agentId, connectionId, userId };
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
