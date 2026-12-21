// test-budget:allow-standalone-db: exercise the authenticated agent and human routes that hand one-time work to another person's main agent.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agentWakeupRequests, agents, authUsers, companies, companyMemberships, heartbeatRuns, issues,
  principalPermissionGrants, routines, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe.skipIf(!recoveryPostgresSupport.supported)("handing one-time work to another person's main agent", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const oldSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  let companyId: string, foreignCompanyId: string;
  let personP: string, personQ: string, foreignPerson: string;
  let mainAgentM: string, ordinaryAgentH: string, ownerAgentK: string, foreignAgent: string;
  const runIds = new Map<string, string>();

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    server = await startRunnerApiTestServer({ humanSessions: true });
    const { db } = server;
    companyId = randomUUID();
    foreignCompanyId = randomUUID();
    personP = randomUUID();
    personQ = randomUUID();
    foreignPerson = randomUUID();
    mainAgentM = randomUUID();
    ordinaryAgentH = randomUUID();
    ownerAgentK = randomUUID();
    foreignAgent = randomUUID();
    const now = new Date();
    await db.insert(companies).values([
      { id: companyId, name: "Hand work company", issuePrefix: `H${companyId.replaceAll("-", "").slice(0, 7)}` },
      { id: foreignCompanyId, name: "Other company", issuePrefix: `O${foreignCompanyId.replaceAll("-", "").slice(0, 7)}` },
    ]);
    await db.insert(authUsers).values([
      { id: personP, name: "Person P", email: `${personP}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: personQ, name: "Person Q", email: `${personQ}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: foreignPerson, name: "Foreign person", email: `${foreignPerson}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: personP, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: personQ, status: "active", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "user", principalId: foreignPerson, status: "active", membershipRole: "member" },
    ]);
    const memberGrants = ["agents:configure", "tasks:assign", "agents:create", "skills:create"];
    await db.insert(principalPermissionGrants).values([
      ...[personP, personQ].flatMap((userId) => memberGrants.map((permissionKey) => ({
        companyId, principalType: "user", principalId: userId, permissionKey,
      }))),
      ...["agents:configure", "tasks:assign"].flatMap((permissionKey) => ({
        companyId: foreignCompanyId, principalType: "user", principalId: foreignPerson, permissionKey,
      })),
    ]);
    await db.insert(agents).values([
      { id: mainAgentM, companyId, name: "Q main agent", createdByUserId: personQ, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } }, status: "idle" },
      { id: ordinaryAgentH, companyId, name: "P ordinary agent", createdByUserId: personP, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: ownerAgentK, companyId, name: "Q ordinary agent", createdByUserId: personQ, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
      { id: foreignAgent, companyId: foreignCompanyId, name: "Foreign agent", createdByUserId: foreignPerson, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
    ]);
    await db.insert(userCompanyPreferences).values({ companyId, userId: personQ, primaryAgentId: mainAgentM, primaryAgentInitialized: true });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "agent", principalId: ordinaryAgentH, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: ownerAgentK, status: "active", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "agent", principalId: foreignAgent, status: "active", membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values([
      ...[ordinaryAgentH, ownerAgentK].flatMap((agentId) => ["agents:configure", "tasks:assign"].map((permissionKey) => ({
        companyId, principalType: "agent", principalId: agentId, permissionKey,
      }))),
    ]);
    for (const [agentId, actorCompanyId, person] of [
      [ordinaryAgentH, companyId, personP],
      [ownerAgentK, companyId, personQ],
      [foreignAgent, foreignCompanyId, foreignPerson],
    ] as const) {
      const runId = randomUUID();
      runIds.set(agentId, runId);
      await db.insert(heartbeatRuns).values({
        id: runId, companyId: actorCompanyId, agentId, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {},
      });
    }
  }, 90_000);

  afterAll(async () => {
    await server?.close();
    if (oldSecret === undefined) delete process.env.PAPERCLIP_AGENT_JWT_SECRET;
    else process.env.PAPERCLIP_AGENT_JWT_SECRET = oldSecret;
    if (oldPrivacy === undefined) delete process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
    else process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = oldPrivacy;
    if (oldSplit === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = oldSplit;
  });

  function agentToken(agentId: string, actorCompanyId: string, person: string) {
    const runId = runIds.get(agentId) ?? randomUUID();
    const token = createLocalAgentJwt(agentId, actorCompanyId, "paperclip_runner", runId, person);
    if (!token) throw new Error("Missing test agent identity");
    return { token, runId };
  }

  async function agentCall(agentId: string, actorCompanyId: string, person: string, method: string, path: string, body?: object) {
    const { token, runId } = agentToken(agentId, actorCompanyId, person);
    const response = await fetch(`${server.apiUrl}/api${path}`, {
      method,
      headers: {
        Authorization: `Bearer ${token}`, "X-Paperclip-Run-Id": runId, "Content-Type": "application/json",
      },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
    return response;
  }

  async function callH(method: string, path: string, body?: object) {
    return agentCall(ordinaryAgentH, companyId, personP, method, path, body);
  }

  async function callK(method: string, path: string, body?: object) {
    return agentCall(ownerAgentK, companyId, personQ, method, path, body);
  }

  async function humanCall(userId: string, method: string, path: string, body?: object) {
    const cookie = await server.humanSession(userId);
    return fetch(`${server.apiUrl}/api${path}`, {
      method,
      headers: { Cookie: cookie, Origin: server.apiUrl, "Content-Type": "application/json" },
      body: body === undefined ? undefined : JSON.stringify(body),
    });
  }

  async function bodyOf(response: Response) {
    const text = await response.text();
    return text ? JSON.parse(text) as Record<string, unknown> : {};
  }

  async function expectWakeFor(issueId: string, label: string) {
    await expect.poll(async () => {
      const rows = await server.db.select({
        status: agentWakeupRequests.status, reason: agentWakeupRequests.reason, source: agentWakeupRequests.source,
        runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload,
      }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, mainAgentM)));
      return rows.filter((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId)
        .map((row) => ({ status: row.status, reason: row.reason, source: row.source, runId: row.runId }));
    }, { timeout: 10_000, message: label }).toEqual([
      { status: "queued", reason: "issue_assigned", source: "assignment", runId: expect.any(String) },
    ]);
    const wakes = await server.db.select({ runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, mainAgentM)));
    const wake = wakes.find((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId);
    expect(wake, label).toBeDefined();
    const run = await server.db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId,
      contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, mainAgentM), eq(heartbeatRuns.id, wake!.runId!)));
    expect(run, label).toEqual([{ id: wake!.runId, agentId: mainAgentM, contextSnapshot: expect.objectContaining({ issueId }) }]);
  }

  it("lets an ordinary agent acting for one member create a task for another member's main agent and wakes it", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `One-time hand-off ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const issue = await bodyOf(created);
    expect(issue).toMatchObject({ assigneeAgentId: mainAgentM, status: "todo" });
    expect(await server.db.select({ assignee: issues.assigneeAgentId }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, issue.id as string)))).toEqual([{ assignee: mainAgentM }]);
    await expectWakeFor(issue.id as string, "create assigned to the other member's main agent");
  });

  it("lets an ordinary agent acting for one member reassign an existing task to another member's main agent and wakes it", async () => {
    const created = await callH("POST", `/companies/${companyId}/issues`, {
      title: `Existing task ${randomUUID()}`, status: "todo",
    });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(201);
    const existing = await bodyOf(created);
    expect(existing.assigneeAgentId).toBeNull();
    const reassigned = await callH("PATCH", `/issues/${existing.id as string}`, { assigneeAgentId: mainAgentM });
    expect(reassigned.status, JSON.stringify(await reassigned.clone().json())).toBe(200);
    expect(await bodyOf(reassigned)).toMatchObject({ id: existing.id, assigneeAgentId: mainAgentM });
    expect(await server.db.select({ assignee: issues.assigneeAgentId }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.id, existing.id as string)))).toEqual([{ assignee: mainAgentM }]);
    await expectWakeFor(existing.id as string, "reassignment to the other member's main agent");
  });

  it("keeps changing, pausing and recurring work on a main agent owner-only for an ordinary agent", async () => {
    const [before] = await server.db.select({ title: agents.title, status: agents.status }).from(agents).where(eq(agents.id, mainAgentM));

    const patch = await callH("PATCH", `/agents/${mainAgentM}`, { title: "Changed by an ordinary agent" });
    expect(patch.status, JSON.stringify(await patch.clone().json())).toBe(403);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe(before?.title ?? null);

    const pause = await callH("POST", `/agents/${mainAgentM}/pause`, {});
    expect(pause.status, JSON.stringify(await pause.clone().json())).toBe(403);
    expect((await server.db.select({ status: agents.status }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.status).toBe(before?.status);

    const direct = await callH("POST", `/companies/${companyId}/routines`, {
      title: `Direct recurring ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "paused",
    });
    expect(direct.status, JSON.stringify(await direct.clone().json())).toBe(403);

    const own = await callH("POST", `/companies/${companyId}/routines`, {
      title: `Own routine ${randomUUID()}`, assigneeAgentId: ordinaryAgentH, status: "paused",
    });
    expect(own.status, JSON.stringify(await own.clone().json())).toBe(201);
    const routine = await bodyOf(own);
    const handoff = await callH("PATCH", `/routines/${routine.id as string}`, { assigneeAgentId: mainAgentM });
    expect(handoff.status, JSON.stringify(await handoff.clone().json())).toBe(403);
    expect((await server.db.select({ assignee: routines.assigneeAgentId }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.id, routine.id as string))))).toEqual([{ assignee: ordinaryAgentH }]);
    expect(await server.db.select({ id: routines.id }).from(routines).where(and(
      eq(routines.companyId, companyId), eq(routines.assigneeAgentId, mainAgentM)))).toHaveLength(0);
  });

  it("keeps changing a main agent owner-only for another person while the owner's own agents may change it", async () => {
    const originalTitle = (await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title;

    const byOtherPerson = await humanCall(personP, "PATCH", `/agents/${mainAgentM}`, { title: "Changed by P" });
    expect(byOtherPerson.status, JSON.stringify(await byOtherPerson.clone().json())).toBe(403);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe(originalTitle ?? null);

    const byOwnerAgent = await callK("PATCH", `/agents/${mainAgentM}`, { title: "Changed by Q's own agent" });
    expect(byOwnerAgent.status, JSON.stringify(await byOwnerAgent.clone().json())).toBe(200);
    expect((await server.db.select({ title: agents.title }).from(agents).where(eq(agents.id, mainAgentM)))[0]?.title).toBe("Changed by Q's own agent");

    // Restore the fixture's starting title so later checks do not depend on test order.
    if (originalTitle !== undefined) {
      const restored = await callK("PATCH", `/agents/${mainAgentM}`, { title: originalTitle });
      expect(restored.status, JSON.stringify(await restored.clone().json())).toBe(200);
    }
  });

  it("refuses an agent of another company assigning a task to a main agent", async () => {
    const before = await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)));
    const created = await agentCall(foreignAgent, foreignCompanyId, foreignPerson, "POST",
      `/companies/${companyId}/issues`, { title: `Foreign hand-off ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo" });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)))).toHaveLength(before.length);
  });
});
