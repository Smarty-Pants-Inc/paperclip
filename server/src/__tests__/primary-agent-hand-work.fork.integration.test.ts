import { randomUUID } from "node:crypto";
import { mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, channels, companies, companyMemberships, heartbeatRuns, instanceUserRoles, issues, labels,
  companySkills, connectionGrants, issueComments, principalPermissionGrants, routines, userCompanyPreferences,
  toolApplications, toolConnectionInstalls, toolConnections, toolProfiles, toolProfileBindings, toolProfileEntries,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { dispatchManagedChannelPool } from "../services/headless-managed-pool.js";
import { heartbeatService } from "../services/heartbeat.js";
import { PaperclipRunnerToolAuthority } from "../services/native-runtime/paperclip-runner-tool-authority.js";
import { buildHostServices } from "../services/plugin-host-services.js";
import { withPluginInteractionOrigin } from "../services/plugin-interaction-context.js";
import { acceptPlan, hold, untilDatabase, waitForBlocker } from "./helpers/private-work-switch.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

describe("handing one-time work to another person's main agent", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const oldSecret = process.env.PAPERCLIP_AGENT_JWT_SECRET;
  const oldPrivacy = process.env.PAPERCLIP_ISSUE_PRIVACY_MODE;
  const oldSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  const oldSignInLimit = process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
  let companyId: string, foreignCompanyId: string;
  let personP: string, personQ: string, foreignPerson: string;
  const third = randomUUID(), unattended = randomUUID();
  let mainAgentM: string, ordinaryAgentH: string, ownerAgentK: string, foreignAgent: string;
  const runIds = new Map<string, string>();

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    // The API admits the wake. No controller or model runs in this test process.
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    // More people sign in here within seconds than one address may.
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false";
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
      { id: third, name: "Third member", email: `${third}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
      { id: foreignPerson, name: "Foreign person", email: `${foreignPerson}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now },
    ]);
    await db.insert(companyMemberships).values([
      { companyId, principalType: "user", principalId: personP, status: "active", membershipRole: "member" },
      { companyId, principalType: "user", principalId: personQ, status: "active", membershipRole: "owner" },
      { companyId, principalType: "user", principalId: third, status: "active", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "user", principalId: foreignPerson, status: "active", membershipRole: "member" },
    ]);
    const memberGrants = ["agents:configure", "tasks:assign", "agents:create", "skills:create", "tools:use", "tools:manage_connections"];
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
      { id: unattended, companyId, name: "Unattended worker", status: "idle", adapterType: "paperclip_runner" },
      { id: foreignAgent, companyId: foreignCompanyId, name: "Foreign agent", createdByUserId: foreignPerson, adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } }, status: "idle" },
    ]);
    await db.insert(userCompanyPreferences).values({ companyId, userId: personQ, primaryAgentId: mainAgentM, primaryAgentInitialized: true });
    await db.insert(companyMemberships).values([
      { companyId, principalType: "agent", principalId: unattended, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: mainAgentM, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: ordinaryAgentH, status: "active", membershipRole: "member" },
      { companyId, principalType: "agent", principalId: ownerAgentK, status: "active", membershipRole: "member" },
      { companyId: foreignCompanyId, principalType: "agent", principalId: foreignAgent, status: "active", membershipRole: "member" },
    ]);
    await db.insert(principalPermissionGrants).values([
      ...[ordinaryAgentH, ownerAgentK, mainAgentM, unattended].flatMap((agentId) => ["agents:configure", "tasks:assign", "skills:create", "tools:manage_connections"].map((permissionKey) => ({
        companyId, principalType: "agent", principalId: agentId, permissionKey,
      }))),
    ]);
    for (const [agentId, actorCompanyId, person] of [
      [ordinaryAgentH, companyId, personP],
      [ownerAgentK, companyId, personQ],
      [unattended, companyId, null],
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
    if (oldSignInLimit === undefined) delete process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED;
    else process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = oldSignInLimit;
  });

  function agentToken(agentId: string, actorCompanyId: string, person: string | null, runId = runIds.get(agentId)!) {
    const token = createLocalAgentJwt(agentId, actorCompanyId, "paperclip_runner", runId, person);
    if (!token) throw new Error("Missing test agent identity");
    return { token, runId };
  }

  async function agentCall(agentId: string, actorCompanyId: string, person: string | null, method: string, path: string, body?: object, run?: string) {
    const { token, runId } = agentToken(agentId, actorCompanyId, person, run);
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

  async function expectWakeFor(issueId: string, label: string, company = companyId, main = mainAgentM, person = personP) {
    const [task] = await server.db.select().from(issues).where(and(eq(issues.companyId, company), eq(issues.id, issueId)));
    expect(task).toMatchObject({ assigneeAgentId: main, responsibleUserId: person });
    await expect.poll(async () => {
      const rows = await server.db.select({
        status: agentWakeupRequests.status, reason: agentWakeupRequests.reason, source: agentWakeupRequests.source,
        runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload,
      }).from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, company), eq(agentWakeupRequests.agentId, main)));
      return rows.filter((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId)
        .map((row) => ({ status: row.status, reason: row.reason, source: row.source, runId: row.runId }));
    }, { timeout: 10_000, message: label }).toEqual([
      { status: "queued", reason: "issue_assigned", source: "assignment", runId: expect.any(String) },
    ]);
    const wakes = await server.db.select({ runId: agentWakeupRequests.runId, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(and(
        eq(agentWakeupRequests.companyId, company), eq(agentWakeupRequests.agentId, main)));
    const wake = wakes.find((row) => (row.payload as { issueId?: string } | null)?.issueId === issueId);
    expect(wake, label).toBeDefined();
    const run = await server.db.select({ id: heartbeatRuns.id, agentId: heartbeatRuns.agentId,
      responsibleUserId: heartbeatRuns.responsibleUserId, contextSnapshot: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, company), eq(heartbeatRuns.agentId, main), eq(heartbeatRuns.issueId, issueId)));
    expect(run, label).toEqual([{ id: wake!.runId, agentId: main, responsibleUserId: person, contextSnapshot: expect.objectContaining({ issueId }) }]);
  }

  async function observed(response: Response, status: number) {
    const result = await bodyOf(response);
    expect(response.status, String(result.error ?? response.status)).toBe(status);
    return result;
  }

  async function checkActivity(id: string, action: string, actor = ordinaryAgentH, person = personP) {
    const response = await humanCall(personQ, "GET", `/issues/${id}/activity`);
    expect(response.status).toBe(200);
    expect(await response.json()).toContainEqual(expect.objectContaining({
      action, actorType: "agent", actorId: actor, responsibleUserId: person,
      ...(action === "issue.comment_added" ? {} : { details: expect.objectContaining({ authorizationReason: expect.any(String) }) }),
    }));
  }

  async function task(person: string | null, assigneeAgentId: string | null = null, status = "todo") {
    const [row] = await server.db.insert(issues).values({
      companyId, title: randomUUID(), status, responsibleUserId: person, assigneeAgentId,
    }).returning();
    return row!;
  }

  async function state(company = companyId) {
    const { db } = server;
    return {
      tasks: await db.select({ id: issues.id, title: issues.title, assignee: issues.assigneeAgentId, person: issues.responsibleUserId,
        status: issues.status, version: issues.statusVersion, settings: issues.assigneeAdapterOverrides }).from(issues).where(eq(issues.companyId, company)).orderBy(issues.id),
      comments: await db.select({ id: issueComments.id }).from(issueComments).where(eq(issueComments.companyId, company)).orderBy(issueComments.id),
      wakes: await db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests)
        .where(eq(agentWakeupRequests.companyId, company)).orderBy(agentWakeupRequests.id),
      runs: await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(eq(heartbeatRuns.companyId, company)).orderBy(heartbeatRuns.id),
    };
  }

  it("keeps the task with the requesting person across comments", async () => {
    const created = await observed(await callH("POST", `/companies/${companyId}/issues`,
      { title: "Review a draft", status: "todo", assigneeAgentId: mainAgentM }), 201);
    await expectWakeFor(created.id as string, "initial assignment");
    const path = `/issues/${created.id}`;
    await observed(await humanCall(personQ, "POST", path + "/comments", { body: "Check this paragraph" }), 201);
    expect(await observed(await callH("GET", path), 200)).toMatchObject({ assigneeAgentId: mainAgentM, responsibleUserId: personP });
  });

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
    await checkActivity(issue.id as string, "issue.created");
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
    await checkActivity(existing.id as string, "issue.updated");
  });

  it("assigns a child for the member the worker acts for, not the parent's person", async () => {
    const parent = await task(personQ);
    const child = await observed(await callH("POST", `/issues/${parent.id}/children`, {
      title: "Child task", status: "todo", assigneeAgentId: mainAgentM,
    }), 201);
    await expectWakeFor(child.id as string, "child");
    await checkActivity(child.id as string, "issue.child_created");
  });

  it("assigns an accepted plan's new task for the member who asked", async () => {
    const source = await task(personP, ordinaryAgentH);
    const { endpoint, revisionId } = await acceptPlan(async (method, path, body) => {
      const response = await humanCall(personP, method, path, body as object);
      return { status: response.status, body: await bodyOf(response), setCookie: [] };
    }, source.id);
    const plan = {
      acceptedPlanRevisionId: revisionId,
      children: [{ title: "Publish", description: "Publish the approved plan", assigneeAgentId: mainAgentM, status: "todo" }],
    };
    const result = await observed(await callH("POST", endpoint, plan), 200);
    const ids = result.newlyCreatedChildIssueIds as string[];
    expect(ids).toHaveLength(1);
    const replay = await observed(await callH("POST", endpoint, plan), 200);
    expect(replay).toMatchObject({ childIssueIds: ids, newlyCreatedChildIssueIds: [] });
    await expectWakeFor(ids[0]!, "plan");
    await checkActivity(ids[0]!, "issue.child_created");
  });

  it.each(["main agent's person", "third member", "nobody"] as const)(
    "refuses a worker's transfer of a task for %s", async which => {
      const existing = await task(which === "third member" ? third : which === "nobody" ? null : personQ);
      const before = await state();
      await observed(await callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM, title: "New work" }), 403);
      expect(await state()).toEqual(before);
    });

  it.each(["requester", "recipient"])("edits the %s's task with its current assignee named", async which => {
    const existing = await task(which === "requester" ? personP : personQ, mainAgentM);
    const updated = await observed(await callH("PATCH", `/issues/${existing.id}`, {
      assigneeAgentId: mainAgentM, title: "Edited",
    }), 200);
    expect(updated).toMatchObject({ title: "Edited", assigneeAgentId: mainAgentM, status: "todo" });
  });

  it.each(["patch", "comment"] as const)("reopens a closed task by %s with the same assignee", async via => {
    const closed = await task(personQ, mainAgentM, "done");
    const path = `/issues/${closed.id}`;
    if (via === "patch") await observed(await callH("PATCH", path, { status: "todo" }), 200);
    else await observed(await callH("POST", path + "/comments", { body: "Resume work", resume: true }), 201);
    expect(await observed(await callH("GET", path), 200)).toMatchObject({ status: "todo", assigneeAgentId: mainAgentM });
  });

  it("allows a main agent to give a peer an existing task", async () => {
    const { db } = server;
    const peer = randomUUID(), runId = randomUUID();
    await db.insert(agents).values({ id: peer, companyId, name: "Peer", status: "idle", createdByUserId: personP });
    await db.insert(userCompanyPreferences).values({ companyId, userId: personP, primaryAgentId: peer, primaryAgentInitialized: true });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: peer, status: "running",
      responsibleUserId: personP, runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
    for (const person of [personQ, third, null]) {
      const existing = await task(person);
      const updated = await observed(await agentCall(peer, companyId, personP, "PATCH", `/issues/${existing.id}`,
        { assigneeAgentId: mainAgentM }, runId), 200);
      expect(updated).toMatchObject({ id: existing.id, status: "todo", assigneeAgentId: mainAgentM });
    }
  });

  it("returns the stored task to its creator on a keyed repeat", async () => {
    const path = `/companies/${companyId}/issues`;
    const body = { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM, idempotencyKey: randomUUID() };
    const first = await observed(await callH("POST", path, body), 201);
    const again = await observed(await callH("POST", path, body), 200);
    expect(again).toMatchObject({ id: first.id, assigneeAgentId: mainAgentM, status: "todo",
      deduplicated: true, deduplicationReason: "idempotency_key" });
    const otherRun = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: otherRun, companyId, agentId: ownerAgentK, status: "running",
      responsibleUserId: personP, runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
    await observed(await agentCall(ownerAgentK, companyId, personP, "POST", path, body, otherRun), 403);
    await expect.poll(async () => server.db.select({ id: agentWakeupRequests.id }).from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.agentId, mainAgentM),
      sql`${agentWakeupRequests.payload}->>'issueId' = ${first.id}`)), { timeout: 10_000 }).toHaveLength(1);
  });

  it("admits only one of two simultaneous assignments of the same task", async () => {
    const existing = await task(personP);
    const titles = [randomUUID(), randomUUID()];
    // Both requests read an unassigned task before either can commit.
    const gate = await hold(server.db, sql`select id from issues where company_id = ${companyId} and id = ${existing.id} for update`);
    let answered = false;
    const pending = titles.map(title => callH("PATCH", `/issues/${existing.id}`, { title, assigneeAgentId: mainAgentM })
      .finally(() => { answered = true; }));
    try {
      await untilDatabase("both writes have reached the row lock", async () => answered || (await server.db.execute(sql`
        select pid from pg_stat_activity where ${gate.pid} = any(pg_blocking_pids(pid))
          or exists (select 1 from unnest(pg_blocking_pids(pid)) blocker
            where ${gate.pid} = any(pg_blocking_pids(blocker)))`)).length >= 2);
    } finally {
      await gate.release();
    }
    const responses = await Promise.all(pending);
    const [ok, refused] = responses.map(r => r.status).sort();
    expect(ok).toBe(200);
    expect([403, 409]).toContain(refused);
    const saved = await observed(await callH("GET", `/issues/${existing.id}`), 200);
    expect(saved.title).toBe(titles[responses.findIndex(r => r.ok)]);
    await expectWakeFor(existing.id, "simultaneous assignments");
  });

  // The request reads the task while its named assignee still holds it; another write moves the task before the row lock.
  async function namesAssigneeDuringMove(person: string, assignee: string) {
    const existing = await task(person, assignee);
    const gate = await hold(server.db, sql`update issues set assignee_agent_id = ${unattended}
      where company_id = ${companyId} and id = ${existing.id}`);
    let answered = false;
    const pending = callH("PATCH", `/issues/${existing.id}`, { title: "Edited", assigneeAgentId: assignee })
      .finally(() => { answered = true; });
    try {
      await waitForBlocker(server.db, gate.pid, 0, () => answered);
    } finally {
      await gate.release();
    }
    const response = await pending;
    const [saved] = await server.db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, existing.id)));
    return { status: response.status, title: saved!.title, assignee: saved!.assigneeAgentId };
  }

  it("keeps the named assignee when an ordinary agent's task moves at the same time", async () => {
    expect(await namesAssigneeDuringMove(personQ, ownerAgentK)).toEqual({ status: 200, title: "Edited", assignee: ownerAgentK });
  });

  it.each(["requester", "recipient"])("applies the handover rule when the %s's task moves at the same time", async which => {
    const result = await namesAssigneeDuringMove(which === "requester" ? personP : personQ, mainAgentM);
    if (which === "requester") expect(result).toEqual({ status: 200, title: "Edited", assignee: mainAgentM });
    else expect(result).toMatchObject({ status: 403, assignee: unattended });
  });

  it.each(["new", "child of recipient", "recipient", "nobody", "child of requester", "requester"])(
    "a run without a person cannot give a main agent a task: %s", async which => {
      const person = which.endsWith("recipient") ? personQ : which.endsWith("requester") ? personP : null;
      const existing = await task(person);
      const before = await state();
      const create = which === "new" || which.startsWith("child");
      const path = which === "new" ? `/companies/${companyId}/issues` : `/issues/${existing.id}${create ? "/children" : ""}`;
      await observed(await agentCall(unattended, companyId, null, create ? "POST" : "PATCH", path, {
        assigneeAgentId: mainAgentM, title: "Work without a person", status: "todo",
      }), 403);
      expect(await state()).toEqual(before);
    });

  it("requires a person even for a peer handover", async () => {
    await server.db.insert(userCompanyPreferences).values({ companyId, userId: third, primaryAgentId: unattended, primaryAgentInitialized: true });
    const before = await state();
    await observed(await agentCall(unattended, companyId, null, "POST", `/companies/${companyId}/issues`, {
      title: randomUUID(), assigneeAgentId: mainAgentM, status: "todo",
    }), 403);
    expect(await state()).toEqual(before);
  });

  it("lets a main agent take work itself in a run without a person", async () => {
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: mainAgentM, status: "running",
      responsibleUserId: null, runtimeMode: "native", invocationSource: "timer", contextSnapshot: {} });
    const asItself = (method: string, path: string, body: object) => agentCall(mainAgentM, companyId, null, method, path, body, runId);
    const created = await observed(await asItself("POST", `/companies/${companyId}/issues`,
      { title: "Own work", status: "todo", assigneeAgentId: mainAgentM }), 201);
    expect(created.assigneeAgentId).toBe(mainAgentM);
    const existing = await task(personQ);
    const taken = await observed(await asItself("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM }), 200);
    expect(taken).toMatchObject({ id: existing.id, assigneeAgentId: mainAgentM });
  });

  it("keeps ordinary assignment available to a run without a person", async () => {
    const created = await observed(await agentCall(unattended, companyId, null, "POST", `/companies/${companyId}/issues`, {
      assigneeAgentId: ordinaryAgentH, title: "Ordinary work", status: "backlog",
    }), 201);
    expect(created.assigneeAgentId).toBe(ordinaryAgentH);
  });

  it.each(["enforce", "shadow"])("refuses a handover for an inactive member in %s mode", async mode => {
    const previous = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
    process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = mode;
    const member = and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, personP));
    await server.db.update(companyMemberships).set({ status: "suspended" }).where(member);
    const before = await state();
    try {
      await observed(await callH("POST", `/companies/${companyId}/issues`, {
        title: "Inactive request", assigneeAgentId: mainAgentM,
      }), 403);
      expect(await state()).toEqual(before);
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
      else process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = previous;
      await server.db.update(companyMemberships).set({ status: "active" }).where(member);
    }
  });

  it("keeps shadow mode advisory for work given to a person's own main agent", async () => {
    const previous = process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
    process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = "shadow";
    const member = and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, personQ));
    const [grant] = await server.db.delete(principalPermissionGrants).where(and(eq(principalPermissionGrants.companyId, companyId),
      eq(principalPermissionGrants.principalId, personQ), eq(principalPermissionGrants.permissionKey, "tasks:assign"))).returning();
    await server.db.update(companyMemberships).set({ membershipRole: "viewer" }).where(member);
    try {
      const created = await observed(await callK("POST", `/companies/${companyId}/issues`,
        { title: "Own main agent", status: "todo", assigneeAgentId: mainAgentM }), 201);
      expect(created).toMatchObject({ assigneeAgentId: mainAgentM, responsibleUserId: personQ });
    } finally {
      if (previous === undefined) delete process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE;
      else process.env.PAPERCLIP_RESPONSIBLE_USER_AUTHZ_MODE = previous;
      await server.db.update(companyMemberships).set({ membershipRole: "owner" }).where(member);
      await server.db.insert(principalPermissionGrants).values(grant!);
    }
  });

  async function nativeWorker(withPerson: boolean) {
    const f = await server.fixture(withPerson ? { connectionScenario: "fresh" } : {});
    const { db } = server;
    const main = randomUUID(), company = f.companyId;
    await db.insert(companyMemberships).values([personQ, third].map(principalId => ({
      companyId: company, principalType: "user", principalId, membershipRole: "member", status: "active",
    })));
    await db.insert(agents).values({ companyId: company, id: main, createdByUserId: personQ, name: "Main agent",
      adapterType: "paperclip_runner", adapterConfig: { provider: "codex" }, status: "idle" });
    await db.insert(userCompanyPreferences).values({ companyId: company, userId: personQ, primaryAgentId: main, primaryAgentInitialized: true });
    const authority = new PaperclipRunnerToolAuthority(db, { companyId: company, agentId: f.agentId, runId: f.runId,
      issueId: f.issueId, apiUrl: server.apiUrl, storage: server.storage, enqueueWakeup: heartbeatService(db).wakeup });
    const reassign = (row: typeof issues.$inferSelect, idempotencyKey = randomUUID()) => authority.execute({ tool: "reassign_task", callId: randomUUID(), arguments: {
      taskId: row.id, assigneeActorId: main, expectedAssigneeActorId: row.assigneeAgentId, expectedStatusVersion: row.statusVersion,
      idempotencyKey, reason: "One task",
    } });
    const create = (title: string, idempotencyKey = randomUUID()) => authority.execute({ tool: "create_task", callId: randomUUID(), arguments: {
      idempotencyKey, title, assigneeActorId: main, status: "todo",
    } });
    return { f, company, main, create, reassign };
  }

  it("requires a person for both native handovers", async () => {
    const { company, create, reassign } = await nativeWorker(false);
    const [row] = await server.db.insert(issues).values({ companyId: company, title: randomUUID(),
      responsibleUserId: personQ, status: "todo" }).returning();
    const before = await state(company);
    await expect(create(randomUUID())).rejects.toMatchObject({ status: 403 });
    await expect(reassign(row!)).rejects.toMatchObject({ status: 403 });
    expect(await state(company)).toEqual(before);
  });

  it.each(["create_task", "reassign_task"] as const)("native %s assigns and wakes once for the asking member", async tool => {
    const { f, company, main, create, reassign } = await nativeWorker(true);
    const { db } = server, title = randomUUID(), key = randomUUID();
    let submit: () => Promise<unknown>;
    if (tool === "create_task") {
      submit = () => create(title, key);
    } else {
      for (const person of [null, personQ, third]) {
        const [other] = await db.insert(issues).values({ companyId: company, title: randomUUID(), status: "todo",
          responsibleUserId: person }).returning();
        const before = await state(company);
        await expect(reassign(other!)).rejects.toMatchObject({ status: 403 });
        expect(await state(company)).toEqual(before);
      }
      const [own] = await db.insert(issues).values({ companyId: company, title, status: "todo", responsibleUserId: f.responsibleUserId }).returning();
      submit = () => reassign(own!, key);
    }
    const first = await submit();
    const [saved] = await db.select().from(issues).where(and(eq(issues.companyId, company), eq(issues.title, title)));
    await expectWakeFor(saved!.id, tool, company, main, f.responsibleUserId!);
    await checkActivity(saved!.id, tool === "create_task" ? "issue.created" : "issue.reassigned", f.agentId, f.responsibleUserId!);
    expect(await submit()).toEqual(first);
    const rows = await db.select().from(issues).where(and(eq(issues.companyId, company), eq(issues.title, title)));
    expect(rows).toMatchObject([{ id: saved!.id, status: "todo", assigneeAgentId: main }]);
    const runs = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, company), eq(heartbeatRuns.issueId, saved!.id)));
    expect(runs).toHaveLength(1);
    const wakes = await db.select().from(agentWakeupRequests).where(and(
      eq(agentWakeupRequests.companyId, company), eq(agentWakeupRequests.agentId, main)));
    expect(wakes.filter(w => w.status !== "coalesced")).toHaveLength(1);
    expect(wakes.every(w => w.runId === runs[0]!.id)).toBe(true);
  });

  // Place a handed-over backlog task at the start of a turn without running a provider.
  async function handedTask(status: "todo" | "in_progress") {
    const created = await observed(await callH("POST", `/companies/${companyId}/issues`, {
      title: randomUUID(), status: "backlog", assigneeAgentId: mainAgentM,
    }), 201);
    const [row] = await server.db.update(issues).set({ status }).where(and(eq(issues.companyId, companyId),
      eq(issues.id, created.id as string))).returning();
    expect(row).toMatchObject({ assigneeAgentId: mainAgentM, responsibleUserId: personP });
    return row!;
  }

  it("keeps a task retry by the requester with that person", async () => {
    const existing = await handedTask("todo");
    const failedRunId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ companyId, agentId: mainAgentM, id: failedRunId, status: "failed",
      issueId: existing.id, errorCode: "process_failed", resultJson: { executionRecovery: { kind: "bootstrap", providerWorkStarted: false } },
      invocationSource: "assignment", responsibleUserId: existing.responsibleUserId, contextSnapshot: { issueId: existing.id }, finishedAt: new Date() });
    const retry = await observed(await humanCall(personP, "POST", `/issues/${existing.id}/retry`, {
      observedRunId: failedRunId, idempotencyKey: randomUUID(),
    }), 202);
    expect(retry.accepted).toBe(true);
    await expect.poll(async () => {
      const [run] = await server.db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, mainAgentM),
        sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' = ${retry.requestId}`));
      return run?.responsibleUserId;
    }, { timeout: 10_000 }).toBe(personP);
  });

  async function personalSignIns() {
    const { db } = server;
    const applicationId = randomUUID(), connectionId = randomUUID(), profileId = randomUUID();
    await db.insert(toolApplications).values({ companyId, id: applicationId, applicationKey: applicationId,
      name: applicationId, type: "mcp_http", status: "active" });
    const shared = { companyId, applicationId, status: "active", enabled: true, healthStatus: "ok", credentialPolicy: "per_user" } as const;
    await db.insert(toolConnections).values({ ...shared, id: connectionId, uid: connectionId, name: connectionId,
      transport: "mcp_remote", authKind: "none", config: { tokenBroker: { enabled: true, path: "static" } } });
    await db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: mainAgentM });
    await db.insert(toolProfiles).values({ id: profileId, companyId, profileKey: profileId, name: profileId, defaultAction: "deny" });
    await db.insert(toolProfileBindings).values({ companyId, profileId, targetType: "agent", targetId: mainAgentM });
    await db.insert(toolProfileEntries).values([
      { companyId, profileId, selectorType: "connection", effect: "include", connectionId },
      { companyId, profileId, selectorType: "tool_name", effect: "include", toolName: "connection_token.mint" },
    ]);
    const signIns: { grantId: string; account: string }[] = [];
    for (const person of [personP, personQ]) {
      const account = randomUUID(), grantId = randomUUID();
      await db.insert(toolConnections).values({ ...shared, id: account, uid: account, name: account, connectionPurpose: "ai",
        transport: "runtime_auth", authKind: "api_key", config: { ai: { provider: "openai", method: "api_key" } } });
      await db.insert(connectionGrants).values([
        { companyId, connectionId, id: grantId, subjectUserId: person, kind: "user", status: "active" },
        { companyId, connectionId: account, subjectUserId: person, kind: "user", status: "active" },
      ]);
      signIns.push({ grantId, account });
    }
    return { connectionId, signIns };
  }

  it("selects the asking person's sign-in and AI account and attributes comments and new tasks to that person", async () => {
    const { connectionId, signIns } = await personalSignIns();
    const source = await handedTask("in_progress");
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ companyId, id: runId, agentId: mainAgentM, status: "running",
      invocationSource: "assignment", responsibleUserId: source.responsibleUserId, contextSnapshot: { issueId: source.id } });
    await server.db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, source.id));
    const asMain = (method: string, path: string, body?: object) =>
      agentCall(mainAgentM, companyId, source.responsibleUserId, method, path, body, runId);
    const comment = await observed(await asMain("POST", `/issues/${source.id}/comments`, { body: "Progress" }), 201);
    expect(comment).toMatchObject({ authorAgentId: mainAgentM, onBehalfOfUserId: personP });
    await checkActivity(source.id, "issue.comment_added", mainAgentM);
    const next = await observed(await asMain("POST", `/companies/${companyId}/issues`, { title: "Next task" }), 201);
    expect(next.responsibleUserId).toBe(personP);
    expect(next.createdByAgentId).toBe(mainAgentM);
    const ai = await observed(await asMain("GET", `/companies/${companyId}/ai-connections`), 200);
    expect(ai.currentUserId).toBe(personP);
    expect((ai.connections as { id: string }[]).map(c => c.id)).toEqual([signIns[0]!.account]);
    const path = `/agents/me/connections/${connectionId}/token`;
    // Static grants identify the selected sign-in without delivering a credential.
    const chosen = await observed(await asMain("POST", path, {}), 409);
    expect(chosen.code).toBe("use_env_lease");
    expect(chosen.grantId).toBe(signIns[0]!.grantId);
    await observed(await asMain("POST", path, { subject: { type: "user", userId: personQ } }), 403);
  });

  it("does not grant a connection test, a skill test or a channel assignment", async () => {
    const { connectionId } = await personalSignIns();
    const root = `/companies/${companyId}`;
    const [skill] = await server.db.insert(companySkills).values({ companyId, key: `company/${companyId}/saved-review`,
      slug: "saved-review", name: "Saved review", markdown: "# Saved review" }).returning();
    const path = "work";
    await observed(await callH("POST", root + "/channels", { path }), 201);
    const before = await state();
    for (const [method, route, body] of [
      ["GET", `/tool-connections/${connectionId}/test-agents/${mainAgentM}/access`, undefined],
      ["POST", root + `/skills/${skill!.id}/test-runs`, { agentId: mainAgentM, content: "Test this skill" }],
      ["POST", root + "/channels/posts", { channel: path, title: "Post", assigneeAgentId: mainAgentM }],
      ["POST", root + "/issues/batch", { channel: path, tasks: [{ key: "first", title: "Task", assigneeAgentId: mainAgentM }] }],
    ] as const) {
      const result = await callH(method, route, body);
      const detail = await bodyOf(result);
      expect.soft(result.status, route + ": " + String(detail.error)).toBe(403);
    }
    expect(await state()).toEqual(before);
  });

  it("does not grant an instruction edit, taskless wake, message in another person's chat or replacement import", async () => {
    const [chat] = await server.db.insert(issues).values({ companyId, title: "Conversation", responsibleUserId: personQ,
      assigneeAgentId: mainAgentM, conversationUserId: personQ, conversationAgentId: mainAgentM, conversationState: "active" }).returning();
    const before = await state();
    await observed(await callH("PUT", `/agents/${mainAgentM}/instructions-bundle/file`,
      { path: "AGENTS.md", content: "Other work", baseRevisionId: null }), 403);
    await observed(await callH("POST", `/agents/${mainAgentM}/wakeup`, { source: "on_demand" }), 403);
    await observed(await callH("POST", `/issues/${chat!.id}/comments`, { body: "Other work" }), 403);
    const include = { company: false, agents: true, projects: false, issues: false };
    const exported = await observed(await humanCall(personQ, "POST", `/companies/${companyId}/export`,
      { include, agents: [mainAgentM] }), 200);
    await observed(await callH("POST", "/companies/import", {
      source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include,
      target: { mode: "existing_company", companyId }, agents: "all", collisionStrategy: "replace",
    }), 403);
    expect(await state()).toEqual(before);
  });

  it("does not reassign a routine execution as a one-time task", async () => {
    const [work] = await server.db.insert(issues).values({ companyId, title: randomUUID(), status: "todo",
      responsibleUserId: personP, originKind: "routine_execution", originId: randomUUID() }).returning();
    const before = await state();
    await observed(await callH("PATCH", `/issues/${work!.id}`, { assigneeAgentId: mainAgentM }), 403);
    expect(await state()).toEqual(before);
  });

  it("does not allow an ordinary agent to change, pause or schedule another person's main agent", async () => {
    const initial = await state();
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
    expect(await state()).toEqual(initial);
  });

  it("keeps ordinary changes to a main agent with the person it belongs to", async () => {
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
    const initial = await state();
    const before = await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)));
    const created = await agentCall(foreignAgent, foreignCompanyId, foreignPerson, "POST",
      `/companies/${companyId}/issues`, { title: `Foreign hand-off ${randomUUID()}`, assigneeAgentId: mainAgentM, status: "todo" });
    expect(created.status, JSON.stringify(await created.clone().json())).toBe(403);
    expect(await server.db.select({ id: issues.id }).from(issues).where(and(
      eq(issues.companyId, companyId), eq(issues.assigneeAgentId, mainAgentM)))).toHaveLength(before.length);
    expect(await state()).toEqual(initial);
  });

  it.each(["unassigned", "with the worker"])("hands over a task in its current status: %s", async which => {
    const blocked = await task(personP, which === "unassigned" ? null : ordinaryAgentH);
    await observed(await humanCall(personP, "PATCH", `/issues/${blocked.id}`,
      { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for my word" } }), 200);
    const before = await state();
    await observed(await callH("PATCH", `/issues/${blocked.id}`, { assigneeAgentId: mainAgentM }), 200);
    // Wakes are written after the answer; a later one shows that they have arrived.
    const open = await task(personP);
    await observed(await callH("PATCH", `/issues/${open.id}`, { assigneeAgentId: mainAgentM }), 200);
    await expectWakeFor(open.id, "open work");
    const saved = (await state()).tasks.find((row) => row.id === blocked.id)!;
    expect(saved.status).toBe("blocked");
    expect(saved.assignee).toBe(mainAgentM);
    const mine = await server.db.select({ status: agentWakeupRequests.status, payload: agentWakeupRequests.payload })
      .from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, mainAgentM));
    expect(mine.filter((row) => (row.payload as { issueId?: string } | null)?.issueId === blocked.id && row.status === "queued")).toEqual([]);
    expect((await state()).runs).toHaveLength(before.runs.length + 1);
  });

  it.each(["an ordinary agent", "another person's main agent"])("places a follow-up: %s", async which => {
    const source = await task(personP, ordinaryAgentH, "in_progress");
    const runId = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: ordinaryAgentH, status: "running", responsibleUserId: personP,
      runtimeMode: "native", nativeIssueId: source.id, invocationSource: "assignment", contextSnapshot: { issueId: source.id } });
    const target = which === "an ordinary agent" ? ownerAgentK : mainAgentM;
    const created = await observed(await agentCall(ordinaryAgentH, companyId, personP, "POST", `/companies/${companyId}/issues`,
      { title: "Follow-up", status: "todo", assigneeAgentId: target }, runId), 201);
    expect(created).toMatchObject({ assigneeAgentId: target, parentId: source.id });
  });

  it("applies the assignment rules to a task that moves", async () => {
    const guarded = randomUUID(), worker = randomUUID(), runId = randomUUID();
    await server.db.insert(agents).values([
      { id: guarded, companyId, name: "Protected agent", createdByUserId: personQ, status: "idle", adapterType: "paperclip_runner",
        permissions: { authorizationPolicy: { assignmentPolicy: { mode: "protected" } } } },
      { id: worker, companyId, name: "Worker without a grant", createdByUserId: personP, status: "idle", adapterType: "paperclip_runner" },
    ]);
    await server.db.insert(companyMemberships).values([guarded, worker].map((principalId) => (
      { companyId, principalType: "agent", principalId, status: "active", membershipRole: "member" })));
    await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: worker, status: "running", responsibleUserId: personP,
      runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
    const edit = (id: string) => agentCall(worker, companyId, personP, "PATCH", `/issues/${id}`, { title: "Edited", assigneeAgentId: guarded }, runId);
    await observed(await edit((await task(personP)).id), 403);
    const existing = await task(personP, guarded);
    const gate = await hold(server.db, sql`update issues set assignee_agent_id = ${unattended}
      where company_id = ${companyId} and id = ${existing.id}`);
    let answered = false;
    const pending = edit(existing.id).finally(() => { answered = true; });
    try {
      await waitForBlocker(server.db, gate.pid, 0, () => answered);
    } finally {
      await gate.release();
    }
    expect([403, 409]).toContain((await pending).status);
    const [saved] = await server.db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, existing.id)));
    expect(saved!.assigneeAgentId).toBe(unattended);
  });

  it("records the reason for a handover", async () => {
    const reasonOf = async (id: string, action: string) => {
      const rows = await (await humanCall(personQ, "GET", `/issues/${id}/activity`)).json() as { action: string; details?: { authorizationReason?: string } }[];
      return rows.find((row) => row.action === action)?.details?.authorizationReason;
    };
    const created = await observed(await callH("POST", `/companies/${companyId}/issues`,
      { title: "New work", status: "todo", assigneeAgentId: mainAgentM }), 201);
    const existing = await task(personP);
    await observed(await callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM }), 200);
    expect(await reasonOf(existing.id, "issue.updated")).toBe(await reasonOf(created.id as string, "issue.created"));
  });

  it("decides a handover on the task as it stands", async () => {
    const existing = await task(personP, ownerAgentK);
    const id = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id, companyId, agentId: ownerAgentK, status: "queued", responsibleUserId: personP,
      runtimeMode: "legacy", invocationSource: "assignment", contextSnapshot: { issueId: existing.id } });
    await server.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, existing.id));
    const work = () => server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
    const before = await work();
    // The request has read the task and waits for its own run's row while the task gets another responsible person.
    const gate = await hold(server.db, sql`with moved as (update issues set responsible_user_id = ${personQ}
      where company_id = ${companyId} and id = ${existing.id}) select id from heartbeat_runs where id = ${runIds.get(ordinaryAgentH)!} for update`);
    let answered = false;
    const pending = callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM }).finally(() => { answered = true; });
    try {
      await waitForBlocker(server.db, gate.pid, 0, () => answered);
    } finally {
      await gate.release();
    }
    await observed(await pending, 403);
    expect(await work()).toEqual(before);
  });

  it("starts a handed-over task when a person unblocks it", async () => {
    const earlier = await task(personP, null, "done"), waiting = await task(personP);
    const path = `/issues/${waiting.id}`;
    await observed(await humanCall(personP, "PATCH", path, { status: "blocked", blockedByIssueIds: [earlier.id],
      unblockDescriptor: { owner: "board", action: "Wait for my word" } }), 200);
    expect(await observed(await callH("PATCH", path, { assigneeAgentId: mainAgentM }), 200)).toMatchObject({ status: "blocked" });
    await observed(await humanCall(personP, "PATCH", path, { status: "todo" }), 200);
    await expect.poll(() => server.db.select({ status: agentWakeupRequests.status, reason: agentWakeupRequests.reason })
      .from(agentWakeupRequests).where(and(eq(agentWakeupRequests.agentId, mainAgentM),
        sql`${agentWakeupRequests.payload}->>'issueId' = ${waiting.id}`)), { timeout: 10_000 })
      .toEqual([{ status: "queued", reason: "issue_status_changed" }]);
  });

  describe("run settings of the work", () => {
    // A run may write to other tasks only so often; every case has its own.
    beforeEach(async () => {
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId: ordinaryAgentH, status: "running", responsibleUserId: personP,
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
      runIds.set(ordinaryAgentH, id);
    });

    // Settings of a task: `chosen` comes with the work, `extra` belongs to the main agent's owner.
    const chosen = { model: "sample-model", modelReasoningEffort: "high" };
    const extra = { command: "sample", env: { SAMPLE: "1" }, instructionsFilePath: "sample.md" };
    const settings = (config: object, more: object = {}) => ({ assigneeAdapterOverrides: { adapterConfig: config, ...more } });
    const savedSettings = async (id: string) => (await server.db.select({ value: issues.assigneeAdapterOverrides })
      .from(issues).where(eq(issues.id, id)))[0]!.value;
    const wakesFor = async (id: string) => (await server.db.select({ agentId: agentWakeupRequests.agentId, status: agentWakeupRequests.status,
      reason: agentWakeupRequests.reason, payload: agentWakeupRequests.payload }).from(agentWakeupRequests)
      .where(eq(agentWakeupRequests.companyId, companyId)))
      .filter((row) => (row.payload as { issueId?: string } | null)?.issueId === id)
      .map(({ agentId, status, reason }) => ({ agentId, status, reason }));

    /** Each prepares what a request needs, and returns the request with these fields added. */
    const roads = {
      "a new task": async () => (body: object) => callH("POST", `/companies/${companyId}/issues`,
        { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM, ...body }),
      "a child": async () => {
        const parent = await task(personP);
        return (body: object) => callH("POST", `/issues/${parent.id}/children`, { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM, ...body });
      },
      "a plan's second task": async () => {
        const source = await task(personP, ordinaryAgentH);
        const { endpoint, revisionId } = await acceptPlan(async (method, path, body) => {
          const response = await humanCall(personP, method, path, body as object);
          return { status: response.status, body: await bodyOf(response), setCookie: [] };
        }, source.id);
        return (body: object) => callH("POST", endpoint, { acceptedPlanRevisionId: revisionId, children: [
          { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM },
          { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM, ...body },
        ] });
      },
      "a move": async () => {
        const existing = await task(personP, ownerAgentK);
        return (body: object) => callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM, ...body });
      },
      "an edit of the requester's task": async () => {
        const existing = await task(personP, mainAgentM);
        return (body: object) => callH("PATCH", `/issues/${existing.id}`, body);
      },
      "an edit of the recipient's task": async () => {
        const existing = await task(personQ, mainAgentM);
        return (body: object) => callH("PATCH", `/issues/${existing.id}`, body);
      },
      "an edit by a person": async () => {
        const existing = await task(personP, mainAgentM);
        return (body: object) => humanCall(personP, "PATCH", `/issues/${existing.id}`, body);
      },
      "an edit in a run without a person": async () => {
        const existing = await task(null, mainAgentM);
        return (body: object) => agentCall(unattended, companyId, null, "PATCH", `/issues/${existing.id}`, body);
      },
    };
    const everyRoad = Object.keys(roads) as (keyof typeof roads)[];

    it.each(everyRoad)("keeps other run settings with the main agent's owner: %s", async road => {
      const send = await roads[road]();
      const before = await state();
      const refused = await observed(await send(settings({ ...chosen, ...extra })), 403);
      for (const name of Object.keys(extra)) expect(refused.error).toContain(`adapterConfig.${name}`);
      expect(refused.error).not.toContain("adapterConfig.model");
      expect(await state()).toEqual(before);
    });

    it.each(everyRoad)("takes the model and the reasoning level with the work: %s", async road => {
      const send = await roads[road]();
      const result = await bodyOf(await send(settings(chosen)));
      const id = (result.newlyCreatedChildIssueIds as string[] | undefined)?.[1] ?? result.id as string;
      expect(id, JSON.stringify(result)).toEqual(expect.any(String));
      expect(await savedSettings(id)).toEqual({ adapterConfig: chosen });
    });

    it.each([
      ["useProjectWorkspace", settings({}, { useProjectWorkspace: true })],
      ["adapterConfig.chrome", settings({ chrome: true })],
      ["adapterConfig.fastMode", settings({ fastMode: true })],
      ["adapterConfig.aLaterSetting", settings({ ...chosen, aLaterSetting: "on" })],
      ["adapterConfig.model", settings({ model: { name: "sample-model" } })],
    ])("names a setting that its owner chooses: %s", async (field, body) => {
      const existing = await task(personP, mainAgentM);
      const before = await state();
      const refused = await observed(await callH("PATCH", `/issues/${existing.id}`, body), 403);
      expect(refused).toMatchObject({ error: expect.stringContaining(field), details: { fields: [field] } });
      expect(await state()).toEqual(before);
    });

    it.each(["piRpcThinkingLevel", "modelReasoningEffort", "reasoningEffort", "effort", "thinking", "variant"])(
      "takes %s as a reasoning level", async key => {
        const existing = await task(personP, mainAgentM);
        await observed(await callH("PATCH", `/issues/${existing.id}`, settings({ [key]: "high" })), 200);
        expect(await savedSettings(existing.id)).toEqual({ adapterConfig: { [key]: "high" } });
      });

    it("leaves the settings that the owner has chosen as they are", async () => {
      const existing = await task(personP, mainAgentM);
      const path = `/issues/${existing.id}`, own = settings({ ...chosen, ...extra }, { useProjectWorkspace: false });
      await observed(await humanCall(personQ, "PATCH", path, own), 200);
      expect(await observed(await callH("PATCH", path, { title: "Edited" }), 200)).toMatchObject({ title: "Edited" });
      await observed(await callH("PATCH", path, settings({ ...extra, model: "other-model" }, { useProjectWorkspace: false })), 200);
      const saved = { adapterConfig: { ...extra, model: "other-model" }, useProjectWorkspace: false };
      expect(await savedSettings(existing.id)).toEqual(saved);
      for (const body of [settings({ ...extra, command: "other" }, { useProjectWorkspace: false }), settings(chosen), { assigneeAdapterOverrides: null }]) {
        await observed(await callH("PATCH", path, body), 403);
        expect(await savedSettings(existing.id)).toEqual(saved);
      }
    });

    it.each(["its owner", "its owner's worker", "the main agent"])("takes every setting from %s", async who => {
      const runId = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: mainAgentM, status: "running",
        responsibleUserId: null, runtimeMode: "native", invocationSource: "timer", contextSnapshot: {} });
      const call = (method: string, path: string, body: object) => who === "its owner" ? humanCall(personQ, method, path, body)
        : who === "the main agent" ? agentCall(mainAgentM, companyId, null, method, path, body, runId) : callK(method, path, body);
      const all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
      const created = await observed(await call("POST", `/companies/${companyId}/issues`,
        { title: randomUUID(), status: "todo", assigneeAgentId: mainAgentM, ...all }), 201);
      expect(await savedSettings(created.id as string)).toEqual(all.assigneeAdapterOverrides);
      const held = await task(personQ, mainAgentM);
      await observed(await call("PATCH", `/issues/${held.id}`, all), 200);
      expect(await savedSettings(held.id)).toEqual(all.assigneeAdapterOverrides);
      // Settings that come with the move count whole, whatever the task had before.
      const moved = await task(personQ, ordinaryAgentH);
      await observed(await callH("PATCH", `/issues/${moved.id}`, settings({ command: "earlier" })), 200);
      await observed(await call("PATCH", `/issues/${moved.id}`, { assigneeAgentId: mainAgentM, ...all }), 200);
      expect(await savedSettings(moved.id)).toEqual(all.assigneeAdapterOverrides);
    });

    it("keeps every setting of a task for an ordinary agent", async () => {
      const all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
      const created = await observed(await callH("POST", `/companies/${companyId}/issues`,
        { title: randomUUID(), status: "todo", assigneeAgentId: ordinaryAgentH, ...all }), 201);
      await observed(await callH("PATCH", `/issues/${created.id}`, { assigneeAgentId: ownerAgentK }), 200);
      expect(await savedSettings(created.id as string)).toEqual(all.assigneeAdapterOverrides);
      await observed(await agentCall(unattended, companyId, null, "PATCH", `/issues/${created.id}`, settings({ ...extra, command: "other" })), 200);
      expect(await savedSettings(created.id as string)).toEqual({ adapterConfig: { ...extra, command: "other" } });
    });

    it("repeats no earlier settings in a move", async () => {
      const existing = await task(personP, ordinaryAgentH);
      await observed(await callH("PATCH", `/issues/${existing.id}`, settings(extra)), 200);
      const before = await state();
      await observed(await callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM, ...settings(extra) }), 403);
      expect(await state()).toEqual(before);
    });

    it("applies the rule on settings to the holder at the time of the write", async () => {
      const existing = await task(personP, ownerAgentK);
      const gate = await hold(server.db, sql`update issues set assignee_agent_id = ${mainAgentM}
        where company_id = ${companyId} and id = ${existing.id}`);
      let answered = false;
      const pending = callH("PATCH", `/issues/${existing.id}`, { title: "Edited", ...settings(extra) }).finally(() => { answered = true; });
      try {
        await waitForBlocker(server.db, gate.pid, 0, () => answered);
      } finally {
        await gate.release();
      }
      await observed(await pending, 403);
      const [saved] = await server.db.select().from(issues).where(eq(issues.id, existing.id));
      expect(saved).toMatchObject({ title: existing.title, assigneeAgentId: mainAgentM, assigneeAdapterOverrides: null });
    });

    it.each(["a move", "a comment that interrupts"])("leaves current work alone when it refuses settings: %s", async which => {
      const holder = which === "a move" ? ownerAgentK : mainAgentM;
      const existing = await task(personP, holder);
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId: holder, status: "queued", responsibleUserId: personP,
        runtimeMode: "legacy", invocationSource: "assignment", contextSnapshot: { issueId: existing.id } });
      await server.db.update(issues).set({ executionRunId: id }).where(eq(issues.id, existing.id));
      const work = () => server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
      const before = [await state(), await work()];
      if (which === "a move") await observed(await callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM, ...settings(extra) }), 403);
      else await observed(await humanCall(personP, "PATCH", `/issues/${existing.id}`, { comment: "Use this", interrupt: true, ...settings(extra) }), 403);
      expect([await state(), await work()]).toEqual(before);
    });

    /** The activity that says so holds what stood on the task, without the model and the reasoning level that stay. */
    async function expectEarlierSettingsOff(id: string, main = mainAgentM) {
      expect(await savedSettings(id)).toEqual({ adapterConfig: chosen });
      const entries = await server.db.select({ details: activityLog.details }).from(activityLog)
        .where(and(eq(activityLog.entityId, id), eq(activityLog.action, "issue.earlier_settings_removed")));
      expect(entries).toEqual([{ details: { assigneeAgentId: main,
        message: "The settings chosen for this task were taken off, because a person's main agent has it now. Please choose them again if you still want them.",
        fields: [...Object.keys(extra).map((name) => `adapterConfig.${name}`), "useProjectWorkspace"].sort(),
        settings: { adapterConfig: extra, useProjectWorkspace: true } } }]);
    }

    it.each([
      "the worker moves it", "the owner moves it", "a review starts", "the main agent checks it out", "the owner assigns it",
      "the owner hands it off", "the owner labels and moves it", "a channel's queue hands it out", "its person leaves",
    ])("starts a main agent without the settings of an earlier agent: %s", async how => {
      const existing = await task(personP, how === "the main agent checks it out" ? null : ordinaryAgentH);
      const path = `/issues/${existing.id}`;
      await observed(await callH("PATCH", path, settings({ ...chosen, ...extra }, { useProjectWorkspace: true })), 200);
      if (how === "the worker moves it") await observed(await callH("PATCH", path, { assigneeAgentId: mainAgentM }), 200);
      else if (how === "the owner moves it") await observed(await humanCall(personQ, "PATCH", path, { assigneeAgentId: mainAgentM }), 200);
      else if (how === "a review starts") {
        await observed(await humanCall(personP, "PATCH", path, { status: "in_progress",
          executionPolicy: { stages: [{ type: "review", participants: [{ type: "agent", agentId: mainAgentM }] }] } }), 200);
        expect(await observed(await callH("PATCH", path, { status: "done", comment: "Ready" }), 200)).toMatchObject({ status: "in_review" });
      } else if (how === "the main agent checks it out") {
        const runId = randomUUID();
        await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: mainAgentM, status: "running",
          responsibleUserId: personQ, runtimeMode: "native", invocationSource: "timer", contextSnapshot: {} });
        const taken = await observed(await agentCall(mainAgentM, companyId, personQ, "POST", `${path}/checkout`,
          { agentId: mainAgentM, expectedStatuses: ["todo"] }, runId), 200);
        expect(taken.assigneeAdapterOverrides).toEqual({ adapterConfig: chosen });
      } else if (how === "the owner assigns it") await observed(await humanCall(personQ, "POST", `${path}/assign`, { assigneeAgentId: mainAgentM }), 200);
      else if (how === "the owner hands it off") await observed(await humanCall(personQ, "POST", `${path}/handoff`, { assignee: mainAgentM }), 200);
      else if (how === "the owner labels and moves it") {
        await observed(await humanCall(personQ, "PATCH", path, { assigneeAgentId: mainAgentM, labels: { area: "sample" } }), 200);
      } else if (how === "a channel's queue hands it out") {
        const [channel] = await server.db.insert(channels).values({ companyId, path: `queue-${randomUUID().slice(0, 8)}`,
          queueConfig: { managedPool: { agentId: mainAgentM, maxConcurrency: 1 } } } as typeof channels.$inferInsert).returning();
        await server.db.update(issues).set({ assigneeAgentId: null, channelId: channel!.id, scope: "channel" }).where(eq(issues.id, existing.id));
        await dispatchManagedChannelPool(server.db, companyId, channel!.id, {});
      } else {
        const leaving = randomUUID(), now = new Date();
        await server.db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: personQ, permissionKey: "users:manage_permissions" });
        await server.db.insert(authUsers).values({ id: leaving, name: "Leaving member", email: `${leaving}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
        const [member] = await server.db.insert(companyMemberships).values(
          { companyId, principalType: "user", principalId: leaving, status: "active", membershipRole: "member" }).returning();
        await server.db.update(issues).set({ assigneeAgentId: null, assigneeUserId: leaving }).where(eq(issues.id, existing.id));
        await observed(await humanCall(personQ, "POST", `/companies/${companyId}/members/${member!.id}/archive`,
          { reassignment: { assigneeAgentId: mainAgentM } }), 200);
      }
      expect(await observed(await callH("GET", path), 200)).toMatchObject({ assigneeAgentId: mainAgentM });
      await expectEarlierSettingsOff(existing.id);
    });

    it("native reassign_task starts a main agent without the settings of an earlier agent", async () => {
      const { f, company, main, reassign } = await nativeWorker(true);
      const [row] = await server.db.insert(issues).values({ companyId: company, title: randomUUID(), status: "todo",
        responsibleUserId: f.responsibleUserId, ...settings({ ...chosen, ...extra }, { useProjectWorkspace: true }) }).returning();
      await reassign(row!);
      expect((await server.db.select().from(issues).where(eq(issues.id, row!.id)))[0]).toMatchObject({ assigneeAgentId: main });
      await expectEarlierSettingsOff(row!.id, main);
    });

    it("applies the rule on settings to a plugin's call", async () => {
      const services = buildHostServices(server.db, "settings-test", "settings-test",
        { forPlugin: () => ({ emit: () => undefined, subscribe: () => undefined, clear: () => undefined }) } as never);
      const asRun = <T>(act: () => Promise<T>) => withPluginInteractionOrigin({ companyId, agentId: ordinaryAgentH, runId: runIds.get(ordinaryAgentH)! }, act);
      const all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
      try {
        const held = await task(personP, mainAgentM), moved = await task(personP, ownerAgentK);
        const before = await state();
        const edit = { companyId, issueId: held.id, patch: { title: "Edited", ...all } };
        await expect(asRun(() => services.issues.update(edit as never))).rejects.toMatchObject({ status: 403, hostCallPolicyRefusal: "primary_agent_owner" });
        await expect(services.issues.update({ ...edit, patch: { ...edit.patch, actorUserId: personP } } as never)).rejects.toMatchObject({ status: 403 });
        expect(await state()).toEqual(before);
        await asRun(() => services.issues.update({ ...edit, patch: settings(chosen) } as never));
        expect(await savedSettings(held.id)).toEqual({ adapterConfig: chosen });
        const owners = await services.issues.create({ companyId, title: randomUUID(), assigneeAgentId: mainAgentM, actorUserId: personQ, ...all } as never);
        expect(await savedSettings(owners.id)).toEqual(all.assigneeAdapterOverrides);
        await services.issues.update({ companyId, issueId: moved.id, patch: { ...all, actorUserId: personP } } as never);
        await services.issues.update({ companyId, issueId: moved.id, patch: { assigneeAgentId: mainAgentM, actorUserId: personQ } } as never);
        await expectEarlierSettingsOff(moved.id);
      } finally { services.dispose(); }
    });

    it("applies the rule on settings to an imported task", async () => {
      const include = { company: false, agents: false, projects: false, issues: true };
      const source = await task(personQ, mainAgentM, "backlog");
      await observed(await humanCall(personQ, "PATCH", `/issues/${source.id}`, settings({ ...chosen, instructionsFilePath: "sample.md" })), 200);
      const exported = await observed(await humanCall(personQ, "POST", `/companies/${companyId}/export`,
        { include: { ...include, agents: true }, agents: [mainAgentM], issues: [source.id] }), 200);
      const send = (person: string) => humanCall(person, "POST", "/companies/import", {
        source: { type: "inline", rootPath: exported.rootPath, files: exported.files }, include,
        target: { mode: "existing_company", companyId }, collisionStrategy: "rename",
      });
      const before = await state();
      expect((await observed(await send(personP), 403)).error).toContain("adapterConfig.instructionsFilePath");
      expect(await state()).toEqual(before);
      await observed(await send(personQ), 200);
      const copies = await server.db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, source.title)));
      expect(copies).toHaveLength(2);
      for (const copy of copies) expect(copy).toMatchObject({ assigneeAgentId: mainAgentM, assigneeAdapterOverrides: { adapterConfig: { instructionsFilePath: "sample.md" } } });
    });

    it("runs a task with the settings its owner chose, or with the main agent's own", async () => {
      const { db } = server, owner = randomUUID(), main = randomUUID(), now = new Date();
      const folder = await mkdtemp(join(tmpdir(), "task-settings-")), output = join(folder, "output");
      await db.insert(authUsers).values({ id: owner, name: "Third owner", email: `${owner}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
      await db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: owner, status: "active", membershipRole: "owner" });
      await db.insert(agents).values({ id: main, companyId, name: "Main agent with a command", createdByUserId: owner, status: "idle", adapterType: "process",
        adapterConfig: { command: process.execPath, cwd: folder, env: { SAMPLE: "the agent's own" },
          args: ["-e", `require("fs").appendFileSync(${JSON.stringify(output)}, process.env.SAMPLE + "\\n")`] },
        runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } });
      await db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: main, status: "active", membershipRole: "member" });
      await db.insert(userCompanyPreferences).values({ companyId, userId: owner, primaryAgentId: main, primaryAgentInitialized: true });
      const run = async (id: string) => {
        await expect.poll(async () => (await wakesFor(id)).length, { timeout: 10_000 }).toBe(1);
        process.env.PAPERCLIP_CROSS_PROCESS_WORK = "false";
        try {
          const heartbeat = heartbeatService(db);
          await heartbeat.resumeQueuedRunsForAgent(companyId, main);
          await heartbeat.drainActiveRunExecutions();
        } finally { process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; }
        return (await readFile(output, "utf8")).trim().split("\n").at(-1);
      };
      const own = await task(owner), handed = await task(personP, ordinaryAgentH);
      await observed(await humanCall(owner, "PATCH", `/issues/${own.id}`, { assigneeAgentId: main, ...settings({ env: { SAMPLE: "the owner's" } }) }), 200);
      expect(await run(own.id)).toBe("the owner's");
      await observed(await callH("PATCH", `/issues/${handed.id}`, settings({ env: { SAMPLE: "the worker's" } })), 200);
      await observed(await callH("PATCH", `/issues/${handed.id}`, { assigneeAgentId: main }), 200);
      expect(await run(handed.id)).toBe("the agent's own");
    });

    it.each(["a new task", "a child", "a plan's second task"] as const)("starts a main agent when its task is open: %s", async road => {
      const make = async (assigneeAgentId: string, status: string) => {
        const result = await bodyOf(await (await roads[road]())({ assigneeAgentId, status,
          ...(status === "blocked" ? { unblockDescriptor: { owner: { agentId: ordinaryAgentH }, action: "Wait for my word" } } : {}) }));
        const id = (result.newlyCreatedChildIssueIds as string[] | undefined)?.[1] ?? result.id as string;
        expect(id, JSON.stringify(result)).toEqual(expect.any(String));
        return id;
      };
      const waiting = await make(mainAgentM, "blocked");
      const others = [[mainAgentM, "todo"], [ownerAgentK, "blocked"], [ownerAgentK, "todo"]] as const;
      // Wakes are written after the answer; the later ones show that they have arrived.
      for (const [agentId, status] of others) {
        const id = await make(agentId, status);
        await expect.poll(() => wakesFor(id), { timeout: 10_000, message: `${agentId} ${status}` })
          .toEqual([{ agentId, status: expect.any(String), reason: "issue_assigned" }]);
      }
      expect(await wakesFor(waiting)).toEqual([]);
      const saved = await observed(await callH("GET", `/issues/${waiting}`), 200);
      expect(saved).toMatchObject({ status: "blocked", assigneeAgentId: mainAgentM, unblockDescriptor: { action: "Wait for my word" } });
      await observed(await humanCall(personP, "PATCH", `/issues/${waiting}`, { status: "todo" }), 200);
      await expect.poll(() => wakesFor(waiting), { timeout: 10_000 }).toEqual([{ agentId: mainAgentM, status: "queued", reason: "issue_status_changed" }]);
    });

    async function member(name: string, role?: "owner") {
      const id = randomUUID(), now = new Date();
      await server.db.insert(authUsers).values({ id, name, email: `${id}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
      if (role) await server.db.insert(instanceUserRoles).values({ userId: id, role: "instance_admin" });
      await server.db.insert(companyMemberships).values({ companyId, principalType: "user", principalId: id, status: "active", membershipRole: role ?? "member" });
      return id;
    }

    /** An ordinary agent that this person made. */
    async function agentOf(createdByUserId: string) {
      const id = randomUUID();
      await server.db.insert(agents).values({ id, companyId, name: `Agent ${id}`, createdByUserId, status: "idle", adapterType: "paperclip_runner",
        adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false } } });
      await server.db.insert(companyMemberships).values({ companyId, principalType: "agent", principalId: id, status: "active", membershipRole: "member" });
      return id;
    }

    it.each(["the person", "an admin", "an invite"])("gives a person a main agent whose tasks keep their model and reasoning level: %s", async who => {
      const all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
      const admin = await member("Admin", "owner"), person = who === "an invite" ? randomUUID() : await member("New owner");
      const chosenAgent = await agentOf(who === "the person" ? person : admin), other = await agentOf(admin);
      const open = await task(personQ, chosenAgent), closed = await task(personP, chosenAgent, "done"), elsewhere = await task(personP, other);
      for (const { id } of [open, closed, elsewhere]) await observed(await callH("PATCH", `/issues/${id}`, all), 200);
      if (who === "the person") {
        await observed(await humanCall(person, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId: chosenAgent }), 200);
      } else if (who === "an admin") {
        await observed(await humanCall(admin, "PUT", `/companies/${companyId}/primary-agents/${person}`, { primaryAgentId: chosenAgent }), 200);
      } else {
        const now = new Date();
        await server.db.insert(authUsers).values({ id: person, name: "Invited", email: `${person}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now });
        const invite = await observed(await humanCall(admin, "POST", `/companies/${companyId}/invites`,
          { allowedJoinTypes: "human", humanRole: "operator", primaryAgentId: chosenAgent }), 201);
        const joined = await observed(await humanCall(person, "POST", `/invites/${invite.token}/accept`,
          { requestType: "human", confirmPrimaryAgentId: chosenAgent }), 202);
        expect(joined.primaryAgent).toMatchObject({ bound: true, agentId: chosenAgent });
      }
      for (const { id } of [open, closed]) await expectEarlierSettingsOff(id, chosenAgent);
      expect(await savedSettings(elsewhere.id)).toEqual(all.assigneeAdapterOverrides);
      // The line stands on the task for everyone who reads it, and names nobody who chose.
      const lines = await server.db.select().from(activityLog).where(and(eq(activityLog.entityId, open.id), eq(activityLog.action, "issue.earlier_settings_removed")));
      expect(lines).toMatchObject([{ actorType: "system" }]);
      expect(JSON.stringify(lines)).not.toContain(person);
    });

    /** A person's saved draft of an agent, and the request that finishes the hire. */
    async function draftOf(person: string) {
      await server.db.insert(principalPermissionGrants).values({ companyId, principalType: "user", principalId: person, permissionKey: "agents:create" });
      const id = randomUUID(), agent = { name: `Draft ${id}`, adapterType: "paperclip_runner", adapterConfig: { provider: "codex", ...chosen } };
      await observed(await humanCall(person, "POST", `/companies/${companyId}/agents`, { ...agent, setupId: id }), 201);
      return { id, finish: () => humanCall(person, "POST", `/companies/${companyId}/agent-hires`, { ...agent, setupAgentId: id }) };
    }
    const mainAgentOf = async (person: string) =>
      (await observed(await humanCall(person, "GET", `/companies/${companyId}/primary-agent/me`), 200)).primaryAgentId;

    it.each(["their first agent", "one more agent"])("decides on the settings of a draft's tasks when a person finishes its hire: %s", async which => {
      const all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
      const person = await member("New owner"), earlier = which === "one more agent" ? await agentOf(person) : null;
      if (earlier) await observed(await humanCall(person, "PUT", `/companies/${companyId}/primary-agent/me`, { primaryAgentId: earlier }), 200);
      const draft = await draftOf(person);
      const open = await task(personP), closed = await task(personP);
      await observed(await humanCall(personP, "PATCH", `/issues/${open.id}`, { assigneeAgentId: draft.id, ...all }), 200);
      await observed(await callH("PATCH", `/issues/${closed.id}`, all), 200);
      await observed(await humanCall(personP, "POST", `/issues/${closed.id}/assign`, { assigneeAgentId: draft.id }), 200);
      await observed(await humanCall(personP, "PATCH", `/issues/${closed.id}`, { status: "done" }), 200);
      await observed(await draft.finish(), 201);
      expect(await mainAgentOf(person)).toBe(earlier ?? draft.id);
      for (const { id } of [open, closed]) {
        expect(await observed(await callH("GET", `/issues/${id}`), 200)).toMatchObject({ assigneeAgentId: draft.id, status: id === open.id ? "todo" : "done" });
        if (!earlier) await expectEarlierSettingsOff(id, draft.id);
        else {
          expect(await savedSettings(id)).toEqual(all.assigneeAdapterOverrides);
          expect(await server.db.select().from(activityLog).where(and(eq(activityLog.entityId, id), eq(activityLog.action, "issue.earlier_settings_removed")))).toEqual([]);
        }
      }
    });

    it("finishes the hire of a draft while a write holds its task and then takes the agent", async () => {
      const person = await member("New owner"), draft = await draftOf(person), existing = await task(personP, draft.id);
      await observed(await callH("PATCH", `/issues/${existing.id}`, settings({ ...chosen, ...extra }, { useProjectWorkspace: true })), 200);
      let hired = false, hiring: Promise<Response> | undefined;
      await server.db.transaction(async (tx) => {
        const [session] = await tx.execute(sql`select pg_backend_pid() as pid`);
        await tx.update(issues).set({ title: "Edited" }).where(eq(issues.id, existing.id));
        hiring = draft.finish().finally(() => { hired = true; });
        await waitForBlocker(server.db, Number(session!.pid), 0, () => hired);
        await tx.select({ id: agents.id }).from(agents).where(eq(agents.id, draft.id)).for("key share");
      }).finally(() => hiring);
      await observed(await hiring!, 201);
      expect(await mainAgentOf(person)).toBe(draft.id);
      expect(await observed(await callH("GET", `/issues/${existing.id}`), 200)).toMatchObject({ title: "Edited", assigneeAgentId: draft.id });
      await expectEarlierSettingsOff(existing.id, draft.id);
    });

    it.each(["a move", "a choice of a main agent"])("keeps what comes off a task readable in its activity: %s", async how => {
      const secret = { type: "secret_ref", secretId: randomUUID(), version: "latest" };
      const env = { SAMPLE: "1", SAMPLE_API_KEY: { type: "plain", value: "typed-in-sample" }, SAMPLE_TOKEN: secret };
      const others = { command: "sample", args: ["--sample", "two words"], env };
      const admin = await member("Admin", "owner"), person = await member("New owner"), agentId = await agentOf(admin);
      const existing = await task(personP, how === "a move" ? ordinaryAgentH : agentId), path = `/issues/${existing.id}`;
      await observed(await callH("PATCH", path, settings({ ...chosen, ...others }, { useProjectWorkspace: true })), 200);
      if (how === "a move") await observed(await humanCall(personQ, "PATCH", path, { assigneeAgentId: mainAgentM }), 200);
      else await observed(await humanCall(admin, "PUT", `/companies/${companyId}/primary-agents/${person}`, { primaryAgentId: agentId }), 200);
      expect(await savedSettings(existing.id)).toEqual({ adapterConfig: chosen });
      for (const read of [() => humanCall(personP, "GET", `${path}/activity`), () => callH("GET", `${path}/activity`)]) {
        const lines = ((await observed(await read(), 200)) as unknown as Array<{ action: string; details: Record<string, unknown> }>)
          .filter((line) => line.action === "issue.earlier_settings_removed");
        expect(lines).toHaveLength(1);
        expect(lines[0]!.details).toMatchObject({ fields: ["adapterConfig.args", "adapterConfig.command", "adapterConfig.env", "useProjectWorkspace"] });
        // The log masks a typed-in value under a key's name; a reference to a stored secret shows none.
        expect(lines[0]!.details.settings).toEqual({ useProjectWorkspace: true,
          adapterConfig: { ...others, env: { ...env, SAMPLE_API_KEY: { type: "plain", value: "***REDACTED***" } } } });
        expect(JSON.stringify(lines)).not.toContain("typed-in-sample");
      }
    });

    it("leaves the owner's settings alone when the same main agent is chosen again", async () => {
      const admin = await member("Admin", "owner"), agentId = await agentOf(admin);
      const choose = () => humanCall(admin, "PUT", `/companies/${companyId}/primary-agents/${personP}`, { primaryAgentId: agentId });
      const [before] = await server.db.select().from(userCompanyPreferences).where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, personP)));
      try {
        await observed(await choose(), 200);
        const held = await task(personP, agentId), all = settings({ ...chosen, ...extra });
        await observed(await humanCall(personP, "PATCH", `/issues/${held.id}`, all), 200);
        await observed(await choose(), 200);
        expect(await savedSettings(held.id)).toEqual(all.assigneeAdapterOverrides);
      } finally {
        await server.db.update(userCompanyPreferences).set({ primaryAgentId: before?.primaryAgentId ?? null })
          .where(and(eq(userCompanyPreferences.companyId, companyId), eq(userCompanyPreferences.userId, personP)));
      }
    });

    /** The main agent of a member who is not active now. */
    async function mainAgentOfInactive(status: string) {
      const person = await member("Away"), agentId = await agentOf(person);
      await server.db.insert(userCompanyPreferences).values({ companyId, userId: person, primaryAgentId: agentId, primaryAgentInitialized: true });
      await server.db.update(companyMemberships).set({ status })
        .where(and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, person)));
      return agentId;
    }

    /** A request in a run of its own. */
    async function callInRun(agentId: string, person: string | null, path: string, body: object) {
      const id = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id, companyId, agentId, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "timer", contextSnapshot: {} });
      return agentCall(agentId, companyId, person, "PATCH", path, body, id);
    }

    it.each(["suspended", "pending"])("starts the main agent of a member who is not active without the settings of an earlier agent: %s", async status => {
      const main = await mainAgentOfInactive(status), existing = await task(personP, ordinaryAgentH), path = `/issues/${existing.id}`;
      await observed(await callH("PATCH", path, settings({ ...chosen, ...extra }, { useProjectWorkspace: true })), 200);
      // Only a main agent may still give this agent a task.
      await observed(await callInRun(mainAgentM, personQ, path, { assigneeAgentId: main }), 200);
      await expectEarlierSettingsOff(existing.id, main);
    });

    it.each(["suspended", "pending"])("keeps other run settings with a member who is not active, in a run without a person: %s", async status => {
      const existing = await task(null, await mainAgentOfInactive(status)), path = `/issues/${existing.id}`;
      const before = await state();
      const refused = await observed(await callInRun(unattended, null, path, settings({ ...chosen, ...extra })), 403);
      for (const name of Object.keys(extra)) expect(refused.error).toContain(`adapterConfig.${name}`);
      expect((await state()).tasks).toEqual(before.tasks);
      await observed(await callInRun(unattended, null, path, settings(chosen)), 200);
      expect(await savedSettings(existing.id)).toEqual({ adapterConfig: chosen });
    });

    it("wakes nobody when a main agent hands a blocked task to a suspended member's main agent", async () => {
      const main = await mainAgentOfInactive("suspended");
      const blocked = await task(personP, ordinaryAgentH), open = await task(personP, ordinaryAgentH);
      await observed(await humanCall(personP, "PATCH", `/issues/${blocked.id}`,
        { status: "blocked", unblockDescriptor: { owner: "board", action: "Wait for my word" } }), 200);
      const before = await wakesFor(blocked.id);
      expect(await observed(await callInRun(mainAgentM, personQ, `/issues/${blocked.id}`, { assigneeAgentId: main }), 200))
        .toMatchObject({ status: "blocked", assigneeAgentId: main });
      // Wakes are written after the answer; a later one shows that they have arrived.
      await observed(await callInRun(mainAgentM, personQ, `/issues/${open.id}`, { assigneeAgentId: main }), 200);
      await expect.poll(async () => (await wakesFor(open.id)).filter((row) => row.agentId === main).length, { timeout: 10_000 }).toBe(1);
      expect(await wakesFor(blocked.id)).toEqual(before);
    });

    /** An admin's request that makes the agent this new member's main agent. */
    async function choice() {
      const admin = await member("Admin", "owner"), person = await member("New owner"), agentId = await agentOf(admin);
      await server.db.insert(userCompanyPreferences).values({ companyId, userId: person });
      await server.humanSession(admin);
      return { person, agentId, choose: () => humanCall(admin, "PUT", `/companies/${companyId}/primary-agents/${person}`, { primaryAgentId: agentId }) };
    }

    it.each(["a move", "a move with settings", "an edit", "a new task", "a child", "a plan's second task"] as const)(
      "decides on settings after a choice of a main agent that is being saved: %s", async which => {
        const { person, agentId, choose } = await choice();
        const existing = await task(personP, which === "an edit" ? agentId : ordinaryAgentH);
        const path = `/issues/${existing.id}`, all = settings({ ...chosen, ...extra }, { useProjectWorkspace: true });
        if (which === "a move") await observed(await callH("PATCH", path, all), 200);
        const send = which === "a move" ? () => humanCall(personP, "PATCH", path, { assigneeAgentId: agentId })
          : which === "a move with settings" ? () => humanCall(personP, "PATCH", path, { assigneeAgentId: agentId, ...all })
          : which === "an edit" ? () => humanCall(personP, "PATCH", path, all)
          : await roads[which]().then((road) => () => road({ assigneeAgentId: agentId, ...all }));
        // The choice holds the agent and waits for the person's own row.
        const gate = await hold(server.db, sql`select user_id from user_company_preferences where company_id = ${companyId} and user_id = ${person} for update`);
        let chosenAlready = false, answered = false;
        const choosing = choose().finally(() => { chosenAlready = true; });
        let sending: Promise<Response> | undefined;
        try {
          const chooser = await waitForBlocker(server.db, gate.pid, 0, () => chosenAlready);
          sending = send().finally(() => { answered = true; });
          await waitForBlocker(server.db, chooser, 0, () => answered);
        } finally {
          await gate.release();
        }
        await observed(await choosing, 200);
        const response = await sending!;
        expect(response.status, await response.clone().text()).toBe(which === "a move" ? 200 : 403);
        if (which === "a move") await expectEarlierSettingsOff(existing.id, agentId);
        const held = await server.db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.assigneeAgentId, agentId)));
        for (const row of held) expect(row.assigneeAdapterOverrides).toEqual(which === "a move" ? { adapterConfig: chosen } : null);
      });

    it("waits with the choice of a main agent for an edit of its task that is being saved", async () => {
      const { agentId, choose } = await choice();
      const existing = await task(personP, agentId);
      const [label] = await server.db.insert(labels).values({ companyId, name: `Label ${randomUUID()}`, color: "#123456" }).returning();
      // The edit has saved the settings, holds them uncommitted and waits for its label.
      const gate = await hold(server.db, sql`select id from labels where id = ${label!.id} for update`);
      let edited = false, chosenAlready = false;
      const editing = callH("PATCH", `/issues/${existing.id}`, { labelIds: [label!.id], ...settings({ ...chosen, ...extra }, { useProjectWorkspace: true }) })
        .finally(() => { edited = true; });
      let choosing: Promise<Response> | undefined;
      try {
        const editor = await waitForBlocker(server.db, gate.pid, 0, () => edited);
        choosing = choose().finally(() => { chosenAlready = true; });
        await waitForBlocker(server.db, editor, 0, () => chosenAlready);
      } finally {
        await gate.release();
      }
      await observed(await editing, 200);
      await observed(await choosing!, 200);
      await expectEarlierSettingsOff(existing.id, agentId);
    });
  });

  it.each(["suspended", "pending"])("hands work over only to an active member's main agent: %s", async status => {
    const owner = and(eq(companyMemberships.companyId, companyId), eq(companyMemberships.principalId, personQ));
    const existing = await task(personP);
    await server.db.update(companyMemberships).set({ status }).where(owner);
    const before = await state();
    try {
      await observed(await callH("POST", `/companies/${companyId}/issues`, { title: "New work", status: "todo", assigneeAgentId: mainAgentM }), 403);
      await observed(await callH("PATCH", `/issues/${existing.id}`, { assigneeAgentId: mainAgentM }), 403);
      expect(await state()).toEqual(before);
    } finally {
      await server.db.update(companyMemberships).set({ status: "active" }).where(owner);
    }
  });
});
