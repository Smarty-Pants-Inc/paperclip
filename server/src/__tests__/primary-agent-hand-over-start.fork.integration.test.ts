// test-budget:allow-standalone-db: a task given to another person's main agent starts at once, for the person who asked.
import { randomUUID } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, connectionGrantDelegations, connectionGrants, documentRevisions, documents, heartbeatRuns,
  issueDocuments, issueThreadInteractions, issues, principalPermissionGrants, projects, toolApplications,
  toolCatalogEntries, toolConnectionInstalls, toolConnections, toolProfileBindings, toolProfiles, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { createPostgresRunDispatchAdapter } from "../modules/run-dispatch/adapters/postgres.js";
import { getTaskDrainStatus } from "../services/heartbeat.js";
import { authorizeInstructionCommit } from "../services/agent-instruction-authorization.js";
import { initializeRunIdentity } from "../services/run-identity.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

type Agent = { id: string; person: string; run: string };

describe.skipIf(!recoveryPostgresSupport.supported)("a task given to another person's main agent", () => {
  const companyId = randomUUID();
  // asker is a member; asker2 is an owner; boss is an owner whose main agent receives the work.
  const asker = randomUUID(), asker2 = randomUUID(), boss = randomUUID();
  const worker: Agent = { id: randomUUID(), person: asker, run: randomUUID() };
  const worker2: Agent = { id: randomUUID(), person: asker2, run: randomUUID() };
  const bossWorker: Agent = { id: randomUUID(), person: boss, run: randomUUID() };
  const main = randomUUID();
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const previous = Object.fromEntries(["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_ISSUE_PRIVACY_MODE", "PAPERCLIP_CROSS_PROCESS_WORK",
    "PAPERCLIP_AUTH_RATE_LIMIT_ENABLED"]
    .map(key => [key, process.env[key]]));

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; // Wakes are admitted; no model runs here.
    process.env.PAPERCLIP_AUTH_RATE_LIMIT_ENABLED = "false"; // Several people sign in at once.
    server = await startRunnerApiTestServer({ humanSessions: true });
    const { db } = server;
    const now = new Date();
    const people = [asker, asker2, boss];
    await db.insert(companies).values({ id: companyId, name: "Harbour", issuePrefix: "HARB" });
    await db.insert(authUsers).values(people.map((id, index) => ({
      id, name: ["Ada", "Olga", "Bo"][index]!, email: `${id}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now })));
    await db.insert(agents).values([worker, worker2, bossWorker, { id: main, person: boss }].map(({ id, person }) => ({
      id, companyId, name: `Agent ${id.slice(0, 6)}`, createdByUserId: person, adapterType: "paperclip_runner", status: "idle",
      adapterConfig: { provider: "codex" }, runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })));
    const principals = [
      ...people.map(principalId => ({ companyId, principalId, principalType: "user",
        membershipRole: principalId === asker2 || principalId === boss ? "owner" : "member" })),
      ...[worker.id, worker2.id, bossWorker.id, main].map(principalId => ({ companyId, principalId, principalType: "agent", membershipRole: "member" })),
    ];
    await db.insert(companyMemberships).values(principals.map(row => ({ ...row, status: "active" })));
    await db.insert(principalPermissionGrants).values(principals.flatMap(({ principalId, principalType }) =>
      ["tasks:assign", "agents:configure"].map(permissionKey => ({ companyId, principalId, principalType, permissionKey }))));
    await db.insert(userCompanyPreferences).values({ companyId, userId: boss, primaryAgentId: main, primaryAgentInitialized: true });
    for (const agent of [worker, worker2, bossWorker]) await db.insert(heartbeatRuns).values({ id: agent.run, companyId, agentId: agent.id,
      status: "running", responsibleUserId: agent.person, runtimeMode: "native", invocationSource: "manual", contextSnapshot: {} });
  }, 90_000);
  beforeEach(() => choose("start"));
  afterAll(async () => {
    await server?.close();
    for (const [key, value] of Object.entries(previous)) if (value === undefined) delete process.env[key]; else process.env[key] = value;
  });

  async function call(as: string | Agent, method: string, path: string, body?: object) {
    const headers = new Headers({ "Content-Type": "application/json", Origin: server.apiUrl });
    if (typeof as === "string") headers.set("Cookie", await server.humanSession(as));
    else {
      headers.set("Authorization", `Bearer ${createLocalAgentJwt(as.id, companyId, "paperclip_runner", as.run, as.person)}`);
      headers.set("X-Paperclip-Run-Id", as.run);
    }
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers, body: body && JSON.stringify(body) });
    const text = await response.text();
    return { status: response.status, text, body: text ? JSON.parse(text) : null };
  }
  async function choose(handover: string) {
    const result = await call(boss, "PUT", `/companies/${companyId}/primary-agent/me/handover`, { handover });
    expect(result.status, result.text).toBe(200);
  }
  const saved = async (id: string) => (await server.db.select().from(issues).where(eq(issues.id, id)))[0]!;
  const byTitle = async (title: string) => server.db.select().from(issues).where(and(eq(issues.companyId, companyId), eq(issues.title, title)));
  const wakes = (id: string) => server.db.select().from(agentWakeupRequests)
    .where(and(eq(agentWakeupRequests.agentId, main), sql`${agentWakeupRequests.payload}->>'issueId' = ${id}`));
  /** One wake, whose run belongs to the person; the task answers to them and names the hand-over; one activity record. */
  async function expectStarted(id: string, by: Agent) {
    await expect.poll(async () => (await wakes(id)).filter(wake => wake.runId).length, { timeout: 15_000 }).toBe(1);
    expect(await wakes(id)).toHaveLength(1);
    const [run] = await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, (await wakes(id))[0]!.runId!));
    expect(run).toMatchObject({ agentId: main, responsibleUserId: by.person });
    const task = await saved(id);
    expect(task).toMatchObject({ assigneeAgentId: main, responsibleUserId: by.person,
      handedOverByAgentId: by.id, handedOverByUserId: by.person, handedOverAt: expect.any(Date) });
    expect(task.status).not.toBe("backlog");
    expect(task.kvLabels ?? {}).not.toHaveProperty("primary-agent-handover");
    // What a reader of the task page and its activity gets.
    const page = await call(by.person, "GET", `/issues/${id}`);
    expect(page.body).toMatchObject({ handedOverByAgentId: by.id, handedOverByUserId: by.person, handedOverAt: task.handedOverAt!.toISOString() });
    const activity = await call(by.person, "GET", `/issues/${id}/activity`);
    expect(activity.body.filter((row: { action: string }) => row.action === "issue.handed_over")).toEqual([expect.objectContaining({
      actorType: "agent", actorId: by.id, details: expect.objectContaining({ assigneeAgentId: main, handedOverByUserId: by.person,
        handedOverAt: task.handedOverAt!.toISOString(), waiting: false }) })]);
    return run!;
  }
  async function expectWakeRun(id: string) {
    await expect.poll(async () => (await wakes(id)).filter(wake => wake.runId).length, { timeout: 15_000 }).toBe(1);
    return (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, (await wakes(id))[0]!.runId!)))[0]!;
  }
  async function create(as: string | Agent, fields: object = {}) {
    const result = await call(as, "POST", `/companies/${companyId}/issues`, { title: `Work ${randomUUID()}`, status: "todo", ...fields });
    expect(result.status, result.text).toBe(201);
    return result.body.id as string;
  }

  it("starts a new task at once, for the person who asked", async () => {
    await expectStarted(await create(worker, { assigneeAgentId: main }), worker);
  });
  it("starts a child task", async () => {
    const parent = await create(worker);
    const child = await call(worker, "POST", `/issues/${parent}/children`, { title: `Child ${randomUUID()}`, status: "todo", assigneeAgentId: main });
    expect(child.status, child.text).toBe(201);
    await expectStarted(child.body.id, worker);
  });
  it("starts a reassigned task", async () => {
    const id = await create(worker);
    const result = await call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main });
    expect(result.status, result.text).toBe(200);
    await expectStarted(id, worker);
  });
  it("starts a batch task", async () => {
    const title = `Batch ${randomUUID()}`;
    const result = await call(worker, "POST", `/companies/${companyId}/issues/batch`, { channel: "general", tasks: [{ key: "a", title, assigneeAgentId: main }] });
    expect(result.status, result.text).toBe(201);
    await expectStarted((await byTitle(title))[0]!.id, worker);
  });
  it("starts a channel post", async () => {
    const title = `Post ${randomUUID()}`;
    const result = await call(worker, "POST", `/companies/${companyId}/channels/posts`, { channel: "general", title, status: "todo", assigneeAgentId: main });
    expect(result.status, result.text).toBe(201);
    await expectStarted((await byTitle(title))[0]!.id, worker);
  });
  it.each([["assign", { assigneeAgentId: main }], ["handoff", { assignee: main }]] as const)("starts a task given by %s", async (verb, body) => {
    const id = await create(worker);
    const result = await call(worker, "POST", `/issues/${id}/${verb}`, body);
    expect(result.status, result.text).toBeLessThan(300);
    await expectStarted(id, worker);
  });
  it("starts a task from an accepted plan", async () => {
    const issueId = await create(worker);
    const documentId = randomUUID(), revisionId = randomUUID(), { db } = server;
    await db.insert(documents).values({ id: documentId, companyId, title: "Plan", format: "markdown", latestBody: "Deliver",
      latestRevisionId: revisionId, latestRevisionNumber: 1 });
    await db.insert(documentRevisions).values({ id: revisionId, companyId, documentId, revisionNumber: 1, title: "Plan", format: "markdown", body: "Deliver" });
    await db.insert(issueDocuments).values({ companyId, issueId, documentId, key: "plan" });
    await db.insert(issueThreadInteractions).values({ companyId, issueId, kind: "request_confirmation", status: "accepted",
      continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Approve?", target: { type: "issue_document", issueId, documentId,
        key: "plan", revisionId, revisionNumber: 1 } }, result: { version: 1, outcome: "accepted" }, resolvedAt: new Date(),
      createdByUserId: asker, resolvedByUserId: asker });
    const title = `Planned ${randomUUID()}`;
    const result = await call(worker, "POST", `/issues/${issueId}/accepted-plan-decompositions`, {
      acceptedPlanRevisionId: revisionId, children: [{ title, assigneeAgentId: main, status: "todo" }] });
    expect(result.status, result.text).toBe(200);
    await expectStarted((await byTitle(title))[0]!.id, worker);
  });

  it("makes a task that answered to the main agent's owner answer to the person who asked", async () => {
    const id = await create(boss, { assigneeAgentId: worker2.id });
    expect((await saved(id)).responsibleUserId).toBe(boss);
    const result = await call(worker2, "PATCH", `/issues/${id}`, { assigneeAgentId: main, status: "todo" });
    expect(result.status, result.text).toBe(200);
    await expectStarted(id, worker2);
  });
  it("refuses to give away somebody else's task that the person could not reassign themself", async () => {
    const id = await create(boss, { visibility: "private" });
    const before = await saved(id);
    const inPerson = await call(asker, "PATCH", `/issues/${id}`, { assigneeAgentId: worker.id });
    expect(inPerson.status).toBeGreaterThanOrEqual(403);
    expect((await call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main })).status).toBeGreaterThanOrEqual(403);
    expect(await saved(id)).toEqual(before);
    expect(await wakes(id)).toEqual([]);
  });
  it("does not go on as the owner after the hand-over: no saved identity, and no older run", async () => {
    // The owner's main agent worked on the task for the owner, then the owner gave it to somebody else's worker.
    const id = await create(boss, { assigneeAgentId: main });
    const old = await expectWakeRun(id);
    expect(old.responsibleUserId).toBe(boss);
    await initializeRunIdentity(server.db, { companyId, runId: old.id, issueId: id, responsibleUserId: boss, cause: "issue_assigned" });
    expect((await saved(id)).continuationIdentityContextId).not.toBeNull();
    expect((await call(boss, "PATCH", `/issues/${id}`, { assigneeAgentId: worker2.id })).status).toBe(200);
    const result = await call(worker2, "PATCH", `/issues/${id}`, { assigneeAgentId: main, status: "todo" });
    expect(result.status, result.text).toBe(200);
    expect(await saved(id)).toMatchObject({ responsibleUserId: asker2, continuationIdentityContextId: null, originIdentityContextId: null });
    // A retry saved before the hand-over still names the owner. Real dispatch refuses it.
    const retry = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: retry, companyId, agentId: main, issueId: id, status: "queued", responsibleUserId: boss,
      runtimeMode: "native", invocationSource: "automation", retryOfRunId: old.id, contextSnapshot: { issueId: id, taskId: id, retryOfRunId: old.id },
      createdAt: new Date(Date.now() - 60_000) });
    expect(await createPostgresRunDispatchAdapter(server.db).cancelStaleQueuedRun({ companyId, runId: retry, expectedStatus: "queued", now: new Date() }))
      .toMatchObject({ outcome: "cancelled", errorCode: "issue_handed_over" });
  });
  it("keeps the asking person for a retry", async () => {
    const id = await create(worker, { assigneeAgentId: main });
    const first = await expectStarted(id, worker);
    await initializeRunIdentity(server.db, { companyId, runId: first.id, issueId: id, responsibleUserId: first.responsibleUserId, cause: "issue_assigned" });
    const retry = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: retry, companyId, agentId: main, issueId: id, status: "queued", responsibleUserId: asker,
      runtimeMode: "native", invocationSource: "automation", retryOfRunId: first.id, contextSnapshot: { issueId: id, taskId: id, retryOfRunId: first.id } });
    expect((await initializeRunIdentity(server.db, { companyId, runId: retry, issueId: id, responsibleUserId: boss, cause: "retry" })).responsibleUserId).toBe(asker);
  });
  it("runs for the asking person when their agent comments", async () => {
    const id = await create(worker, { assigneeAgentId: main });
    const first = await expectStarted(id, worker);
    // The first run ends as a finished run does: run, wake and the task's lock.
    await server.db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() }).where(eq(heartbeatRuns.id, first.id));
    await server.db.update(agentWakeupRequests).set({ status: "completed", finishedAt: new Date() }).where(eq(agentWakeupRequests.runId, first.id));
    await server.db.update(issues).set({ executionRunId: null, checkoutRunId: null, executionLockedAt: null, status: "in_progress" }).where(eq(issues.id, id));
    const comment = await call(worker, "POST", `/issues/${id}/comments`, { body: "One more thing" });
    expect(comment.status, comment.text).toBe(201);
    await expect.poll(async () => (await wakes(id)).filter(wake => wake.runId && wake.runId !== first.id).length, { timeout: 15_000 }).toBe(1);
    const runId = (await wakes(id)).find(wake => wake.runId !== first.id)!.runId!;
    expect((await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId)))[0]).toMatchObject({ agentId: main, responsibleUserId: asker });
  });

  it("shows the main agent only what the asking person may see too", async () => {
    const hidden = await create(boss, { visibility: "private" });
    const projectId = randomUUID();
    await server.db.insert(projects).values({ id: projectId, companyId, name: "Private harbour", visibility: "private", createdByUserId: boss });
    const inRunOf = async (person: string) => {
      const run = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: run, companyId, agentId: main, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
      const actor = { id: main, person, run };
      const list = await call(actor, "GET", `/companies/${companyId}/issues`);
      return { task: (await call(actor, "GET", `/issues/${hidden}`)).status, project: (await call(actor, "GET", `/projects/${projectId}`)).status,
        listed: JSON.stringify(list.body).includes(hidden) };
    };
    const member = await inRunOf(asker);
    expect.soft(member.task).toBeGreaterThanOrEqual(403);
    expect.soft(member.project).toBeGreaterThanOrEqual(403);
    expect.soft(member.listed).toBe(false);
    expect.soft(await inRunOf(boss)).toEqual({ task: 200, project: 200, listed: true });
    expect.soft(await inRunOf(asker2)).toEqual({ task: 200, project: 200, listed: true });
  });
  it("does not change its own settings in a run that belongs to somebody else", async () => {
    const run = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: run, companyId, agentId: main, status: "running", responsibleUserId: asker,
      runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
    expect((await call({ id: main, person: asker, run }, "PATCH", `/agents/${main}`, { title: "Changed for Ada" })).status).toBe(403);
    for (const [method, path, body] of [["PATCH", `/agents/${main}`, { title: "x" }], ["POST", `/agents/${main}/pause`, {}],
      ["POST", `/agents/${main}/wakeup`, { source: "on_demand" }],
      ["POST", `/companies/${companyId}/routines`, { title: "Daily", assigneeAgentId: main, status: "paused" }]] as const) {
      expect.soft((await call(worker, method, path, body)).status, path).toBe(403);
    }
  });

  it("does not save changes to its own instructions in a run that belongs to somebody else", async () => {
    for (const [person, allowed] of [[asker, false], [asker2, false], [boss, true]] as const) {
      const run = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: run, companyId, agentId: main, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: {} });
      // The one check every writer of instructions and of the agent's own folder passes, the save after a run included.
      const save = authorizeInstructionCommit(server.db, { type: "agent", source: "agent_jwt", agentId: main, companyId, runId: run, onBehalfOfUserId: person },
        { companyId, id: main }).then(() => true, (error: { status?: number }) => { expect(error.status).toBe(403); return false; });
      expect.soft(await save, person === boss ? "its owner's run" : "somebody else's run").toBe(allowed);
    }
  });
  it("tells a refused person what they can do instead", async () => {
    const byHand = await call(asker, "POST", `/companies/${companyId}/issues`, { title: "By hand", status: "todo", assigneeAgentId: main });
    expect(byHand.status, byHand.text).toBe(403);
    expect(byHand.text).toContain("ask an agent that works for you to give it the task");
    const recurring = await call(asker, "POST", `/companies/${companyId}/routines`, { title: "Daily", assigneeAgentId: main, status: "paused" });
    expect(recurring.status, recurring.text).toBe(403);
    expect(recurring.text).toContain("give it a one-time task");
  });
  it("cannot use its owner's personal connection in a run that belongs to somebody else", async () => {
    const applicationId = randomUUID(), connectionId = randomUUID();
    await server.db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `app-${applicationId}`, name: "Notes", type: "mcp_http", status: "active" });
    await server.db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, uid: `notes/${connectionId}`, name: "Notes", transport: "mcp_remote",
      authKind: "none", credentialPolicy: "per_user", enabled: true, status: "active", healthStatus: "ok", createdByUserId: boss, transportConfig: { url: "http://127.0.0.1:1/mcp" } });
    const [grant] = await server.db.insert(connectionGrants).values({ companyId, connectionId, kind: "user", subjectUserId: boss, status: "active" }).returning();
    await server.db.insert(toolConnectionInstalls).values({ companyId, connectionId, targetType: "agent", targetId: main, createdByUserId: boss });
    await server.db.insert(connectionGrantDelegations).values({ companyId, grantId: grant!.id, agentId: main, createdByUserId: boss });
    await server.db.insert(toolCatalogEntries).values({ companyId, connectionId, toolName: "notes_read", name: "Read notes", versionHash: "v1", status: "active", entryKind: "tool" });
    const profileId = randomUUID();
    await server.db.insert(toolProfiles).values({ id: profileId, companyId, name: "Reads", profileKey: `reads-${profileId}`, defaultAction: "allow", status: "active" });
    await server.db.insert(toolProfileBindings).values({ companyId, profileId, targetType: "agent", targetId: main });
    const use = async (person: string) => {
      const run = randomUUID(), issueId = randomUUID();
      await server.db.insert(issues).values({ id: issueId, companyId, title: "Use notes", status: "in_progress", assigneeAgentId: main, responsibleUserId: person });
      await server.db.insert(heartbeatRuns).values({ id: run, companyId, agentId: main, issueId, status: "running", responsibleUserId: person,
        runtimeMode: "native", invocationSource: "assignment", contextSnapshot: { issueId } });
      const session = await call({ id: main, person, run }, "POST", "/tool-gateway/sessions", { runId: run, issueId });
      expect(session.status, session.text).toBe(201);
      const headers = { "Content-Type": "application/json", "x-paperclip-tool-gateway-token": session.body.token };
      const listed = await (await fetch(`${server.apiUrl}/api/tool-gateway/tools`, { headers })).text();
      const name = (JSON.parse(listed) as Array<{ name: string }>).find(tool => JSON.stringify(tool).includes("notes_read"))?.name;
      const used = await fetch(`${server.apiUrl}/api/tool-gateway/tools/call`, { method: "POST", headers, body: JSON.stringify({ tool: name ?? "notes_read", parameters: {} }) });
      return `${name ? "listed" : "not listed"} ${used.status} ${(await used.text()).slice(0, 300)}`;
    };
    // Neither a member's nor another owner's run may use it, although it is installed on the agent and delegated to it.
    expect.soft(await use(asker)).toContain("user_authorization_required");
    expect.soft(await use(asker2)).toContain("user_authorization_required");
    // Its owner's run gets past the grant. This made-up connection has no address, so the call ends there.
    expect.soft(await use(boss)).toContain("mcp_remote_url_missing");
  });

  it("refuses with the owner's name and writes nothing when the owner chose no", async () => {
    await choose("no");
    const title = `Refused ${randomUUID()}`;
    const result = await call(worker, "POST", `/companies/${companyId}/issues`, { title, status: "todo", assigneeAgentId: main });
    expect(result.status, result.text).toBe(403);
    expect(result.text).toContain("Bo's");
    expect(await byTitle(title)).toEqual([]);
    const id = await create(worker);
    const before = await saved(id);
    expect((await call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main })).status).toBe(403);
    expect(await saved(id)).toEqual(before);
    expect(await wakes(id)).toEqual([]);
  });
  it("leaves tasks alone when the choice changes, and records a waiting hand-over too", async () => {
    await choose("wait");
    const waiting = await create(worker, { assigneeAgentId: main });
    expect(await saved(waiting)).toMatchObject({ status: "backlog", kvLabels: { "primary-agent-handover": "waiting" },
      handedOverByAgentId: worker.id, handedOverByUserId: asker });
    await choose("start");
    const running = await create(worker, { assigneeAgentId: main });
    await expectStarted(running, worker);
    const [before, runningBefore] = [await saved(waiting), await saved(running)];
    await choose("no");
    expect(await saved(waiting)).toEqual(before);
    expect(await saved(running)).toEqual(runningBefore);
    expect(await wakes(waiting)).toEqual([]);
  });
  it("lets only the person set the choice; an instance admin reads it", async () => {
    const path = `/companies/${companyId}/primary-agent/me/handover`;
    expect((await call(worker, "PUT", path, { handover: "no" })).status).toBe(403);
    expect((await call(asker, "GET", `/companies/${companyId}/primary-agents/${boss}/handover`)).status).toBe(403);
    expect((await call(boss, "PUT", path, { handover: "maybe" })).status).toBe(400);
  });

  it("lets the owner, and nobody else, stop the run", async () => {
    const id = await create(worker, { assigneeAgentId: main });
    const run = await expectStarted(id, worker);
    expect((await call(asker, "POST", `/heartbeat-runs/${run.id}/cancel`, {})).status).toBe(403);
    const stopped = await call(boss, "POST", `/heartbeat-runs/${run.id}/cancel`, {});
    expect(stopped.status, stopped.text).toBeLessThan(300);
    await expect.poll(async () => (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id)))[0]!.status, { timeout: 15_000 }).toBe("cancelled");
    // The stop holds against the asking person's agent.
    await call(worker, "POST", `/issues/${id}/comments`, { body: "Please go on" });
    await expect.poll(() => getTaskDrainStatus().pendingWakes, { timeout: 15_000 }).toBe(0);
    const live = (await server.db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.agentId, main), inArray(heartbeatRuns.status, ["queued", "running"]))))
      .filter(row => (row.contextSnapshot as { issueId?: string } | null)?.issueId === id);
    expect(live).toEqual([]);
  });
  it("lets the main agent, acting for its owner, end the work by taking the task off itself", async () => {
    const id = await create(worker, { assigneeAgentId: main });
    const started = await expectStarted(id, worker);
    const run = randomUUID();
    await server.db.insert(heartbeatRuns).values({ id: run, companyId, agentId: main, status: "running", responsibleUserId: boss,
      runtimeMode: "native", invocationSource: "manual", contextSnapshot: {} });
    const off = await call({ id: main, person: boss, run }, "PATCH", `/issues/${id}`, { assigneeAgentId: null });
    expect(off.status, off.text).toBe(200);
    expect((await saved(id)).assigneeAgentId).toBeNull();
    await expect.poll(async () => (await server.db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, started.id)))[0]!.status, { timeout: 15_000 }).toBe("cancelled");
  });
  it.each(["start", "wait", "no"])("never runs as the owner when a closed task is given and then reopened (%s)", async choice => {
    const id = await create(boss);
    const completedAt = new Date("2025-01-02T00:00:00Z");
    await server.db.update(issues).set({ status: "done", completedAt }).where(eq(issues.id, id));
    await choose(choice);
    const given = await call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main });
    if (choice === "no") {
      expect(given.status, given.text).toBe(403);
      expect(await saved(id)).toMatchObject({ assigneeAgentId: null, responsibleUserId: boss, status: "done" });
      return;
    }
    expect(given.status, given.text).toBe(200);
    // Still closed, as it was: giving it does not reopen it.
    expect(await saved(id)).toMatchObject({ assigneeAgentId: main, responsibleUserId: asker, status: "done", completedAt });
    expect(await wakes(id)).toEqual([]);
    expect((await call(worker, "PATCH", `/issues/${id}`, { status: "todo" })).status).toBe(200);
    expect((await expectWakeRun(id)).responsibleUserId).toBe(asker);
  });
  it("lets the owner take the task off the main agent", async () => {
    const id = await create(worker, { assigneeAgentId: main });
    await expectStarted(id, worker);
    const off = await call(boss, "PATCH", `/issues/${id}`, { assigneeAgentId: null });
    expect(off.status, off.text).toBe(200);
    expect(await saved(id)).toMatchObject({ assigneeAgentId: null, handedOverAt: null, handedOverByAgentId: null });
    // The history of the hand-over stays.
    expect(await server.db.select().from(activityLog).where(and(eq(activityLog.entityId, id), eq(activityLog.action, "issue.handed_over")))).toHaveLength(1);
  });

  it("gives a task handed over by two people at once to one of them, whole", async () => {
    const id = await create(asker2);
    const results = await Promise.all([worker, worker2].map(by => call(by, "PATCH", `/issues/${id}`, { assigneeAgentId: main })));
    expect(results.some(result => result.status === 200), results.map(r => r.text).join()).toBe(true);
    const task = await saved(id);
    expect(task.handedOverByUserId).toBe(task.responsibleUserId);
    expect(task.handedOverByAgentId).toBe(task.responsibleUserId === asker ? worker.id : worker2.id);
    await expect.poll(async () => (await wakes(id)).length, { timeout: 15_000 }).toBeGreaterThan(0);
  });
  it("applies the choice from before or after a change made at the same moment, never a mix", async () => {
    for (let round = 0; round < 5; round++) {
      await choose("start");
      const id = await create(worker);
      const [result] = await Promise.all([call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main }), choose("wait")]);
      const task = await saved(id);
      if (result.status !== 200) expect(task.assigneeAgentId).toBeNull();
      else if (task.kvLabels?.["primary-agent-handover"]) expect(task.status).toBe("backlog");
      else expect(task).toMatchObject({ status: "todo", responsibleUserId: asker });
    }
  });
});
