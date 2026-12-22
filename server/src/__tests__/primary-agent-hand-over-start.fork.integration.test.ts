// test-budget:allow-standalone-db: a task given to another person's main agent starts at once, for the person who asked.
import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, beforeEach, describe, expect, it } from "vitest";
import {
  activityLog, agentWakeupRequests, agents, authUsers, companies, companyMemberships, documentRevisions, documents, heartbeatRuns,
  issueDocuments, issueThreadInteractions, issues, principalPermissionGrants, projects, userCompanyPreferences,
} from "@paperclipai/db";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { recoveryPostgresSupport } from "./helpers/recovery-postgres.js";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";

type Agent = { id: string; person: string; run: string };

describe.skipIf(!recoveryPostgresSupport.supported)("a task given to another person's main agent", () => {
  const companyId = randomUUID();
  // asker is a member; asker2 is an owner; boss is an owner whose main agent receives the work; third is a bystander.
  const asker = randomUUID(), asker2 = randomUUID(), boss = randomUUID(), third = randomUUID();
  const worker: Agent = { id: randomUUID(), person: asker, run: randomUUID() };
  const worker2: Agent = { id: randomUUID(), person: asker2, run: randomUUID() };
  const bossWorker: Agent = { id: randomUUID(), person: boss, run: randomUUID() };
  const main = randomUUID();
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  const previous = Object.fromEntries(["PAPERCLIP_AGENT_JWT_SECRET", "PAPERCLIP_ISSUE_PRIVACY_MODE", "PAPERCLIP_CROSS_PROCESS_WORK"]
    .map(key => [key, process.env[key]]));

  beforeAll(async () => {
    process.env.PAPERCLIP_AGENT_JWT_SECRET = randomUUID();
    process.env.PAPERCLIP_ISSUE_PRIVACY_MODE = "enforce";
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true"; // Wakes are admitted; no model runs here.
    server = await startRunnerApiTestServer({ humanSessions: true });
    const { db } = server;
    const now = new Date();
    const people = [asker, asker2, boss, third];
    await db.insert(companies).values({ id: companyId, name: "Harbour", issuePrefix: "HARB" });
    await db.insert(authUsers).values(people.map((id, index) => ({
      id, name: ["Ada", "Olga", "Bo", "Cy"][index]!, email: `${id}@example.invalid`, emailVerified: true, createdAt: now, updatedAt: now })));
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
    const id = await create(third, { visibility: "private" });
    const before = await saved(id);
    const inPerson = await call(asker, "PATCH", `/issues/${id}`, { assigneeAgentId: worker.id });
    expect(inPerson.status).toBeGreaterThanOrEqual(403);
    expect((await call(worker, "PATCH", `/issues/${id}`, { assigneeAgentId: main })).status).toBeGreaterThanOrEqual(403);
    expect(await saved(id)).toEqual(before);
    expect(await wakes(id)).toEqual([]);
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
