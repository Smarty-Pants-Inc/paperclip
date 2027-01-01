import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { eq } from "drizzle-orm";
import { authUsers, heartbeatRuns, issues } from "@paperclipai/db";
import { startRunnerApiTestServer } from "./helpers/runner-api-server.js";
import { accessService } from "../services/access.js";

// The company activity feed looks up each entry's task and shows the entry only to a reader of that task. Every step goes
// through the assembled server, with real sessions, agent keys, routes and PostgreSQL.
describe("task entries in the company activity feed", () => {
  let server: Awaited<ReturnType<typeof startRunnerApiTestServer>>;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_AUTH_RATE_LIMIT_ENABLED", "false");
    server = await startRunnerApiTestServer({ authPublicBaseUrl: "https://paperclip.fixture.invalid", humanSessions: true });
  }, 90_000);
  afterAll(async () => { await server?.close(); vi.unstubAllEnvs(); });

  async function member(companyId: string, role: "owner" | "viewer", id = randomUUID()) {
    await server.db.insert(authUsers).values({ id, name: `Fixture ${role}`, email: `${id}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const access = accessService(server.db);
    await access.ensureMembership(companyId, "user", id, role, "active");
    await access.ensureRoleDefaultGrants(companyId, id, role, id);
    return { cookie: await server.humanSession(id), origin: server.apiUrl };
  }

  async function call(headers: Record<string, string>, method: string, path: string, body?: unknown) {
    const response = await fetch(`${server.apiUrl}/api${path}`, { method, headers: { "content-type": "application/json", ...headers },
      body: body === undefined ? undefined : JSON.stringify(body) });
    const text = await response.text();
    expect(response.ok, `${method} ${path} ${response.status} ${text}`).toBe(true);
    return JSON.parse(text);
  }

  it("shows a task's entries to its readers only, newest first, whatever the filter and page size", async () => {
    const { companyId } = await server.fixture();
    const owner = await member(companyId, "owner");
    const viewer = await member(companyId, "viewer");
    const newAgent = async (name: string) => {
      const agent = await call(owner, "POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
      const key = await call(owner, "POST", `/agents/${agent.id}/keys`, { name: "feed" });
      return { id: agent.id as string, headers: { authorization: `Bearer ${key.token}` } };
    };
    const assignee = await newAgent("Assignee");
    const other = await newAgent("Other");
    const newTask = (title: string, extra: Record<string, unknown> = {}) =>
      call(owner, "POST", `/companies/${companyId}/issues`, { title, status: "backlog", ...extra }) as Promise<{ id: string }>;
    const open = await newTask("Open task");
    const closed = await newTask("Closed task", { visibility: "private", assigneeAgentId: assignee.id });
    const hidden = await newTask("Hidden task");
    await call(owner, "PATCH", `/issues/${hidden.id}`, { hiddenAt: new Date().toISOString() });
    const missing = randomUUID();
    for (const entityId of [open.id, closed.id, hidden.id, missing, "not-an-id", open.id]) {
      await call(owner, "POST", `/companies/${companyId}/activity`, { actorId: "person", action: "note.kept", entityType: "issue", entityId });
    }

    const notes = async (headers: Record<string, string>, query: string) => {
      const rows = await call(headers, "GET", `/companies/${companyId}/activity?${query}`) as Array<{ action: string; entityId: string; createdAt: string }>;
      const times = rows.map((row) => Date.parse(row.createdAt));
      expect(times).toEqual([...times].sort((a, b) => b - a));
      return rows.filter((row) => row.action === "note.kept").map((row) => row.entityId);
    };
    for (const query of ["", "limit=500", "entityType=issue", "entityType=issue&limit=500"]) {
      expect(await notes(owner, query), `owner ${query}`).toEqual([open.id, closed.id, open.id]);
      expect(await notes(assignee.headers, query), `assignee ${query}`).toEqual([open.id, closed.id, open.id]);
      expect(await notes(viewer, query), `viewer ${query}`).toEqual([open.id, open.id]);
      expect(await notes(other.headers, query), `other agent ${query}`).toEqual([open.id, open.id]);
    }
    expect(await notes(other.headers, `entityType=issue&entityId=${closed.id}`)).toEqual([]);
    expect(await notes(assignee.headers, `entityType=issue&entityId=${closed.id}`)).toEqual([closed.id]);
    // A page smaller than the log is filled with what the reader may see, not cut by what it may not: the newest note is
    // on the closed task, and three more that this agent cannot see lie between its two.
    await call(owner, "POST", `/companies/${companyId}/activity`, { actorId: "person", action: "note.kept", entityType: "issue", entityId: closed.id });
    expect(await notes(other.headers, "entityType=issue&limit=2")).toEqual([open.id, open.id]);
  }, 90_000);

  it("keeps entries but shows the tasks they name only to readers, including in both audit scopes", async () => {
    const { companyId, foreignCompanyId, projectId: project, agentId: grantee } = await server.fixture();
    const base = `/companies/${companyId}`;
    const ownerId = randomUUID(), adminId = randomUUID(), viewerId = randomUUID();
    const owner = await member(companyId, "owner", ownerId);
    const viewer = await member(companyId, "viewer", viewerId);
    const admin = await member(companyId, "viewer", adminId);
    const access = accessService(server.db);
    await access.promoteInstanceAdmin(adminId);
    for (const id of [viewerId, ownerId]) await access.setPrincipalPermission(companyId, "user", id, "audit:view_agent_actions", true, ownerId);
    const agent = async (name: string) => {
      const { id } = await call(owner, "POST", `${base}/agents`, { name, role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
      const { token } = await call(owner, "POST", `/agents/${id}/keys`, { name: "activity" });
      return { id: id as string, headers: { authorization: `Bearer ${token}` } };
    };
    const own = await agent("Assigned");
    const other = await agent("Other");
    const task = (title: string, visibility: string) => call(owner, "POST", `${base}/issues`, {
      title, status: "backlog", visibility, assigneeAgentId: own.id,
    }).then(({ id, identifier, title }) => ({ id: id as string, identifier: identifier as string, title: title as string }));
    const open = await task("Visible task", "open");
    const closed = await task("Restricted task", "private");
    const chat = await task("Personal thread", "private");
    await server.db.update(issues).set({ originKind: "automation_conversation", responsibleUserId: ownerId }).where(eq(issues.id, chat.id));
    const environmentId = randomUUID(), executionWorkspaceId = randomUUID();
    const post = (entityType: string, entityId: string, action: string, details: Record<string, unknown>) =>
      call(owner, "POST", `${base}/activity`, { agentId: own.id, actorId: own.id, actorType: "agent", entityType, entityId, action, details });

    const references: Array<{ id: string; lease: string; grant: string; routine: string; runId: string }> = [];
    for (const { id } of [chat, closed]) {
      const runId = randomUUID();
      await server.db.insert(heartbeatRuns).values({ id: runId, companyId, agentId: own.id, issueId: id, status: "running", invocationSource: "assignment" });
      const routine = await call(owner, "POST", `${base}/routines`, { title: "Recurring work", assigneeAgentId: own.id });
      await call({ ...own.headers, "x-paperclip-run-id": runId }, "PATCH", `/routines/${routine.id}`, {
        title: "Changed routine", baseRevisionId: routine.latestRevisionId,
      });
      const grant = await call(owner, "POST", `/issues/${id}/access-grants`, { subjectType: "agent", subjectId: grantee });
      await call(owner, "POST", `/issues/${id}/access-grants/${grant.id}/revoke`, {});
      const lease = randomUUID();
      for (const action of ["environment.lease_acquired", "environment.lease_released"]) {
        await post("environment_lease", lease, action, { issueId: id, environmentId, executionWorkspaceId });
      }
      references.push({ id, lease, grant: grant.id, routine: routine.id, runId });
    }
    const visibleLease = randomUUID();
    await post("environment_lease", visibleLease, "environment.lease_acquired", { issueId: open.id, environmentId });
    await post("project", project, "reference.saved", {
      issueId: closed.id, issueTitle: closed.title, issueIdentifier: closed.identifier, title: "Project title", agentId: own.id,
      linkedTaskIdentifiers: [open.identifier, chat.identifier], nested: { sourceIssueIdentifier: chat.identifier, sourceTitle: chat.title },
    });
    await post("project", project, "project.noted", { issueId: closed.id, title: "Project title", identifier: "project-key" });
    const missing = await task("Deleted task", "open");
    const foreign = randomUUID();
    await server.db.insert(issues).values({ id: foreign, companyId: foreignCompanyId, title: "Other company" });
    await post("issue", open.id, "relation.changed", {
      identifier: open.identifier, parentId: chat.id, blockedByIssueIds: [closed.id, open.id], blockedByIssues: [closed, open],
      _previous: { sourceIssueId: missing.id, sourceIdentifier: missing.identifier, sourceIssueTitle: missing.title, taskId: foreign },
    });
    await server.db.delete(issues).where(eq(issues.id, missing.id));
    type Row = { entityId: string; action: string; details: Record<string, unknown>; runId?: string };
    for (const [reader, headers, readsChat, readsTask, audit] of [
      ["member", viewer, false, false, true], ["other agent", other.headers, false, false, false],
      ["admin", admin, false, true, true], ["owner", owner, true, true, true], ["assigned", own.headers, true, true, false],
    ] as const) {
      for (const [item, allowed] of [[chat, readsChat], [closed, readsTask]] as const) {
        const response = await fetch(`${server.apiUrl}/api/issues/${item.id}`, { headers });
        expect(response.status, `${reader} opens ${item.title}`).toBe(allowed ? 200 : 404);
      }
      const check = (rows: Row[], scope: string) => {
        const find = (id: string, action: string) => rows.find(row => row.entityId === id && row.action === action);
        expect(find(visibleLease, "environment.lease_acquired")?.details).toMatchObject({ issueId: open.id, environmentId });
        expect.soft(find(project, "project.noted")?.details, reader).toEqual({
          title: "Project title", identifier: "project-key", ...(readsTask ? { issueId: closed.id } : {}),
        });
        expect.soft(find(project, "reference.saved")?.details, reader).toEqual({
          title: "Project title", agentId: own.id,
          linkedTaskIdentifiers: readsChat ? [open.identifier, chat.identifier] : [open.identifier],
          nested: readsChat ? { sourceIssueIdentifier: chat.identifier, sourceTitle: chat.title } : {},
          ...(readsTask ? { issueId: closed.id, issueTitle: closed.title, issueIdentifier: closed.identifier } : {}),
        });
        for (const ref of references) {
          const allowed = ref.id === chat.id ? readsChat : readsTask;
          const label = `${reader} ${scope} ${ref.id}`;
          for (const action of ["environment.lease_acquired", "environment.lease_released"]) {
            expect.soft(find(ref.lease, action)?.details, label).toEqual({ environmentId, executionWorkspaceId, ...(allowed ? { issueId: ref.id } : {}) });
          }
          if (scope !== "agents") for (const action of ["issue_access_grant.created", "issue_access_grant.revoked"]) {
            const row = find(ref.grant, action);
            expect(row?.details).toMatchObject({ subjectId: grantee });
            expect.soft(row?.details.issueId, label).toBe(allowed ? ref.id : undefined);
          }
          const change = rows.find(row => row.entityId === ref.routine && row.action === "routine.revision_created" && row.runId === ref.runId);
          expect(change?.details).toMatchObject({ routineTitle: "Changed routine" });
          expect.soft(change?.details.sourceIssueId, label).toBe(allowed ? ref.id : undefined);
        }
      };
      for (const path of [`${base}/activity`, `/issues/${open.id}/activity`]) {
        const rows: Row[] = await call(headers, "GET", path);
        if (path === `${base}/activity`) check(rows, "feed");
        expect.soft(rows.find(row => row.action === "relation.changed")?.details, reader).toEqual({
          identifier: open.identifier, ...(readsChat ? { parentId: chat.id } : {}), _previous: {},
          blockedByIssueIds: readsTask ? [closed.id, open.id] : [open.id], blockedByIssues: readsTask ? [closed, open] : [open],
        });
      }
      if (!audit) continue;
      for (const scope of ["agents", "all"]) {
        const path = `${server.apiUrl}/api${base}/audit/agent-actions`;
        check((await call(headers, "GET", `${base}/audit/agent-actions?actorScope=${scope}`)).items, scope);
        const csv = await fetch(`${path}.csv?actorScope=${scope}`, { headers });
        expect(csv.status).toBe(200);
        const content = await csv.text();
        expect(content).toContain(visibleLease);
        if (!readsChat) expect(content).not.toContain(chat.title);
        if (!readsTask) expect(content).not.toContain(closed.title);
      }
    }
  }, 90_000);

  it("removes a deleted requested parent from a depth adjustment but keeps the effective parent", async () => {
    const { companyId } = await server.fixture();
    const owner = await member(companyId, "owner");
    const viewer = await member(companyId, "viewer");
    const base = `/companies/${companyId}`;
    const agent = await call(owner, "POST", `${base}/agents`, {
      name: "Planner", role: "engineer", adapterType: "process", adapterConfig: { command: "true" },
    });
    const key = await call(owner, "POST", `/agents/${agent.id}/keys`, { name: "planning" });
    const root = await call(owner, "POST", `${base}/issues`, { title: "Root", status: "backlog" });
    const requested = await call(owner, "POST", `${base}/issues`, {
      title: "Requested parent", status: "backlog", parentId: root.id, assigneeAgentId: agent.id,
    });
    const child = await call({ authorization: `Bearer ${key.token}` }, "POST", `${base}/issues`, {
      title: "Adjusted task", status: "backlog", parentId: requested.id,
    });
    const effectiveParent = { id: root.id, identifier: root.identifier };
    const requestedParent = { id: requested.id, identifier: requested.identifier };
    const paths = [`${base}/activity?entityType=issue&entityId=${child.id}`, `/issues/${child.id}/activity`];
    const adjustment = async (path: string) => {
      const rows: Array<{ action: string; details: Record<string, unknown> }> = await call(viewer, "GET", path);
      return rows.find(row => row.action === "issue.created")?.details.parentAdjusted;
    };
    for (const path of paths) expect(await adjustment(path)).toMatchObject({ requestedParent, effectiveParent });
    await call(owner, "DELETE", `/issues/${requested.id}`);
    expect((await fetch(`${server.apiUrl}/api/issues/${requested.id}`, { headers: viewer })).status).toBe(404);
    for (const path of paths) {
      expect.soft(await adjustment(path), path).toEqual({ applied: true, reason: "max_agent_depth", effectiveParent });
    }
  }, 90_000);

  it("keeps the feeds of two companies apart, also when an entry names the other company's task", async () => {
    type Side = { companyId: string; owner: Record<string, string>; agent: Record<string, string>; taskId: string };
    const companies: Side[] = [];
    for (const name of ["First", "Second"]) {
      const { companyId } = await server.fixture();
      const owner = await member(companyId, "owner");
      const agent = await call(owner, "POST", `/companies/${companyId}/agents`, { name, role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
      const key = await call(owner, "POST", `/agents/${agent.id}/keys`, { name: "feed" });
      const task = await call(owner, "POST", `/companies/${companyId}/issues`, { title: `${name} task`, status: "backlog" });
      companies.push({ companyId, owner, agent: { authorization: `Bearer ${key.token}` }, taskId: task.id });
    }
    const [first, second] = companies as [Side, Side];
    // Each company's log holds a note on its own task, then one that names the other company's task.
    for (const [own, foreign] of [[first, second], [second, first]] as const) {
      for (const entityId of [own.taskId, foreign.taskId]) {
        await call(own.owner, "POST", `/companies/${own.companyId}/activity`, { actorId: "person", action: "note.kept", entityType: "issue", entityId });
      }
    }
    for (const [own, foreign] of [[first, second], [second, first]] as const) {
      for (const headers of [own.owner, own.agent]) {
        for (const query of ["", "limit=500", "entityType=issue", "entityType=issue&limit=1", `entityType=issue&entityId=${foreign.taskId}`]) {
          const rows = await call(headers, "GET", `/companies/${own.companyId}/activity?${query}`) as Array<{ companyId: string; action: string; entityId: string }>;
          expect(rows.filter((row) => row.companyId !== own.companyId), query).toEqual([]);
          expect(rows.filter((row) => row.action === "note.kept").map((row) => row.entityId), query)
            .toEqual(query.includes("entityId") ? [] : [own.taskId]);
        }
        const refused = await fetch(`${server.apiUrl}/api/companies/${foreign.companyId}/activity?entityType=issue`, { headers });
        expect(refused.status).toBe(403);
        expect(await refused.text()).not.toContain(foreign.taskId);
      }
    }
  }, 90_000);
});
