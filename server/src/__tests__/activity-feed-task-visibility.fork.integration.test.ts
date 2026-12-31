import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { authUsers, issueComments, issueDocuments, documents, issues } from "@paperclipai/db";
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

  async function member(companyId: string, role: "owner" | "viewer") {
    const id = randomUUID();
    await server.db.insert(authUsers).values({ id, name: `Fixture ${role}`, email: `${id}@fixture.invalid`, emailVerified: true,
      createdAt: new Date(), updatedAt: new Date() });
    const access = accessService(server.db);
    await access.ensureMembership(companyId, "user", id, role, "active");
    await access.ensureRoleDefaultGrants(companyId, id, role, id);
    return { id, headers: { cookie: await server.humanSession(id), origin: server.apiUrl } };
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
    const { headers: owner } = await member(companyId, "owner");
    const { headers: viewer } = await member(companyId, "viewer");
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

  it("keeps the feeds of two companies apart, also when an entry names the other company's task", async () => {
    type Side = { companyId: string; owner: Record<string, string>; agent: Record<string, string>; taskId: string };
    const companies: Side[] = [];
    for (const name of ["First", "Second"]) {
      const { companyId } = await server.fixture();
      const { headers: owner } = await member(companyId, "owner");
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

  it("keeps test harness tasks out for everyone, and a personal conversation out of its assigned agent's feed", async () => {
    const { companyId } = await server.fixture();
    const { headers: owner } = await member(companyId, "owner");
    const agent = await call(owner, "POST", `/companies/${companyId}/agents`, { name: "Assignee", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    const key = await call(owner, "POST", `/agents/${agent.id}/keys`, { name: "feed" });
    const newTask = (title: string) => call(owner, "POST", `/companies/${companyId}/issues`, { title, status: "backlog", assigneeAgentId: agent.id }) as Promise<{ id: string }>;
    const [open, harness, talk] = [await newTask("Open"), await newTask("Harness"), await newTask("Talk")];
    await server.db.update(issues).set({ harnessKind: "skill_test" }).where(eq(issues.id, harness.id));
    await server.db.update(issues).set({ originKind: "automation_conversation", responsibleUserId: randomUUID() }).where(eq(issues.id, talk.id));
    for (const entityId of [open.id, harness.id, talk.id]) {
      await call(owner, "POST", `/companies/${companyId}/activity`, { actorId: "person", action: "note.kept", entityType: "issue", entityId });
    }
    for (const [name, headers] of [["agent", { authorization: `Bearer ${key.token}` }], ["owner", owner]] as const) {
      const rows = await call(headers, "GET", `/companies/${companyId}/activity?entityType=issue&limit=500`) as Array<{ action: string; entityId: string }>;
      expect(rows.filter((row) => row.action === "note.kept").map((row) => row.entityId), name).toEqual([open.id]);
    }
  }, 90_000);

  it("shows entries on a person's link thread to the person signed in, not to a key of theirs, in the feed and in an agent's count", async () => {
    const { companyId } = await server.fixture();
    const { id: userId, headers: signedIn } = await member(companyId, "owner");
    const agent = await call(signedIn, "POST", `/companies/${companyId}/agents`, { name: "Writer", role: "engineer", adapterType: "process", adapterConfig: { command: "true" } });
    const { token } = await call(signedIn, "POST", "/board-api-keys", { name: "feed", requestedCompanyId: companyId });
    const withKey = { authorization: `Bearer ${token}` };
    const since = new Date(Date.now() - 60_000).toISOString();
    const count = async (headers: Record<string, string>) =>
      (await call(headers, "GET", `/agents/${agent.id}/activity-summary?since=${encodeURIComponent(since)}`) as { count: number }).count;
    const before = { signedIn: await count(signedIn), withKey: await count(withKey) };

    // One comment and one document on an ordinary task, the same on the link thread, and an entry for each.
    const entries = { ordinary: [] as string[], link: [] as string[] };
    for (const side of ["ordinary", "link"] as const) {
      const task = await call(signedIn, "POST", `/companies/${companyId}/issues`, { title: side, status: "backlog" });
      if (side === "link") {
        await server.db.update(issues).set({ originKind: "primary_agent_link", responsibleUserId: userId, visibility: "private" }).where(eq(issues.id, task.id));
      }
      const commentId = randomUUID(), documentId = randomUUID(), taskDocumentId = randomUUID();
      await server.db.insert(issueComments).values({ id: commentId, companyId, issueId: task.id, body: "Words" });
      await server.db.insert(documents).values({ id: documentId, companyId, latestBody: "Words" });
      await server.db.insert(issueDocuments).values({ id: taskDocumentId, companyId, issueId: task.id, documentId, key: "notes" });
      for (const [entityType, entityId] of [["issue_comment", commentId], ["issue_document", taskDocumentId]] as const) {
        await call(signedIn, "POST", `/companies/${companyId}/activity`, { actorId: "person", action: "note.kept", entityType, entityId, agentId: agent.id });
        entries[side].push(entityId);
      }
    }
    const [comment, document] = entries.ordinary, [linkComment, linkDocument] = entries.link;
    const notes = async (headers: Record<string, string>, query: string) =>
      (await call(headers, "GET", `/companies/${companyId}/activity?limit=500${query}`) as Array<{ action: string; entityId: string }>)
        .filter((row) => row.action === "note.kept").map((row) => row.entityId);
    expect(await notes(signedIn, "")).toEqual([linkDocument, linkComment, document, comment]);
    expect.soft(await notes(withKey, "")).toEqual([document, comment]);
    expect.soft(await notes(withKey, "&entityType=issue_comment")).toEqual([comment]);
    expect.soft(await notes(withKey, "&entityType=issue_document")).toEqual([document]);
    expect(await count(signedIn) - before.signedIn).toBe(4);
    expect.soft(await count(withKey) - before.withKey).toBe(2);
  }, 90_000);
});
