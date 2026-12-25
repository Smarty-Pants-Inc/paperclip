import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { authUsers } from "@paperclipai/db";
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
