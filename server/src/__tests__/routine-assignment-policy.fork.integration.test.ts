import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { agents, authUsers, issues, projects, routines } from "@paperclipai/db";
import { accessService } from "../services/access.js";
import { instanceSettingsService } from "../services/instance-settings.js";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

// The harness needs an agent that is ready. The lifecycle driver starts programs on a host, which a test has not.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

const BLOCK = { authorizationPolicy: { protectedAgent: { blockAssignment: true } } };

// A routine makes tasks for its agent, so a person who may not give the agent a task may not give it a routine.
describe("routines follow the assignment block of a task", () => {
  const harness = createConnectionManagementHarness(() => null);

  async function setup() {
    const f = await harness.fixture();
    const { db, apiUrl } = harness.server;
    const userId = `person-${randomUUID()}`;
    await db.insert(authUsers).values({ id: userId, name: "Made-up person", email: `${userId}@fixture.invalid`,
      emailVerified: true, createdAt: new Date(), updatedAt: new Date() });
    await accessService(db).ensureMembership(f.companyId, "user", userId, "operator", "active");
    await accessService(db).ensureRoleDefaultGrants(f.companyId, userId, "operator", userId);
    const cookie = await harness.server.humanSession(userId);
    const person = async (method: string, path: string, body?: unknown) => {
      const response = await fetch(`${apiUrl}/api${path}`, { method,
        headers: { cookie, origin: apiUrl, "Content-Type": "application/json" },
        ...(body === undefined ? {} : { body: JSON.stringify(body) }) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    const addAgent = async (name: string, permissions: Record<string, unknown> = {}) => {
      const [row] = await db.insert(agents).values({ companyId: f.companyId, name, adapterType: "process", status: "idle", permissions }).returning();
      return row!.id;
    };
    const guarded = await addAgent("Guarded", BLOCK);
    const open = await addAgent("Open");
    const block = (agentId: string, on: boolean) =>
      db.update(agents).set({ permissions: on ? BLOCK : {} }).where(eq(agents.id, agentId));
    // What a task for the same agent answers, which each refusal below repeats.
    const task = await person("POST", `/companies/${f.companyId}/issues`, { title: "Task", assigneeAgentId: guarded });
    expect(task.status).toBe(403);
    const refused = { status: 403, body: { error: task.body.error } };
    const routine = async (assigneeAgentId: string | null, extra: Record<string, unknown> = {}) => {
      const made = await person("POST", `/companies/${f.companyId}/routines`, { title: "Routine", assigneeAgentId, ...extra });
      expect(made.status, JSON.stringify(made.body)).toBe(201);
      return made.body.id as string;
    };
    const stored = () => db.select().from(routines).where(eq(routines.companyId, f.companyId));
    return { ...f, db, person, guarded, open, block, refused, routine, stored, addAgent };
  }

  it("refuses to create a routine for a blocked agent", async () => {
    const f = await setup();

    expect(await f.person("POST", `/companies/${f.companyId}/routines`, { title: "Routine", assigneeAgentId: f.guarded }))
      .toMatchObject(f.refused);

    expect(await f.stored()).toEqual([]);
  });

  it("refuses a routine in a project that blocks assignment, as its task is refused", async () => {
    const f = await setup();
    const [project] = await f.db.insert(projects).values({ companyId: f.companyId, name: "Closed project",
      executionWorkspacePolicy: { authorizationPolicy: BLOCK.authorizationPolicy } }).returning();
    const task = await f.person("POST", `/companies/${f.companyId}/issues`,
      { title: "Task", assigneeAgentId: f.open, projectId: project!.id });
    expect(task.status).toBe(403);

    expect(await f.person("POST", `/companies/${f.companyId}/routines`,
      { title: "Routine", assigneeAgentId: f.open, projectId: project!.id }))
      .toMatchObject({ status: 403, body: { error: task.body.error } });
  });

  it("refuses to hand a routine over to a blocked agent", async () => {
    const f = await setup();
    const id = await f.routine(f.open);

    expect(await f.person("PATCH", `/routines/${id}`, { assigneeAgentId: f.guarded })).toMatchObject(f.refused);

    expect(await f.stored()).toMatchObject([{ assigneeAgentId: f.open }]);
  });

  it("refuses to bring back a version that names a blocked agent", async () => {
    const f = await setup();
    await f.block(f.guarded, false);
    const id = await f.routine(f.guarded);
    const first = (await f.person("GET", `/routines/${id}/revisions`)).body[0].id;
    expect((await f.person("PATCH", `/routines/${id}`, { assigneeAgentId: f.open })).status).toBe(200);
    await f.block(f.guarded, true);

    expect(await f.person("POST", `/routines/${id}/revisions/${first}/restore`, {})).toMatchObject(f.refused);

    expect(await f.stored()).toMatchObject([{ assigneeAgentId: f.open }]);
  });

  it("refuses a run by hand with a blocked agent", async () => {
    const f = await setup();
    const id = await f.routine(f.open);

    expect(await f.person("POST", `/routines/${id}/run`, { assigneeAgentId: f.guarded })).toMatchObject(f.refused);

    expect(await f.db.select().from(issues).where(eq(issues.assigneeAgentId, f.guarded))).toEqual([]);
  });

  it("refuses to repeat a task as a routine of a blocked agent", async () => {
    const f = await setup();
    await instanceSettingsService(f.db).updateExperimental({ enableResponsibilities: true });
    try {
      const repeat = (assigneeAgentId: string) => f.person("POST", `/issues/${f.issueId}/repeat-as-routine`,
        { title: "Repeat", assigneeAgentId, cadence: { frequency: "daily", time: "09:00" }, timezone: "UTC" });

      expect(await repeat(f.guarded)).toMatchObject(f.refused);
      expect(await f.stored()).toEqual([]);
      expect((await repeat(f.open)).status).toBe(201);
    } finally {
      await instanceSettingsService(f.db).updateExperimental({ enableResponsibilities: false });
    }
  });

  it("leaves a routine that already belongs to a blocked agent as it was", async () => {
    const f = await setup();
    await f.block(f.guarded, false);
    const id = await f.routine(f.guarded);
    const first = (await f.person("GET", `/routines/${id}/revisions`)).body[0].id;
    await f.block(f.guarded, true);

    expect((await f.person("PATCH", `/routines/${id}`, { title: "Renamed", assigneeAgentId: f.guarded })).status).toBe(200);
    expect((await f.person("POST", `/routines/${id}/revisions/${first}/restore`, {})).status).toBe(200);
    const run = await f.person("POST", `/routines/${id}/run`, { assigneeAgentId: f.guarded });
    expect(run).toMatchObject({ status: 202, body: { status: "issue_created" } });
  });
});
