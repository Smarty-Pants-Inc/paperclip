import { eq } from "drizzle-orm";
import { describe, expect, it } from "vitest";
import { agents, companies, issues, projects, routines } from "@paperclipai/db";
import { instanceSettingsService } from "../services/instance-settings.js";
import { useRealAppWithPeople } from "./helpers/real-app-people.fork.js";

const BLOCK = { authorizationPolicy: { protectedAgent: { blockAssignment: true } } };

// A routine makes tasks for its agent, so a person who may not give the agent a task may not give it a routine.
describe("routines follow the assignment block of a task", () => {
  const app = useRealAppWithPeople();

  async function setup() {
    const f = await app.fixture();
    const db = app.server.db;
    const person = f.person;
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

  it("says nothing about another company's agent", async () => {
    const f = await setup();
    const [company] = await f.db.insert(companies).values({ name: "Another company", issuePrefix: "OTHER" }).returning();
    const [stranger] = await f.db.insert(agents).values({ companyId: company!.id, name: "Stranger",
      adapterType: "process", status: "idle", permissions: BLOCK }).returning();

    const answer = await f.person("POST", `/companies/${f.companyId}/routines`, { title: "Routine", assigneeAgentId: stranger!.id });

    expect(answer).toMatchObject({ status: 422, body: { error: "Assignee must belong to same company" } });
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
