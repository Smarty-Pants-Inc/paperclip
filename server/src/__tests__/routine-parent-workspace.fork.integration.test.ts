import { randomUUID } from "node:crypto";
import { eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import {
  agents,
  companies,
  createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS,
  issues,
  projects,
  projectWorkspaces,
  routineRuns,
  routineTriggers,
} from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";
import { issueService } from "../services/issues.js";
import { routineService } from "../services/routines.js";

// In a project that holds several repositories, a routine's task starts in its parent's repository
// when the run names none and the parent is in the routine's project, as every other child task does.
// A run that names a repository keeps it; a routine with no parent, or with a parent in another
// project, keeps the project default. Real PostgreSQL, the scheduler's own tick and the real
// heartbeat service; nothing is mocked. The assignee's heartbeat is off and takes no wake on demand.
const support = await getEmbeddedPostgresTestSupport();

describe.skipIf(!support.supported)("a routine's task and its parent's repository", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("routine-parent-workspace-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    await db?.$client.end({ timeout: 5 });
    await database?.cleanup();
  });

  async function seed() {
    const companyId = randomUUID(), agentId = randomUUID(), projectId = randomUUID(), otherProjectId = randomUUID();
    const defaultWorkspaceId = randomUUID(), parentWorkspaceId = randomUUID(), otherProjectWorkspaceId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Routines",
      issuePrefix: `R${companyId.replaceAll("-", "").slice(0, 7).toUpperCase()}`,
      defaultResponsibleUserId: randomUUID(), requireBoardApprovalForNewAgents: false });
    await db.insert(agents).values({ id: agentId, companyId, name: "Runner", role: "engineer", status: "active",
      adapterType: "process", adapterConfig: {},
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: false } }, permissions: {} });
    await db.insert(projects).values([
      { id: projectId, companyId, name: "Several repositories", status: "in_progress" },
      { id: otherProjectId, companyId, name: "Another project", status: "in_progress" },
    ]);
    // The project default is the primary, and the earliest, repository.
    const repository = (name: string) => ({ sourceType: "git_repo", repoUrl: `https://github.com/example/${name}` });
    await db.insert(projectWorkspaces).values([
      { id: defaultWorkspaceId, companyId, projectId, name: "default", isPrimary: true,
        createdAt: new Date(Date.now() - 60_000), ...repository("default") },
      { id: parentWorkspaceId, companyId, projectId, name: "second", isPrimary: false, ...repository("second") },
      { id: otherProjectWorkspaceId, companyId, projectId: otherProjectId, name: "other", isPrimary: true,
        ...repository("other") },
    ]);
    const issueSvc = issueService(db);
    const parent = await issueSvc.create(companyId, { projectId, projectWorkspaceId: parentWorkspaceId,
      title: "Parent in the second repository", status: "todo" });
    const otherProjectParent = await issueSvc.create(companyId, { projectId: otherProjectId,
      projectWorkspaceId: otherProjectWorkspaceId, title: "Parent in another project", status: "todo" });
    const svc = routineService(db);
    const makeRoutine = (title: string, parentIssueId: string | null) => svc.create(companyId, {
      projectId, goalId: null, parentIssueId, title, description: title, assigneeAgentId: agentId,
      priority: "medium", status: "active", concurrencyPolicy: "always_enqueue", catchUpPolicy: "skip_missed",
      variables: [] }, {});
    return { svc, makeRoutine, parent, otherProjectParent, defaultWorkspaceId, parentWorkspaceId };
  }

  async function linkedIssueWorkspace(linkedIssueId: string | null | undefined) {
    expect(linkedIssueId).toBeTruthy();
    const [issue] = await db.select({ projectWorkspaceId: issues.projectWorkspaceId, parentId: issues.parentId })
      .from(issues).where(eq(issues.id, linkedIssueId!));
    return issue;
  }

  it("starts a scheduled run's task in its parent's repository, and keeps the default without such a parent", async () => {
    const f = await seed();
    const underParent = await f.makeRoutine("Under the parent", f.parent.id);
    const noParent = await f.makeRoutine("No parent", null);
    const parentElsewhere = await f.makeRoutine("Parent in another project", f.otherProjectParent.id);
    const tickAt = new Date();
    for (const routine of [underParent, noParent, parentElsewhere]) {
      const { trigger } = await f.svc.createTrigger(routine.id,
        { kind: "schedule", enabled: true, cronExpression: "* * * * *", timezone: "UTC" }, { requester: null });
      await db.update(routineTriggers).set({ nextRunAt: new Date(tickAt.getTime() - 1_000) })
        .where(eq(routineTriggers.id, trigger.id));
    }

    expect(await f.svc.tickScheduledTriggers(tickAt)).toEqual({ triggered: 3 });

    const runOf = async (routineId: string) => {
      const [run] = await db.select().from(routineRuns).where(eq(routineRuns.routineId, routineId));
      expect(run).toMatchObject({ source: "schedule", status: "issue_created" });
      return linkedIssueWorkspace(run!.linkedIssueId);
    };
    expect(await runOf(underParent.id))
      .toEqual({ projectWorkspaceId: f.parentWorkspaceId, parentId: f.parent.id });
    expect((await runOf(noParent.id)).projectWorkspaceId).toBe(f.defaultWorkspaceId);
    expect((await runOf(parentElsewhere.id)).projectWorkspaceId).toBe(f.defaultWorkspaceId);
  });

  it("keeps the repository a run names, and takes the parent's when a run names none", async () => {
    const f = await seed();
    const routine = await f.makeRoutine("Under the parent", f.parent.id);

    const named = await f.svc.runRoutine(routine.id, { source: "manual", projectWorkspaceId: f.defaultWorkspaceId });
    expect((await linkedIssueWorkspace(named.linkedIssueId)).projectWorkspaceId).toBe(f.defaultWorkspaceId);

    const unnamed = await f.svc.runRoutine(routine.id, { source: "manual" });
    expect((await linkedIssueWorkspace(unnamed.linkedIssueId)).projectWorkspaceId).toBe(f.parentWorkspaceId);
  });
});
