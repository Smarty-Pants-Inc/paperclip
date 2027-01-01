import { eq } from "drizzle-orm";
import { projects, type Db } from "@paperclipai/db";
import { forbidden } from "../errors.js";
import { authorizationService } from "./authorization.js";
import { exportReader } from "./export-reader.fork.js";
import { projectService } from "./projects.js";
import { currentSkillActor } from "./skill-access.js";

type ProjectService = ReturnType<typeof projectService>;

/**
 * Fork: an import knows the projects that its caller can open. A closed one only keeps its address: nothing says that it's there, nothing is put
 * into it and nothing is written over. The caller comes from the request, as for skills, so every road to an import asks, a new one too.
 * Without a request the server itself imports, and nobody is asked.
 */
export async function projectsClosedToImporter<T extends { id: string; companyId: string }>(db: Db, companyId: string, rows: T[]): Promise<T[]> {
  const actor = currentSkillActor();
  if (!actor || rows.length === 0) return [];
  const open = new Set(await exportReader(db, companyId, actor).projects(rows));
  return rows.filter((row) => !open.has(row));
}
const isClosed = async (db: Db, companyId: string, id: string | null) => !!id && (await projectsClosedToImporter(db, companyId, [{ id, companyId }])).length > 0;

/** Asked again when the plan is carried out: a project that was closed since then is as if it weren't there, and the package gets one of its own. */
export async function projectPlanNow<T extends { action: string; plannedName: string; existingProjectId: string | null; reason: string | null }>(db: Db, companyId: string, plan: T, name: string): Promise<T> {
  return plan.action !== "create" && await isClosed(db, companyId, plan.existingProjectId)
    ? { ...plan, action: "create", plannedName: name, existingProjectId: null, reason: null } : plan;
}

/** Writes over a project with its row held, so that nobody closes it between the question and the write. */
export async function replaceOpenProject(db: Db, service: ProjectService, companyId: string, id: string, patch: Parameters<ProjectService["update"]>[1]): ReturnType<ProjectService["update"]> {
  if (!currentSkillActor()) return service.update(id, patch);
  return db.transaction(async (tx) => {
    const held = tx as unknown as Db;
    await held.select({ id: projects.id }).from(projects).where(eq(projects.id, id)).for("update");
    return await isClosed(held, companyId, id) ? null : projectService(held).update(id, patch);
  });
}

/** And once more before tasks and routines go into them. */
export async function forgetClosedProjects(db: Db, companyId: string, bySlug: Array<Map<string, string>>, workspacesBySlug: Map<string, unknown>) {
  const known = [...new Set(bySlug.flatMap((map) => [...map.values()]))].map((id) => ({ id, companyId }));
  const closed = new Set((await projectsClosedToImporter(db, companyId, known)).map((project) => project.id));
  for (const map of bySlug) for (const [slug, id] of map) if (closed.has(id)) { map.delete(slug); workspacesBySlug.delete(slug); }
}

/** A package that brings workspaces into a project that is there already needs what the project's page asks for that. */
export async function assertMayAddWorkspaces(db: Db, companyId: string, projectIds: string[]) {
  const actor = currentSkillActor();
  if (!actor) return;
  for (const projectId of projectIds) {
    const assigneeAgentId = actor.type === "agent" ? actor.agentId ?? null : null;
    const decision = await authorizationService(db).decide({ actor, action: "project:write_workspace", resource: { type: "issue", companyId, projectId, assigneeAgentId }, scope: { projectId, assigneeAgentId } });
    if (!decision.allowed) throw forbidden(decision.explanation);
  }
}
