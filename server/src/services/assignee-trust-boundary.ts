import { and, eq, inArray } from "drizzle-orm";
import { agents, projects, type Db } from "@paperclipai/db";
import { unprocessable } from "../errors.js";
import { authorizationService, type AuthorizationActor } from "./authorization.js";
import { isTaskWithinLowTrustBoundary } from "./low-trust-runtime-containment.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

/** Only a person's own assignment can direct an agent outside its boundary.
 * Check the effective task placement and disclose only projects the caller can read. */
export async function assertAgentTaskInAssigneeTrustBoundary(
  db: Db, actor: AuthorizationActor, companyId: string, assigneeAgentId: string | null | undefined,
  task: { id?: string | null; projectId: string | null; parentId: string | null; executionPolicy?: unknown },
  point: "created" | "assigned" = "created",
) {
  if (actor.type !== "agent" || !assigneeAgentId) return;
  const [assignee] = await db.select({ companyId: agents.companyId, name: agents.name, permissions: agents.permissions })
    .from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, assigneeAgentId)));
  if (!assignee) return;
  const [project] = task.projectId ? await db.select({ companyId: projects.companyId, executionWorkspacePolicy: projects.executionWorkspacePolicy })
    .from(projects).where(and(eq(projects.companyId, companyId), eq(projects.id, task.projectId))) : [];
  const trust = resolveCoreTrustPreset({ companyId, agent: assignee, project,
    issue: { companyId, executionPolicy: task.executionPolicy } });
  if (trust.kind !== "low_trust_review" || await isTaskWithinLowTrustBoundary(db, trust.boundary, { companyId, ...task })) return;
  const ids = trust.boundary.projectIds ?? [];
  const boundaryProjects = ids.length ? await db.select({ id: projects.id, name: projects.name }).from(projects)
    .where(and(eq(projects.companyId, companyId), inArray(projects.id, ids))) : [];
  const access = authorizationService(db);
  const readableProjects: Array<{ id: string; name: string }> = [];
  for (const projectId of ids) {
    const candidate = boundaryProjects.find(row => row.id === projectId);
    if (candidate && (await access.decide({ actor, action: "project:read",
      resource: { type: "project", companyId, projectId } })).allowed) readableProjects.push(candidate);
  }
  const where = readableProjects.length > 0
    ? `project ${readableProjects.slice(0, 5).map(project => `"${project.name}"`).join(" or ")}`
    : "the tasks its trust boundary allows";
  throw unprocessable(
    `${assignee.name} may work only in ${where}, and this task is outside that boundary, so ` +
      `its run would be refused at start unless a person directs the task to it. The task was not ${point}. ` +
      "If this is a review, it starts from the pull request on GitHub; do not create a review task by hand.",
    { code: "low_trust_assignee_outside_boundary", assigneeAgentId, allowedProjectIds: readableProjects.map(project => project.id) },
  );
}
