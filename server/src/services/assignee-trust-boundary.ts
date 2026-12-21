import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray } from "drizzle-orm";
import { agents, projects, type Db } from "@paperclipai/db";
import { isAgentStatusAssignableToWork, issueExecutionPolicySchema } from "@paperclipai/shared";
import { unprocessable } from "../errors.js";
import { authorizationService, type AuthorizationActor } from "./authorization.js";
import { isTaskWithinLowTrustBoundary } from "./low-trust-runtime-containment.js";
import { parseIssueExecutionState } from "./issue-execution-policy.js";
import { requiresAgentReviewStage, resolveCoreTrustPreset } from "./trust-preset-resolver.js";
import { taskWorkspaceProjectRequirements } from "./task-workspace-access.js";

type Placement = { id?: string | null; projectId: string | null; parentId: string | null; executionPolicy?: unknown };
type ReviewPlacement = { projectId?: string | null; executionPolicy?: unknown };

type ReviewTask = ReviewPlacement & {
  companyId: string;
  status: string;
  assigneeAgentId: string | null;
  conversationAgentId?: string | null;
  executionState?: unknown;
};

function reviewStages(policy: unknown) {
  return issueExecutionPolicySchema.safeParse(policy).data?.stages.filter(stage => stage.type === "review") ?? [];
}

export async function assertReviewStageForTaskChange(
  db: Pick<Db, "select">,
  before: ReviewTask,
  next: ReviewPlacement & { assigneeAgentId: string | null; status: string },
  workflowControlledAssignment?: boolean,
) {
  if (before.conversationAgentId) return;
  const reassigned = next.assigneeAgentId !== before.assigneeAgentId;
  const promoted = before.status === "backlog" && !["backlog", "done", "cancelled"].includes(next.status);
  // The workflow also writes executionPolicy to clear a monitor on cancellation.
  // That is not a change to the review requirement on existing work.
  const edited = before.executionPolicy !== next.executionPolicy && (
    !isDeepStrictEqual(reviewStages(before.executionPolicy), reviewStages(next.executionPolicy)) ||
    requiresAgentReviewStage(before.executionPolicy) !== requiresAgentReviewStage(next.executionPolicy)
  );
  if (!edited && (workflowControlledAssignment || (!reassigned && !promoted && before.projectId === next.projectId))) return;

  // A policy edit can start a review in the same PATCH. Check the worker's
  // requirement, not the participant the workflow just selected to review it.
  if (workflowControlledAssignment || (edited && !reassigned && before.status === "in_review")) {
    const owner = parseIssueExecutionState(before.executionState)?.returnAssignee;
    const workerId = owner ? owner.agentId : before.assigneeAgentId;
    return assertRequiredAgentReviewStage(db, before.companyId, workerId, next, before.executionPolicy);
  }
  return assertRequiredAgentReviewStage(db, before.companyId, next.assigneeAgentId, next, reassigned ? undefined : before.executionPolicy);
}

/** Unlike project containment, a required review has no board override. Check the
 * final placement under the task lock, and before stopping an outgoing worker. */
export async function assertRequiredAgentReviewStage(
  db: Pick<Db, "select">, companyId: string, assigneeAgentId: string | null | undefined,
  task: ReviewPlacement, previousPolicy?: unknown,
) {
  if (!assigneeAgentId) return;
  const [agent] = await db.select({ permissions: agents.permissions }).from(agents)
    .where(and(eq(agents.companyId, companyId), eq(agents.id, assigneeAgentId)));
  if (!agent) return;
  const [project] = task.projectId ? await db.select({ policy: projects.executionWorkspacePolicy }).from(projects)
    .where(and(eq(projects.companyId, companyId), eq(projects.id, task.projectId))) : [];
  // Clearing a task's whole policy cannot remove its own requirement and reviewer together.
  if (!requiresAgentReviewStage(agent.permissions, project?.policy, task.executionPolicy, previousPolicy)) return;

  const candidates = reviewStages(task.executionPolicy).flatMap(stage => stage.participants)
    .flatMap(person => person.type === "agent" && person.agentId && person.agentId.toLowerCase() !== assigneeAgentId.toLowerCase()
      ? [person.agentId] : []);
  if (candidates.length) {
    const reviewers = await db.select({ status: agents.status }).from(agents)
      .where(and(eq(agents.companyId, companyId), inArray(agents.id, candidates)));
    if (reviewers.some(reviewer => isAgentStatusAssignableToWork(reviewer.status))) return;
  }
  throw unprocessable(
    "This worker needs a review stage with another agent from the same company. Add a reviewer or choose another worker.",
    { code: "low_trust_assignee_requires_review_stage", assigneeAgentId },
  );
}

/** Only a person's own assignment can direct an agent outside its boundary.
 * Check the effective task placement and disclose only projects the caller can read. */
export async function assertAgentTaskInAssigneeTrustBoundary(
  db: Db, actor: AuthorizationActor, companyId: string, assigneeAgentId: string | null | undefined,
  task: Placement,
  point: "created" | "assigned" = "created",
) {
  if (actor.type !== "agent" || !assigneeAgentId) return;
  const boundary = await describeAssignmentRefusal(db, actor, companyId, assigneeAgentId, task, "before_assignment");
  if (!boundary) return;
  throw unprocessable(
    `${boundary.description}, and this task is outside that boundary, so ` +
      `its run would be refused at start unless a person directs the task to it. The task was not ${point}. ` +
      "If this is a review, it starts from the pull request on GitHub; do not create a review task by hand.",
    { code: "low_trust_assignee_outside_boundary", assigneeAgentId, allowedProjectIds: boundary.allowedProjectIds },
  );
}

/** A recovery notice stays on the task. Never copy a private project name into it. */
export async function describeAssignmentRefusal(db: Db, actor: AuthorizationActor | null, companyId: string,
  assigneeAgentId: string, task: Placement,
  point: "before_assignment" | "shared_notice") {
  const [assignee] = await db.select({ companyId: agents.companyId, name: agents.name, permissions: agents.permissions })
    .from(agents).where(and(eq(agents.companyId, companyId), eq(agents.id, assigneeAgentId)));
  if (!assignee) return;
  const required = point === "shared_notice" && task.id
    ? (await taskWorkspaceProjectRequirements(db, companyId, [task.id])).get(task.id) : undefined;
  const [project] = !required && task.projectId ? await db.select({ companyId: projects.companyId, executionWorkspacePolicy: projects.executionWorkspacePolicy })
    .from(projects).where(and(eq(projects.companyId, companyId), eq(projects.id, task.projectId))) : [];
  const trust = required?.trust ?? resolveCoreTrustPreset({ companyId, agent: assignee, project,
    issue: { companyId, executionPolicy: task.executionPolicy } });
  if (trust.kind !== "low_trust_review") return;
  if (await isTaskWithinLowTrustBoundary(db, trust.boundary, { companyId, ...task }) &&
      !(required?.available && required.outsideBoundary.length)) return;
  const access = authorizationService(db);
  const ids = actor ? trust.boundary.projectIds ?? [] : [];
  const boundaryProjects = ids.length ? await db.select({ id: projects.id, name: projects.name }).from(projects)
    .where(and(eq(projects.companyId, companyId), inArray(projects.id, ids), point === "shared_notice" ? eq(projects.visibility, "open") : undefined)) : [];
  const readableProjects: Array<{ id: string; name: string }> = [];
  for (const projectId of ids) {
    const candidate = boundaryProjects.find(row => row.id === projectId);
    if (candidate && actor && (await access.decide({ actor, action: "project:read",
      resource: { type: "project", companyId, projectId } })).allowed) readableProjects.push(candidate);
  }
  const where = readableProjects.length > 0
    ? `project ${readableProjects.slice(0, 5).map(project => `"${project.name}"`).join(" or ")}`
    : "the tasks its trust boundary allows";
  return { description: `${assignee.name} may work only in ${where}`,
    allowedProjectIds: readableProjects.map(project => project.id) };
}
