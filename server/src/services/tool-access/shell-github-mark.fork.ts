import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, issues, routineRuns, toolPolicies, type Db } from "@paperclipai/db";
import { isUuidLike, TOOL_RISK_LEVELS } from "@paperclipai/shared";
import { unprocessable } from "../../errors.js";
import { boundRunIssueId } from "../run-task-binding.js";
import { compilePolicySelector, EXACT_SELECTOR_KEYS, listValues } from "./policy-selector-index.js";

/**
 * The mark on a `block` policy that also keeps GitHub's keys away from the runs it fits. A block alone stops the tools of a
 * connection; `git` and `gh` in the agent's shell get their key by another way, and agents with such a block may need it.
 */
const MARK = { shellGitHub: "refuse" } as const;

export const SHELL_GITHUB_REFUSED = "A block policy keeps GitHub credentials away from this run";
/** For a work folder that the server prepares for a task, with or without a run. */
export const SHELL_GITHUB_REFUSED_FOR_TASK =
  "A block policy keeps GitHub credentials away from this task, so its work folder gets nothing from a private repository.";

type Selectors = Record<string, unknown>;

/** A marked policy names at least one of these. The actor type alone would fit every run. */
const NAMES_RUN = ["agentId", "projectId", "routineId", "issueId"];
/** The selectors that say something about a run. A key belongs to no tool or connection, so the others only say which tools are blocked. */
const RUN_SELECTORS = ["actorType", ...NAMES_RUN].flatMap((key) => [key, `${key}s`]);
const SELECTOR_PAIRS = [...EXACT_SELECTOR_KEYS, ["toolName", "toolNames"]] as ReadonlyArray<readonly [string, string]>;
/** As the database writes an id. The matcher compares text, so an id in capitals fits nobody. */
const ID = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;

const namesRun = (selectors: Selectors) =>
  NAMES_RUN.some((key) => listValues(selectors[key]).length > 0 || listValues(selectors[`${key}s`]).length > 0);

function isSelectorValue(key: string, value: unknown): boolean {
  if (typeof value !== "string") return false;
  if (key.endsWith("Id")) return ID.test(value);
  // Only an agent has runs.
  if (key === "actorType") return value === "agent";
  if (key === "riskLevel") return (TOOL_RISK_LEVELS as readonly string[]).includes(value);
  // The other selectors only say which tools are blocked. The matcher skips a blank one, and the block would then stop every tool.
  return value.trim() !== "";
}

/**
 * What is wrong with the selectors of a marked policy, or null. The matcher skips a key it does not know and a value it cannot
 * read. For the mark, such a slip would close the shell for every agent of the company, or for nobody.
 */
function selectorProblem(selectors: Selectors): string | null {
  for (const [key, value] of Object.entries(selectors)) {
    const pair = SELECTOR_PAIRS.find((names) => names.includes(key));
    if (!pair) return `no policy reads '${key}'`;
    const [single, plural] = pair;
    if (key === plural && Object.hasOwn(selectors, single)) return `use either '${single}' or '${plural}'`;
    const values = key === single ? [value] : Array.isArray(value) ? value : [];
    if (values.length === 0 || !values.every((item) => isSelectorValue(single, item))) {
      return `'${key}' has an empty or wrong value${single.endsWith("Id") ? "; it takes an id in lower case" : ""}`;
    }
  }
  return namesRun(selectors) ? null : "name an agent, project, routine or task";
}

/** Whether a policy that is to be saved carries the mark. It throws if the mark could not do there what it says. */
export function carriesShellGitHubMark(policy: {
  policyType: string;
  selectors: Selectors;
  conditions: Record<string, unknown> | null | undefined;
  config: Record<string, unknown> | null | undefined;
}): boolean {
  const { policyType, selectors, conditions, config } = policy;
  if (!config || !Object.hasOwn(config, "shellGitHub")) return false;
  if (policyType !== "block") throw unprocessable(`Tool policy type '${policyType}' does not support shellGitHub; only a block policy does`);
  if (config.shellGitHub !== MARK.shellGitHub || Object.keys(config).length > 1) {
    throw unprocessable('A block policy supports only the config {"shellGitHub":"refuse"}');
  }
  // Conditions look at one tool call. A GitHub key is handed out outside of any, so the mark could not keep to them.
  if (conditions && Object.keys(conditions).length > 0) {
    throw unprocessable("A block policy with shellGitHub cannot have conditions; name the agent, project, routine or task in its selectors");
  }
  const problem = selectorProblem(selectors);
  if (problem) throw unprocessable(`The selectors of a block policy with shellGitHub must say exactly whose shell it closes: ${problem}`);
  return true;
}

type Reader = Pick<Db, "select" | "selectDistinct">;
type MarkedRun = Pick<typeof heartbeatRuns.$inferSelect, "companyId" | "agentId" | "nativeIssueId" | "issueId" | "contextSnapshot" | "usageJson">;
/** Whose work it is: an agent, a task, and each project that counts for it. */
type Work = { agentId: string | null; issueId: string | null; projectIds: (currentProjectId: string | null) => unknown[] };

async function markedSelectors(db: Reader, companyId: string): Promise<Selectors[]> {
  const rows = await db.select({ selectors: toolPolicies.selectors }).from(toolPolicies).where(and(
    eq(toolPolicies.companyId, companyId),
    eq(toolPolicies.enabled, true),
    eq(toolPolicies.policyType, "block"),
    sql`${toolPolicies.config} @> ${JSON.stringify(MARK)}::jsonb`,
  ));
  // Such a row cannot be saved. If one is there all the same, it must not close the shell for everybody.
  return rows.map(({ selectors }) => selectors).filter(namesRun);
}

/**
 * Whether an enabled, marked block policy fits this run. It reads the policies at each call, so that setting the mark or taking
 * it off counts for the next request.
 */
export async function shellGitHubRefused(db: Reader, run: MarkedRun): Promise<boolean> {
  const marked = await markedSelectors(db, run.companyId);
  if (marked.length === 0) return false;
  // What a run started with counts for the whole run. The server writes its task and project into the ledger scope while it
  // prepares the run, before the agent's work begins, and they stay. The context has them earlier, but a wake that joins the
  // running run writes its own task and that task's current project over them, and an agent can move its task and wake itself.
  const scope = (run.usageJson?.ledgerScope ?? {}) as { issueId?: string | null; projectId?: string | null };
  // The database empties the run's own column when the task is deleted.
  const bound = boundRunIssueId({ ...run, issueId: run.issueId ?? scope.issueId });
  return fitsWork(db, run.companyId, marked, [{ agentId: run.agentId, issueId: bound && isUuidLike(bound) ? bound : null,
    projectIds: (current) => [current, run.contextSnapshot?.projectId, scope.projectId] }]);
}

/** Whether one of the marked policies fits one of these. All of them are work on the same task. */
async function fitsWork(db: Reader, companyId: string, marked: Selectors[], works: [Work, ...Work[]]): Promise<boolean> {
  const { issueId } = works[0];
  const [task] = issueId
    ? await db.select({ projectId: issues.projectId, originKind: issues.originKind, originId: issues.originId }).from(issues)
      .where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)))
    : [];
  // A routine's task names it as its origin. If a plugin manages the routine, the task can have another origin, so the
  // routine's own record of its tasks counts too.
  const routineRows = issueId
    ? await db.selectDistinct({ id: routineRuns.routineId }).from(routineRuns)
      .where(and(eq(routineRuns.companyId, companyId), eq(routineRuns.linkedIssueId, issueId)))
    : [];
  const routineIds = [task?.originKind === "routine_execution" ? task.originId : null, ...routineRows.map(({ id }) => id)];
  // Which routine a task came from is lost when the task is deleted. A policy that names a routine then fits, whichever it is.
  const known = issueId && !task ? RUN_SELECTORS.filter((key) => key !== "routineId" && key !== "routineIds") : RUN_SELECTORS;
  return marked.some((selectors) => {
    const fits = compilePolicySelector(Object.fromEntries(Object.entries(selectors).filter(([key]) => known.includes(key))));
    return works.some(({ agentId, projectIds }) => projectIds(task?.projectId ?? null).some((project) => routineIds.some((routineId) => fits.matches({
      actorType: "agent", agentId, projectId: typeof project === "string" ? project : null, routineId, issueId,
      gatewayId: null, applicationId: null, connectionId: null, catalogEntryId: null, applicationKey: null, providerType: null,
      toolName: "", upstreamToolName: null, riskLevel: null,
    }))));
  });
}

/** A task whose work folder the server prepares without asking for a run's credential. */
export type ShellGitHubTask = {
  companyId: string;
  issueId: string;
  /** The run that starts on the folder. It can be a run of another agent than the task's. */
  startingRunId?: string | null;
  /** The agent and the project that the same request gives the task to; undefined if it keeps them. The task still has the old ones while its folder is prepared. */
  nextAgentId?: string | null;
  nextProjectId?: string | null;
};

/**
 * Whether a marked block policy fits a task as it is, as the same request leaves it, or the run that starts on it. Who asks doesn't
 * matter. An agent and a project count only together: a policy for the new agent in the old project fits neither.
 */
export async function shellGitHubRefusedForTask(db: Reader, task: ShellGitHubTask): Promise<boolean> {
  const { companyId, issueId, startingRunId, nextAgentId, nextProjectId } = task;
  const marked = await markedSelectors(db, companyId);
  if (marked.length === 0) return false;
  const [[issue], [run]] = await Promise.all([
    db.select({ agentId: issues.assigneeAgentId }).from(issues).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId))),
    startingRunId ? db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, startingRunId))) : [],
  ]);
  const agentId = issue?.agentId ?? null;
  return await fitsWork(db, companyId, marked, [
    { agentId, issueId, projectIds: (current) => [current] },
    { agentId: nextAgentId === undefined ? agentId : nextAgentId, issueId, projectIds: (current) => [nextProjectId === undefined ? current : nextProjectId] },
  ]) || (run !== undefined && await shellGitHubRefused(db, run));
}
