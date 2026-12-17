import { and, eq, inArray, sql } from "drizzle-orm";
import { agents, heartbeatRuns, issues, projects, toolCatalogEntries, type Db } from "@paperclipai/db";
import { boundRunIssueIdSql } from "./run-task-binding.js";
import { resolveCoreTrustPreset, type TrustPresetResolution } from "./trust-preset-resolver.js";

/**
 * The tool class of a company connection under a low-trust boundary.
 *
 * Only the GitHub bot's channel connection, and only on a task the bot is bound
 * to, has a class: its tools read and review pull requests, which is what
 * `github.pr.read` already gates (chat-github-reviews.ts). No other connection
 * has a class, so a low-trust run carries none of them. `git.read` and
 * `tests.local` describe workspace operations, not connections.
 */
export const GITHUB_BOT_CONNECTION_TOOL_CLASS = "github.pr.read";

const UNRESOLVED_RUN: TrustPresetResolution = {
  kind: "denied",
  reason: "invalid_authorization_policy",
  source: "run",
  detail: "The run's trust policy could not be resolved.",
  sourcePresets: {},
};

/**
 * The run's trust, resolved from the same inputs dispatch resolved it from:
 * the agent, the task's project, the task and the run's retained policy.
 * Anything that cannot be resolved (an unknown agent, a task or project that is
 * missing) resolves as denied, which keeps no connection.
 */
export async function loadRunTrust(
  db: Pick<Db, "select">,
  run: { companyId: string; agentId: string; runId: string },
): Promise<TrustPresetResolution> {
  const [row] = await db
    .select({
      issueId: boundRunIssueIdSql(),
      projectId: sql<string | null>`case when jsonb_typeof(${heartbeatRuns.contextSnapshot}->'projectId') = 'string' then nullif(btrim(${heartbeatRuns.contextSnapshot}->>'projectId'), '') end`,
      executionPolicy: sql<unknown>`${heartbeatRuns.contextSnapshot}->'executionPolicy'`,
    })
    .from(heartbeatRuns)
    .where(and(
      eq(heartbeatRuns.id, run.runId),
      eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.agentId, run.agentId),
    ));
  // A run with no row has no task and no retained policy, but the agent's own policy still applies.
  const [agent] = await db
    .select({ companyId: agents.companyId, permissions: agents.permissions })
    .from(agents)
    .where(and(eq(agents.id, run.agentId), eq(agents.companyId, run.companyId)));
  if (!agent) return UNRESOLVED_RUN;
  const [issue] = row?.issueId
    ? await db
      .select({ companyId: issues.companyId, projectId: issues.projectId, executionPolicy: issues.executionPolicy })
      .from(issues)
      .where(and(eq(issues.id, row.issueId), eq(issues.companyId, run.companyId)))
    : [];
  if (row?.issueId && !issue) return UNRESOLVED_RUN;
  const projectId = issue?.projectId ?? row?.projectId;
  const [project] = projectId
    ? await db
      .select({ companyId: projects.companyId, executionWorkspacePolicy: projects.executionWorkspacePolicy })
      .from(projects)
      .where(and(eq(projects.id, projectId), eq(projects.companyId, run.companyId)))
    : [];
  if (projectId && !project) return UNRESOLVED_RUN;
  return resolveCoreTrustPreset({
    companyId: run.companyId,
    agent,
    project,
    issue,
    run: { companyId: run.companyId, executionPolicy: row?.executionPolicy },
  });
}

/** The class of Gmail's read-only connector profile, and of the AgentMail read tools. */
export const MAIL_READ_TOOL_CLASS = "mail.read";

/**
 * The class of each connector tool (connector-runtime.ts). A connector tool that
 * is not listed has no class, so a low-trust run carries it only under a
 * boundary that is not low-trust. Sending and delivery are not read classes.
 */
const CONNECTOR_TOOL_CLASSES: Readonly<Record<string, string>> = {
  agentmail_inboxes: MAIL_READ_TOOL_CLASS,
  agentmail_read_thread: MAIL_READ_TOOL_CLASS,
};

function allowedClasses(trust: Extract<TrustPresetResolution, { kind: "low_trust_review" }>): readonly string[] {
  return trust.boundary.allowedToolClasses ?? [];
}

/**
 * The class a company connection carries, or null when it has none, and whether
 * the class reaches only the connection's read tools.
 *
 * - The run-bound GitHub bot connection: `github.pr.read`, with its review tools.
 * - A connection that declares a class in `config.lowTrustToolClass`: that class,
 *   read tools only. The declaration is the deployment's, set by whoever manages
 *   the connection; Core names no deployment's connection.
 * - A Gmail connection of the read-only connector profile: `mail.read`, read tools only.
 */
export function connectionToolClass(
  connection: { id: string; config?: unknown },
  githubBotConnectionIds: ReadonlySet<string>,
): { toolClass: string; readToolsOnly: boolean } | null {
  if (githubBotConnectionIds.has(connection.id)) return { toolClass: GITHUB_BOT_CONNECTION_TOOL_CLASS, readToolsOnly: false };
  const config = connection.config && typeof connection.config === "object" ? connection.config as Record<string, unknown> : {};
  const declared = typeof config.lowTrustToolClass === "string" ? config.lowTrustToolClass.trim() : "";
  if (declared) return { toolClass: declared, readToolsOnly: true };
  const oauth = config.oauth && typeof config.oauth === "object" ? config.oauth as Record<string, unknown> : {};
  return oauth.connectorProfile === "gmail.read" ? { toolClass: MAIL_READ_TOOL_CLASS, readToolsOnly: true } : null;
}

/**
 * Whether a run on this trust may carry a company connection. A trusted run
 * keeps every connection. Any other resolution keeps a connection only when
 * the boundary names that connection's class.
 */
export function connectionAllowedForTrust(
  trust: TrustPresetResolution,
  connection: { id: string; config?: unknown },
  githubBotConnectionIds: ReadonlySet<string>,
): boolean {
  if (trust.kind === "standard") return true;
  if (trust.kind !== "low_trust_review") return false;
  const connectionClass = connectionToolClass(connection, githubBotConnectionIds);
  return connectionClass !== null && allowedClasses(trust).includes(connectionClass.toolClass);
}

/**
 * The risk level of each catalog tool, for a run whose trust is not standard. The
 * effective assignment names tools without their risk, and a trusted run never asks.
 */
export async function catalogRiskLevels(
  db: Pick<Db, "select">,
  trust: TrustPresetResolution,
  companyId: string,
  toolIds: readonly string[],
): Promise<ReadonlyMap<string, string>> {
  if (trust.kind === "standard" || toolIds.length === 0) return new Map();
  const rows = await db.select({ id: toolCatalogEntries.id, riskLevel: toolCatalogEntries.riskLevel }).from(toolCatalogEntries)
    .where(and(eq(toolCatalogEntries.companyId, companyId), inArray(toolCatalogEntries.id, [...toolIds])));
  return new Map(rows.map((row) => [row.id, row.riskLevel]));
}

/**
 * Whether the run may carry one tool of a connection it may carry: under a class
 * that reaches read tools only, a tool whose risk is not `read` stays out.
 */
export function toolAllowedForTrust(
  trust: TrustPresetResolution,
  connection: { id: string; config?: unknown },
  githubBotConnectionIds: ReadonlySet<string>,
  tool: { riskLevel?: string | null },
): boolean {
  if (!connectionAllowedForTrust(trust, connection, githubBotConnectionIds)) return false;
  if (trust.kind === "standard") return true;
  return !connectionToolClass(connection, githubBotConnectionIds)!.readToolsOnly || tool.riskLevel === "read";
}

/** The same rule for a connector tool, which does not travel through the MCP assignment. */
export function connectorToolAllowedForTrust(trust: TrustPresetResolution, toolName: string): boolean {
  if (trust.kind === "standard") return true;
  if (trust.kind !== "low_trust_review") return false;
  const toolClass = CONNECTOR_TOOL_CLASSES[toolName];
  return toolClass !== undefined && allowedClasses(trust).includes(toolClass);
}

/**
 * The class of each outward action of the Paperclip Runner (a card, a deliverable,
 * a task's title or dependencies, feedback). A low-trust run may use one only when
 * its boundary names the class. One table, cheap to rename.
 */
export const RUNNER_ACTION_TOOL_CLASSES: Readonly<Record<string, string>> = {
  request_human_input: "runner.human_input",
  register_deliverable: "runner.deliverable",
  set_task_title: "runner.task_metadata",
  set_dependencies: "runner.task_metadata",
  submit_complaint: "runner.feedback",
  submit_suggestion: "runner.feedback",
};

export function runnerActionAllowedForTrust(trust: TrustPresetResolution, operationId: string): boolean {
  if (trust.kind === "standard") return true;
  if (trust.kind !== "low_trust_review") return false;
  const toolClass = RUNNER_ACTION_TOOL_CLASSES[operationId];
  return toolClass !== undefined && allowedClasses(trust).includes(toolClass);
}
