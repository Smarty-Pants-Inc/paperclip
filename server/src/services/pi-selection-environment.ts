import { agents, projects, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { isNativePiAgent, piChatCatalogEnvironmentId } from "../adapters/pi-model-selection.js";
import { environmentService } from "./environments.js";
import { parseIssueExecutionWorkspaceSettings } from "./execution-workspace-policy.js";
import { instanceSettingsService } from "./instance-settings.js";
import { managedSandboxRequired } from "./managed-sandbox-host-floor.js";
import { resolveCoreTrustPreset } from "./trust-preset-resolver.js";

/** Resolve the same catalog for route preflight, chat admission and direct
 * issue writes. Null means local or Kubernetes (no sandbox catalog);
 * undefined is not evidence that a catalog is unnecessary. */
export async function piSelectionEnvironment(
  db: Db,
  issue: { companyId: string; projectId?: string | null; executionPolicy?: unknown; executionWorkspaceSettings?: unknown },
  agent: { id: string; adapterType: string; adapterConfig: unknown; defaultEnvironmentId: string | null },
  submittedEnvironmentId?: string | null,
) {
  if (!isNativePiAgent(agent)) return undefined;
  const settings = await instanceSettingsService(db).getReadOnly();
  if (!settings) return undefined;
  if (settings.general.executionMode === "kubernetes") return null;
  const selected = submittedEnvironmentId !== undefined ? submittedEnvironmentId
    : parseIssueExecutionWorkspaceSettings(issue.executionWorkspaceSettings, { includeEnvironmentId: true })?.environmentId;
  let id = agent.defaultEnvironmentId ?? settings.defaultEnvironmentId;
  if (selected) {
    const { companyId, projectId } = issue;
    const [holder] = await db.select({ companyId: agents.companyId, permissions: agents.permissions }).from(agents)
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agent.id)));
    if (!holder) return undefined;
    const [project] = projectId ? await db.select({
      companyId: projects.companyId, executionWorkspacePolicy: projects.executionWorkspacePolicy,
    }).from(projects).where(and(eq(projects.companyId, companyId), eq(projects.id, projectId))) : [];
    const trust = resolveCoreTrustPreset({ companyId, agent: holder, project, issue });
    if (trust.kind === "denied") return undefined;
    if (trust.kind === "low_trust_review") id = selected;
  }
  const service = environmentService(db);
  let environment = id ? await service.getById(id) : null;
  if (!id || environment?.driver === "local") {
    if (!managedSandboxRequired(settings.experimental)) return !id || environment?.status === "active" ? null : undefined;
    environment = await service.findManagedSandboxEnvironment(issue.companyId);
  }
  return piChatCatalogEnvironmentId(environment, settings);
}
