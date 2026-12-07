import { and, eq, lte, or, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { issueExecutionWorkspaceSettingsSchema } from "@paperclipai/shared";
import { buildEffectiveRunSessionConfigMetadata, readConfigFingerprintFromSessionParams, type resolveTaskSessionConfigFreshness } from "./workspaces.js";
import type { HeartbeatSessionPreparationInput } from "./session-preparation.js";

type SessionMetadataInput = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0] & { workspaceConfig: object };
type SessionFreshness = ReturnType<typeof resolveTaskSessionConfigFreshness>;

function hasSoleSmartyConfigChange(
  storedVersion: number | undefined, currentVersion: number,
  freshness: SessionFreshness, wakeSessionResetReason: string | null,
) {
  const nonWakeConfigReasons = freshness.reasons.filter(reason => reason !== wakeSessionResetReason);
  return storedVersion === currentVersion &&
    nonWakeConfigReasons.length === 1 && freshness.changedCategories.length > 0;
}

export function hasRequiredSmartyConfigReset(
  continuableConfigChange: boolean, sessionParams: Record<string, unknown> | null,
  currentVersion: number, freshness: SessionFreshness, wakeSessionResetReason: string | null,
) {
  const storedSessionConfig = readConfigFingerprintFromSessionParams(sessionParams);
  const keep = continuableConfigChange && hasSoleSmartyConfigChange(
    storedSessionConfig?.version, currentVersion, freshness, wakeSessionResetReason);
  return freshness.reasons.some(reason => reason !== wakeSessionResetReason && !keep);
}

export async function carrySmartyWorkspaceConfig(
  db: Db, input: HeartbeatSessionPreparationInput, continuousPi: boolean,
  sessionConfigFreshness: SessionFreshness, sessionConfigMetadataInput: SessionMetadataInput,
  currentVersion: number, wakeSessionResetReason: string | null,
) {
  const { run, agent } = input;
  const { context, issueRef } = input.task;
  const { taskSession } = input.session;
  const { managedAiRuntime } = input.config;
  const { requestedExecutionWorkspaceMode, effectiveExecutionWorkspaceMode, projectExecutionWorkspacePolicy, issueExecutionWorkspaceSettings, reusableExistingExecutionWorkspace } = input.workspace;
  const storedConfig = taskSession ? readConfigFingerprintFromSessionParams(taskSession.sessionParamsJson) : null;
  let workspaceConfigCarry: "issueSettings.mode" | "projectPolicy.allowIssueOverride" | undefined;
  // Matching rows never enter this block. Name all workspaceConfig refusals,
  // but consult the previous-release carry ONLY for a sole workspaceConfig
  // reset. Every save still uses Paperclip's unchanged current fingerprint.
  if (agent.adapterType === "paperclip_runner" && continuousPi && taskSession &&
      sessionConfigFreshness.reset && sessionConfigFreshness.changedCategories.includes("workspaceConfig")) {
    const carryEligible = hasSoleSmartyConfigChange(
      storedConfig?.version, currentVersion, sessionConfigFreshness, wakeSessionResetReason) &&
      sessionConfigFreshness.reasons.length === 1 &&
      sessionConfigFreshness.changedCategories.length === 1 && sessionConfigFreshness.changedCategories[0] === "workspaceConfig" &&
      context.explicitFreshSession !== true && context.conversationReset !== true;
    let cause = "workspaceConfig";
    const storedIdentity = taskSession.sessionParamsJson?.paperclipAiCredentialIdentity;
    const sameCredentialIdentity = managedAiRuntime
      ? storedIdentity === managedAiRuntime.sessionIdentity : storedIdentity == null;
    if (!sameCredentialIdentity) cause = "paperclipAiCredentialIdentity";
    else if (reusableExistingExecutionWorkspace && reusableExistingExecutionWorkspace.mode !== requestedExecutionWorkspaceMode) cause = "requestedMode";
    else if (reusableExistingExecutionWorkspace && reusableExistingExecutionWorkspace.mode !== effectiveExecutionWorkspaceMode) cause = "effectiveMode";
    // Binding writes the realized mode. A person's reverse edit (even if a
    // policy still requests isolation) must not masquerade as that write.
    else if (reusableExistingExecutionWorkspace && issueExecutionWorkspaceSettings?.mode !== reusableExistingExecutionWorkspace.mode) cause = "issueSettings.mode";
    else if (!input.workspace.requestedShouldReuseExisting || !reusableExistingExecutionWorkspace) cause = "executionWorkspaceId";
    else if (carryEligible) {
      const [previous] = taskSession.lastRunId && taskSession.lastRunId !== run.id && issueRef
        ? await db.select({ context: heartbeatRuns.contextSnapshot }).from(heartbeatRuns).where(and(
          eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id),
          eq(heartbeatRuns.id, taskSession.lastRunId), lte(heartbeatRuns.createdAt, run.createdAt),
          or(eq(heartbeatRuns.issueId, issueRef.id), eq(heartbeatRuns.nativeIssueId, issueRef.id),
            sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${issueRef.id}`),
        )).limit(1) : [];
      if (previous?.context?.executionWorkspaceId !== reusableExistingExecutionWorkspace.id) cause = "executionWorkspaceId";
      else {
        // The closed mode set comes from Paperclip's schema, with the known
        // shared -> realized transition first. Change ONLY issueSettings.mode;
        // a policy edit or any other settings edit cannot pass this hash proof.
        const modes = issueExecutionWorkspaceSettingsSchema.shape.mode.unwrap().options;
        for (const mode of ["shared_workspace", ...modes.filter(mode => mode !== "shared_workspace")]) {
          if (mode === issueExecutionWorkspaceSettings?.mode) continue;
          const candidate = await buildEffectiveRunSessionConfigMetadata({ ...sessionConfigMetadataInput,
            workspaceConfig: { ...sessionConfigMetadataInput.workspaceConfig,
              issueSettings: { ...issueExecutionWorkspaceSettings, mode } },
          });
          if (candidate.categoryFingerprints.workspaceConfig === storedConfig?.categoryFingerprints.workspaceConfig) {
            workspaceConfigCarry = "issueSettings.mode";
            sessionConfigFreshness.reset = false;
            sessionConfigFreshness.reasons.length = 0;
            break;
          }
        }
        // Reconstruct ONLY this optional boolean, independently of the mode
        // candidates above: mixed policy/settings changes must still reset.
        for (const allowIssueOverride of [undefined, false, true]) {
          if (workspaceConfigCarry || allowIssueOverride === projectExecutionWorkspacePolicy?.allowIssueOverride) continue;
          const projectPolicy = { ...projectExecutionWorkspacePolicy, allowIssueOverride };
          if (allowIssueOverride === undefined) delete projectPolicy.allowIssueOverride;
          const candidate = await buildEffectiveRunSessionConfigMetadata({ ...sessionConfigMetadataInput,
            workspaceConfig: { ...sessionConfigMetadataInput.workspaceConfig, projectPolicy },
          });
          if (candidate.categoryFingerprints.workspaceConfig === storedConfig?.categoryFingerprints.workspaceConfig) {
            workspaceConfigCarry = "projectPolicy.allowIssueOverride";
            sessionConfigFreshness.reset = false;
            sessionConfigFreshness.reasons.length = 0;
            break;
          }
        }
      }
    }
    // Hashes cannot tell which unmatched policy/settings key changed. Name the
    // unproven category rather than inventing a field diff or exposing values.
    if (!workspaceConfigCarry) sessionConfigFreshness.reasons.push(`continuous_pi_workspace_config_changed:${cause}`);
  }
  return workspaceConfigCarry;
}
