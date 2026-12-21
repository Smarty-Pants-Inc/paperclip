// Fork: a board Resume names a specific conversation, not the task pointer a newer Retry wrote.
import { and, eq, lte, or, sql } from "drizzle-orm";
import { agentWakeupRequests, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { runContentDeleted } from "../tool-access/connections/run-session-reset.js";
import { isNativeSessionId } from "../native-runtime/native-session-resume.js";
import { managedAiTaskSessionCompatible, readsAreCounted, runsAsPortableTask } from "../managed-ai-session-personal-use.js";
import type { HeartbeatSessionPreparationInput } from "./session-preparation.js";
import type { EffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { SelectedCheckpointRefused, SELECTED_CONFIG_REFUSED } from "../native-runtime/native-checkpoint-resume-stop.js";

export const SELECTED_RUN_MISMATCH = "the selected run does not belong to this task or conversation";

/** Never use the caller's display id, credential or session params as proof. */
export async function selectedNativeSession(db: Db, input: HeartbeatSessionPreparationInput,
  sourceRunId: string, current: EffectiveRunSessionConfigMetadata) {
  const { agent, run, task: { issueRef }, config: { managedAiRuntime, responsibleUserId } } = input;
  if (!issueRef || !isNativeSessionId(sourceRunId)) return null;
  const [source] = await db.select({
    mode: heartbeatRuns.runtimeMode, nativeId: heartbeatRuns.nativeSessionId, person: heartbeatRuns.responsibleUserId,
    fingerprint: sql<string | null>`${heartbeatRuns.resultJson}#>>'{configFreshness,session,nextFingerprint}'`,
    account: sql<string | null>`${heartbeatRuns.contextSnapshot}#>>'{aiConnection,sessionIdentity}'`,
  }).from(heartbeatRuns).innerJoin(issues, and(eq(issues.companyId, agent.companyId), eq(issues.id, issueRef.id)))
    .where(and(eq(heartbeatRuns.companyId, agent.companyId), eq(heartbeatRuns.agentId, agent.id),
      eq(heartbeatRuns.id, sourceRunId), lte(heartbeatRuns.finishedAt, run.createdAt),
      or(and(eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.nativeIssueId, issueRef.id)),
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.issueId, issueRef.id),
          eq(heartbeatRuns.errorCode, "process_lost"))),
      sql`coalesce(${heartbeatRuns.contextSnapshot}->>'conversationSessionGeneration','0') = ${issues.conversationSessionGeneration}::text`,
      sql`exists (select 1 from ${agentWakeupRequests} w where w.company_id = ${agent.companyId} and w.agent_id = ${agent.id}
        and w.run_id = ${run.id} and w.requested_by_actor_type = 'user' and w.requested_by_actor_id = ${responsibleUserId ?? null}
        and w.payload->>'manualUserWake' = 'true' and w.payload->>'resumeFromRunId' = ${sourceRunId})`));
  if (!source) return null;
  // A Runner lost during preparation is still legacy. Its display label is not a
  // checkpoint, nor is this a foreign task: refuse rather than resetting its writer.
  if (source.mode !== "native") throw new SelectedCheckpointRefused();
  if (!responsibleUserId || source.person !== responsibleUserId) throw new SelectedCheckpointRefused(SELECTED_CONFIG_REFUSED);
  if (!isNativeSessionId(source.nativeId) || await runContentDeleted(db, agent.companyId, sourceRunId)) throw new SelectedCheckpointRefused();
  // Do not borrow another conversation's fingerprint, credential or shared-audience history.
  if (source.fingerprint !== current.fingerprint) throw new SelectedCheckpointRefused(SELECTED_CONFIG_REFUSED);
  const accountMatches = managedAiRuntime ? (await managedAiTaskSessionCompatible(db, {
    companyId: agent.companyId, agentId: agent.id, responsibleUserId, managedAiRuntime,
    nativeSessionId: source.nativeId, lastRunId: sourceRunId, explicitResume: { runId: sourceRunId },
    sessionParams: { paperclipAiCredentialIdentity: source.account }, readsCounted: readsAreCounted(agent.adapterType),
    portableTask: runsAsPortableTask(agent.adapterType, input.environment.selectedEnvironmentForConfig?.driver),
  })).compatible : source.account === null;
  if (!accountMatches) throw new SelectedCheckpointRefused(SELECTED_CONFIG_REFUSED);
  return { sourceRunId, nativeId: source.nativeId };
}
