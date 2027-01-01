import { agents, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { createRunDispatch } from "../../modules/run-dispatch/index.js";
import { createWakeQueue, type PostCommitEffect, type WakeQueueDeps } from "../../modules/wake-queue/index.js";
import { environmentRunOrchestrator } from "../../services/environment-run-orchestrator.js";
import { createHeartbeatRunControl, type HeartbeatRunControlDependencies } from "../../services/heartbeat/run-control.js";
import { evaluateAgentInvokabilityFromDb } from "../../services/agent-invokability.js";
import { emitAgentTaskRun } from "../../services/agent-task-run-telemetry.js";
import { budgetService } from "../../services/budgets.js";
import { companySkillService } from "../../services/company-skills.js";
import { filterZombieCoalesceTarget, heartbeatService } from "../../services/heartbeat.js";
import { createHeartbeatAgentStatus } from "../../services/heartbeat/agent-status.js";
import { shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake } from "../../services/heartbeat/queue.js";
import { createHeartbeatRetries, type HeartbeatRetryDependencies } from "../../services/heartbeat/retries.js";
import { createHeartbeatRunCompletion, type HeartbeatRunCompletionDependencies } from "../../services/heartbeat/run-completion.js";
import { createHeartbeatLifecycle, isHeartbeatRunTerminalStatus } from "../../services/heartbeat/run-lifecycle.js";
import { createHeartbeatRunPreparation, mergeCoalescedContextSnapshot, type WakeupOptions } from "../../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState } from "../../services/heartbeat/run-state.js";
import { clearHeartbeatRunRuntimeStatus } from "../../services/heartbeat-run-runtime-status.js";
import { instanceSettingsService, resolveWorktreeRunExecutionActivation } from "../../services/instance-settings.js";
import { issueService } from "../../services/issues.js";
import { issueTreeControlService } from "../../services/issue-tree-control.js";
import { providerTraceStore } from "../../services/provider-trace-store.js";
import { recoveryService } from "../../services/recovery/service.js";
import { reportRunFailure } from "../../services/run-failure-report.js";
import { getRunLogStore } from "../../services/run-log-store.js";
import { secretService } from "../../services/secrets.js";

// Preparation and failure use real service factories. The queue suite uses
// heartbeatService directly, including its private post-commit dispatchers.
export function heartbeatDatabase(db: Db) {
  const heartbeat = heartbeatService(db);
  const state = createHeartbeatRunState(db);
  const preparation = createHeartbeatRunPreparation(db);
  const enqueueWakeup: HeartbeatRunCompletionDependencies["enqueueWakeup"] = (id, options, executionWaitRequestId) =>
    heartbeat.wakeup(id, { ...options, executionWaitRequestId });
  const recovery = recoveryService(db, { enqueueWakeup });
  type Escalation = Parameters<WakeQueueDeps["recovery"]["escalateStrandedRecoveryIssueInPlace"]>[0];
  async function escalationRows(input: Escalation) {
    const [issue] = await db.select().from(issues).where(and(eq(issues.id, input.issue.id), eq(issues.companyId, input.issue.companyId)));
    const [latestRun] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.id, input.latestRun.id), eq(heartbeatRuns.companyId, input.latestRun.companyId)));
    if (!issue || !latestRun) throw new Error("Missing release target");
    return { issue, latestRun, previousStatus: input.previousStatus };
  }
  const wakeQueue = createWakeQueue(db, {
    resolveResponsibleUserId: (input, reader) => preparation.resolveResponsibleUserIdForRunSeed({
      ...input, issueContext: input.issue,
      routineEnvContext: input.routineEnvContext as Awaited<ReturnType<typeof preparation.getRoutineEnvForExecutionIssue>>,
      source: input.source as WakeupOptions["source"], triggerDetail: input.triggerDetail as WakeupOptions["triggerDetail"],
    }, reader),
    getRoutineEnv: (input, reader) => preparation.getRoutineEnvForExecutionIssue(input.companyId, input.issue, reader),
    async resolveSessionBeforeForWakeup({ agentId, companyId, taskKey }, reader) {
      const [agent] = await reader.select().from(agents).where(and(eq(agents.id, agentId), eq(agents.companyId, companyId)));
      return agent ? state.resolveSessionBeforeForWakeup(agent, taskKey, reader) : null;
    },
    wakeAdmissionHelpers: { filterZombieCoalesceTarget, mergeCoalescedContextSnapshot,
      shouldDeferFollowupWakeForSameIssue, shouldQueueFollowupForRunningIssueWake },
    recovery: {
      async escalateStrandedAssignedIssue(input) { await recovery.escalateStrandedAssignedIssue(await escalationRows(input)); },
      async escalateStrandedRecoveryIssueInPlace(input) { await recovery.escalateStrandedRecoveryIssueInPlace(await escalationRows(input)); },
    },
  });
  // Use run control's deferred publication mode. The completion cases have
  // no waiting work; they check the returned effects rather than running
  // a second implementation of the server's private dispatcher here.
  const deferredPostCommitEffects: PostCommitEffect[] = [];
  const releaseIssueExecutionAndPromote: HeartbeatRunCompletionDependencies["releaseIssueExecutionAndPromote"] =
    (run, options) => control.releaseIssueExecutionAndPromote(run, { ...options, deferredPostCommitEffects });
  const settings = instanceSettingsService(db);
  const getCurrentUserRedactionOptions = async () => ({ enabled: (await settings.getGeneral()).censorUsernameInLogs });
  const budgetHooks = { cancelWorkForScope: heartbeat.cancelBudgetScopeWork };
  const companySkills = companySkillService(db);
  const issuesSvc = issueService(db);
  const lifecycle = createHeartbeatLifecycle(db, {
    ...state, ...preparation, budgetHooks, issuesSvc, companySkills, recovery, enqueueWakeup, getCurrentUserRedactionOptions,
    budgets: budgetService(db, budgetHooks), treeControlSvc: issueTreeControlService(db),
    getAgentInvokability: agent => evaluateAgentInvokabilityFromDb(db, agent),
    emitTerminalAgentTaskRun(run, previous, report) {
      if (isHeartbeatRunTerminalStatus(run.status) && run.status !== previous) {
        clearHeartbeatRunRuntimeStatus(run.id);
        void emitAgentTaskRun(db, run);
        void reportRunFailure(db, run, report);
      }
    },
  });
  const { finalizeAgentStatus } = createHeartbeatAgentStatus(db);
  // The scheduled-retry promotion entry points are not used for preparation
  // or completion. Leave their private publisher unbound, not simulated.
  const retryDependencies: Omit<HeartbeatRetryDependencies, "applyRunDispatchPostCommitEffects"> = {
    ...state, ...preparation, ...lifecycle, finalizeAgentStatus, releaseIssueExecutionAndPromote,
    runDispatch: createRunDispatch(db), getAgentInvokability: agent => evaluateAgentInvokabilityFromDb(db, agent),
    async getWorktreeExecutionCutoff() {
      const activation = resolveWorktreeRunExecutionActivation(await settings.getExperimental(), process.env.PAPERCLIP_INSTANCE_ID ?? null);
      return activation.armed ? new Date(activation.cutoff) : null;
    },
  };
  const retries = createHeartbeatRetries(db, retryDependencies as HeartbeatRetryDependencies);
  const settlements = { processRunCancellationSettlements: new Map(), failedProcessRunCancellations: new Map() };
  const controlDependencies: Omit<HeartbeatRunControlDependencies, "applyWakeQueuePostCommitEffects"> = {
    ...state, ...lifecycle, ...retries, ...settlements, finalizeAgentStatus, enqueueWakeup, wakeQueue, options: {},
    envOrchestrator: environmentRunOrchestrator(db), activeRunExecutions: new Set(),
    getSchedulingSuppression: heartbeat.resolveSchedulingSuppression,
    sweepPendingCleanupLeases: heartbeat.sweepPendingCleanupLeases,
    async startNextQueuedRunForAgent(agentId) {
      const agent = await state.getAgent(agentId);
      if (!agent) throw new Error("Missing queued agent");
      return heartbeat.resumeQueuedRunsForAgent(agent.companyId, agentId);
    },
  };
  const control = createHeartbeatRunControl(db, controlDependencies as HeartbeatRunControlDependencies);
  const runLogStore = getRunLogStore();
  const completion = createHeartbeatRunCompletion(db, {
    ...state, ...lifecycle, ...retries, releaseIssueExecutionAndPromote, finalizeAgentStatus, enqueueWakeup, issuesSvc,
    recovery, getCurrentUserRedactionOptions, budgetHooks, runLogStore, traceStore: providerTraceStore(db),
    ...settlements,
  });
  return { deferredPostCommitEffects, completion, getCurrentUserRedactionOptions, runLogStore,
    services: { companySkills, secretsSvc: secretService(db), appendRunEvent: lifecycle.appendRunEvent,
      finalizeAiConnectionBusyDeferral: retries.finalizeAiConnectionBusyDeferral } };
}
