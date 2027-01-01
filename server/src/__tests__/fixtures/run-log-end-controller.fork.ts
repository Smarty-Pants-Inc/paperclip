// Fork-only. A controller process for run-log-closed-whole.fork.integration.test.ts. It owns one run the way heartbeat does: it takes the
// run's lease, records with the real recorder over the real store and S3 provider, commits each event through the real control-plane
// port before the log gets it, and ends the run with the real completeRun or failRun. Only what follows a run's end elsewhere (the next
// wake, the task's comment, the agent's status) does nothing here. The test drives it over IPC, and can kill it at any moment.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { agents, createDb, heartbeatRuns, nativeRunFinalizations } from "@paperclipai/db";
import { createAgentIdentityRedactor } from "../../services/agent-identity-redaction.js";
import { createHeartbeatRunCompletion, type HeartbeatRunCompletionDependencies } from "../../services/heartbeat/run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "../../services/heartbeat/run-lifecycle.js";
import { createRunLogWriterAuthority } from "../../services/heartbeat/run-log-authority.js";
import { createHeartbeatRunOutput } from "../../services/heartbeat/run-output.js";
import { createHeartbeatRunPreparation } from "../../services/heartbeat/run-preparation.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "../../services/heartbeat/run-state.js";
import { buildEffectiveRunSessionConfigMetadata } from "../../services/heartbeat/workspaces.js";
import { legacyControllerClaim } from "../../services/legacy-controller-lease.js";
import { formatNativeRunLogEvent } from "../../services/native-runtime/native-run-log-export.js";
import { currentNativeControllerIdentity } from "../../services/native-runtime/native-restart-recovery.js";
import { PaperclipControlPlanePort } from "../../services/native-runtime/paperclip-control-plane-port.js";
import { getRunLogStore } from "../../services/run-log-store.js";
import type { PrpEvent } from "../../vendor/paperclip-runner/index.js";

export type EndControllerCommand =
  | { do: "serve"; userId: string }
  | { do: "open writers"; runIds: string[] }
  | { do: "burst"; count: number; first: number; last: number }
  | { do: "drain" }
  | { do: "event"; event: PrpEvent } | { do: "line"; text: string } | { do: "finish" | "fail" };

const { databaseUrl, runId, takeover, exportsEvents, binding, asksInsideWrite = true, endsFailedStart = false, lease: takes = "own" } = JSON.parse(process.env.RUN_LOG_CONTROLLER!) as {
  databaseUrl: string; runId: string; takeover: boolean;
  /** False: the events are committed and never exported, and nothing compares them at the end. A short log is then closed, as before the fix. */
  exportsEvents: boolean;
  /** False: the recorder cannot ask for the lease inside the write that names the log in the run's row. */
  asksInsideWrite?: boolean;
  /** Ends the run with failRun if its log cannot be started, as heartbeat does. */
  endsFailedStart?: boolean;
  /** none: this controller starts its log before the run has any lease. */
  lease?: "own" | "none";
  binding: ConstructorParameters<typeof PaperclipControlPlanePort>[1];
};
const db = createDb(databaseUrl);
const leaseOwner = randomUUID(), { bootId } = await currentNativeControllerIdentity();
const lease = { leaseOwner, controllerBootId: bootId, leaseExpiresAt: new Date(Date.now() + 10 * 60_000) };
// A legacy run keeps its lease in its own row.
const legacy = await db.update(heartbeatRuns).set({ ...legacyControllerClaim("legacy"), controllerLeaseExpiresAt: lease.leaseExpiresAt })
  .where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.runtimeMode, "legacy"))).returning({ id: heartbeatRuns.id });
if (!legacy.length && takes === "own") await db.insert(nativeRunFinalizations).values({ runId, companyId: binding.companyId, issueId: binding.issueId, phase: "observed", ...lease })
  .onConflictDoUpdate({ target: nativeRunFinalizations.runId, set: lease });
const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
const [agent] = await db.select().from(agents).where(eq(agents.id, run!.agentId));

const nothing = async () => undefined as never, getCurrentUserRedactionOptions = async () => ({ enabled: false });
const state = createHeartbeatRunState(db);
const lifecycle = createHeartbeatLifecycle(db, { ...state, ...createHeartbeatRunPreparation(db), getCurrentUserRedactionOptions, budgetHooks: {},
  issuesSvc: { addComment: nothing, listReviewAttention: nothing }, recovery: { escalateStrandedAssignedIssue: nothing },
  companySkills: { completeTestRunForIssue: nothing }, budgets: { getInvocationBlock: nothing }, treeControlSvc: { getActivePauseHoldGate: nothing },
  enqueueWakeup: nothing, getAgentInvokability: async () => ({ invokable: true }), emitTerminalAgentTaskRun: () => undefined,
} as unknown as HeartbeatLifecycleDependencies);
const store = getRunLogStore();
const completion = createHeartbeatRunCompletion(db, { ...state, ...lifecycle, getCurrentUserRedactionOptions, budgetHooks: {}, runLogStore: store,
  classifyAndPersistRunLiveness: async (ended: unknown) => ended, completeSkillTestRunForHeartbeatOutcome: nothing, refreshContinuationSummaryForRun: nothing,
  findRunIssueComment: nothing, findLatestCompletedFinalAgentMessage: nothing,
  finalizeIssueCommentPolicy: async () => ({ outcome: "not_applicable", queuedRun: null }), handleIssueReviewPathDisposition: nothing,
  handleRunLivenessContinuation: nothing, handleSuccessfulRunHandoff: nothing, updateRuntimeState: nothing, scheduleBoundedRetryForRun: nothing,
  scheduleInteractionContinuationInfrastructureRetryIfEligible: nothing, timerClaimWasFirstHeartbeat: () => undefined, releaseIssueExecutionAndPromote: nothing,
  finalizeAgentStatus: nothing, enqueueWakeup: nothing, issuesSvc: { addComment: nothing }, traceStore: { finalize: nothing },
  recovery: { reconcileLegacyContinuation: nothing, reconcileResolvedDependencyWakeBackstop: nothing },
  processRunCancellationSettlements: new Map(), failedProcessRunCancellations: new Map(),
} as unknown as HeartbeatRunCompletionDependencies);

const stop = new AbortController(), identityRedactor = createAgentIdentityRedactor();
const authority = createRunLogWriterAuthority(db, run!, takes === "own" ? leaseOwner : undefined);
const output = createHeartbeatRunOutput(db, { run: run!, runId, issueId: binding.issueId, runLogStore: store, identityRedactor, secretKeys: new Set(),
  appendRunEvent: lifecycle.appendRunEvent, getCurrentUserRedactionOptions, assertWriterAuthority: asksInsideWrite ? authority : check => authority(check),
  deferNativeLogRecovery: takeover, signal: stop.signal });
const recorder = await output.begin(run!).catch(async (error: unknown): Promise<never> => {
  if (endsFailedStart) await end("fail", error);
  await new Promise<void>(resolve => process.send!({ startupError: error instanceof Error ? error.message : String(error) }, () => resolve()));
  process.exit(1);
});
const port = new PaperclipControlPlanePort(db, binding, exportsEvents
  ? { onCommittedEvent: (event, cursor) => recorder.onPersistedNativeLog!(cursor, formatNativeRunLogEvent(event)) } : {});

async function end(outcome: "finish" | "fail", err: unknown = new Error("the provider stopped")) {
  // The executor gives the run up before heartbeat ends it.
  await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: null }).where(eq(nativeRunFinalizations.runId, runId));
  const input = {
    run: run!, agent: agent!, issueId: null, issueRef: null, signal: stop.signal,
    output: exportsEvents ? output : { handle: output.handle, outputProgressState: output.outputProgressState, flushOutputProgress: output.flushOutputProgress,
      settleDeferredLogRecovery: output.settleDeferredLogRecovery, stdoutExcerpt: "", stderrExcerpt: "" },
    session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null, configuredModel: null,
      sessionConfigMetadata: await buildEffectiveRunSessionConfigMetadata({ adapterType: agent!.adapterType, effectiveAdapterConfig: {}, agentRuntimeConfig: {},
        issueOverrides: null, workspaceConfig: null, environment: null, environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] }) },
    readFailureReportSecrets: () => [], configFreshnessResultMetadata: {},
  };
  if (outcome === "finish") return completion.completeRun({ ...input,
    adapterResult: { exitCode: 0, signal: null, timedOut: false, resultJson: { finalResponse: "Done." } }, sessionCodec: getAdapterSessionCodec(agent!.adapterType),
    taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null }, runLedgerScope: {}, currentUserRedactionOptions: { enabled: false },
    providerTraceCapture: false, onProviderTraceFinalized: () => undefined, issueContext: null, onLog: recorder.onLog });
  return completion.failRun({ ...input, runId, err, identityRedactor, requiredWorkspaceRestoreEvidence: null,
    legacyAdapterEntered: false, goalCheckpointSession: { current: null }, previousSessionDisplayId: null, taskSession: null });
}
// Extra executions share the controller process (and its upload budget), not leases or logs.
const writers = [recorder];
let pending: Promise<unknown>[] = [];
async function apply(command: EndControllerCommand): Promise<unknown> {
  switch (command.do) {
    case "serve": {
      // Serve HTTP in the writer's process so a read can start with its remembered tail.
      const { startRunnerApiTestServer } = await import("../helpers/runner-api-server.js");
      const api = await startRunnerApiTestServer({ humanSessions: true, databaseUrl });
      return { apiUrl: api.apiUrl, cookie: await api.humanSession(command.userId) };
    }
    case "open writers": {
      for (const id of command.runIds) {
        const [other] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, id));
        const owner = randomUUID();
        await db.insert(nativeRunFinalizations).values({ runId: id, companyId: other!.companyId, issueId: other!.issueId!,
          phase: "observed", ...lease, leaseOwner: owner });
        const execution = createHeartbeatRunOutput(db, { run: other!, runId: id, issueId: other!.issueId, runLogStore: store,
          identityRedactor: createAgentIdentityRedactor(), secretKeys: new Set(), appendRunEvent: lifecycle.appendRunEvent,
          getCurrentUserRedactionOptions, assertWriterAuthority: createRunLogWriterAuthority(db, other!, owner), signal: stop.signal });
        writers.push(await execution.begin(other!));
      }
      return;
    }
    case "burst": {
      const line = "界".repeat(64 * 1024);
      pending.push(...writers.slice(command.first, command.last).flatMap(writer =>
        Array.from({ length: command.count }, () => writer.onLog("stderr", line))));
      // Admissions can wait independently. The last one can also report overload before the others finish.
      return pending.at(-1);
    }
    case "drain":
      await Promise.all(pending);
      return store.flushInflightMirrors!();
    case "event": return (await port.appendEvent(command.event)).cursor;
    case "line": return recorder.onLog("stderr", command.text);
    default: await end(command.do);
  }
}
process.on("message", ({ id, command }: { id: number; command: EndControllerCommand }) => {
  void apply(command).then(result => { process.send!({ id, result }); }, error => { process.send!({ id, error: String(error?.stack ?? error) }); });
});
process.on("disconnect", () => process.exit(0));
process.send!({ ready: true });
