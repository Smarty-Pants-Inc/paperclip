import { RUN_STARTUP_STAGES, type HeartbeatRunStartupStageEvent, type RunStartupStage } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { publishLiveEvent } from "./live-events.js";

/**
 * Process-local startup step of each executing run, for the board's live
 * status line. Like the runtime status store it is never persisted: a server
 * restart, the agent turn starting, or the run ending clears it.
 *
 * Stages come from the steps Core already times. One table maps step names to
 * stages, so the timing spans and the stage the board shows cannot drift apart.
 */
const STAGE_BY_STEP: ReadonlyMap<string, RunStartupStage> = new Map([
  ["heartbeat.prepare.workspace_environment_acquire", "starting_environment"],
  ["heartbeat.prepare.workspace_environment_realize", "preparing_workspace"],
  ["native.controller.state_migration", "restoring_session"],
  ["native.controller.backend_setup", "connecting_tools"],
  ["runner.session.startup", "starting_agent"],
]);

/**
 * Steps that end startup: the agent's turn has begun. The submit and
 * first-activity spans back up `agent.turn` for a run that attaches to a turn
 * already in flight, so a stale startup stage never covers agent work.
 */
const STARTUP_END_STEPS: ReadonlySet<string> = new Set([
  "agent.turn",
  "runner.turn.submit",
  "provider.time_to_first_agent_event",
  "task.time_to_first_agent_activity",
]);

const STAGE_ORDER = new Map(RUN_STARTUP_STAGES.map((stage, index) => [stage, index]));

/** Bounds a store that a crashed executor might never clear. */
export const MAX_TRACKED_RUN_STARTUPS = 512;
export const RUN_STARTUP_STAGE_TTL_MS = 60 * 60_000;

interface RunStartupEntry {
  companyId: string;
  agentId: string;
  issueId: string | null;
  /** Null once the agent's turn has started; the attempt keeps its resume flag. */
  stage: RunStartupStage | null;
  /**
   * A stage the run's environment plugin reported during one of its task
   * operations. It shows instead of Core's stage until that operation returns,
   * and may name an earlier stage (a stopped machine starting during submit).
   */
  pluginStage: RunStartupStage | null;
  sessionResumed: boolean;
  updatedAt: Date;
}

const entriesByRunId = new Map<string, RunStartupEntry>();

/** Plugin task operations in flight, by plugin and task: the only time a plugin may report. */
const pluginWindows = new Map<string, { runId: string; open: number }>();
const windowKey = (pluginId: string, taskId: string) => `${pluginId}\u0000${taskId}`;
/** The same for acquire calls in flight, by either id of the call. A report must also come from inside a call for that run. */
const acquireWindows: typeof pluginWindows = new Map();

function shownStage(entry: RunStartupEntry): RunStartupStage | null {
  return entry.stage === null ? null : entry.pluginStage ?? entry.stage;
}

export function runStartupStageForStep(stepName: string): RunStartupStage | "started" | null {
  const mapped = STAGE_BY_STEP.get(stepName);
  if (mapped) return mapped;
  if (STARTUP_END_STEPS.has(stepName)) return "started";
  // Any other host preparation step is general setup. It never moves a run
  // back, so the steps Core runs after the environment keep the later stage.
  return stepName.startsWith("heartbeat.prepare.") ? "getting_ready" : null;
}

function publish(runId: string, entry: RunStartupEntry, stage: RunStartupStage | null = shownStage(entry),
  updatedAt: Date = entry.updatedAt) {
  const payload: HeartbeatRunStartupStageEvent = {
    runId, agentId: entry.agentId, issueId: entry.issueId, stage, sessionResumed: entry.sessionResumed,
    updatedAt: updatedAt.toISOString(),
  };
  // Listeners run synchronously. The stage is display only, so a failing
  // listener must never interrupt the run step or agent event that moved it.
  // It is never stored, so it does not wait for a commit: workspace preparation runs inside a
  // source-lock transaction, and waiting held "starting_environment" back for the whole acquisition.
  try {
    publishLiveEvent({ companyId: entry.companyId, type: "heartbeat.run.startup_stage", payload: { ...payload } },
      undefined, { waitForCommit: false });
  } catch (err) {
    logger.warn({ runId, stage, err }, "run startup stage notification failed");
  }
}

/**
 * Starts tracking one execution attempt of a run. A new attempt of the same
 * run starts over, because its startup repeats every step.
 */
export function beginRunStartupStages(run: { id: string; companyId: string; agentId: string; issueId: string | null }) {
  if (!entriesByRunId.has(run.id) && entriesByRunId.size >= MAX_TRACKED_RUN_STARTUPS) {
    const oldest = entriesByRunId.keys().next().value;
    if (oldest !== undefined) entriesByRunId.delete(oldest);
  }
  entriesByRunId.delete(run.id);
  const entry: RunStartupEntry = {
    companyId: run.companyId, agentId: run.agentId, issueId: run.issueId,
    stage: "getting_ready", pluginStage: null, sessionResumed: false, updatedAt: new Date(),
  };
  entriesByRunId.set(run.id, entry);
  publish(run.id, entry);
}

/** Records that a timed step began. Unknown runs and earlier stages are ignored. */
export function noteRunStartupStep(runId: string, stepName: string) {
  const entry = entriesByRunId.get(runId);
  if (!entry || entry.stage === null) return;
  const next = runStartupStageForStep(stepName);
  if (next === null) return;
  if (next === "started") {
    endRunStartup(runId);
    return;
  }
  if ((STAGE_ORDER.get(next) ?? -1) <= (STAGE_ORDER.get(entry.stage) ?? -1)) return;
  const shown = shownStage(entry);
  entry.stage = next;
  entry.updatedAt = new Date();
  if (shownStage(entry) !== shown) publish(runId, entry);
}

/** The provider confirmed it resumed a saved session for this run. */
export function noteRunStartupSessionResumed(runId: string) {
  const entry = entriesByRunId.get(runId);
  if (!entry || entry.sessionResumed) return;
  entry.sessionResumed = true;
  entry.updatedAt = new Date();
  publish(runId, entry);
}

/**
 * Ends startup because the agent is working: its turn started (native), or a
 * direct adapter took over the execution. The attempt keeps its resume flag,
 * so a later read still reports a confirmed resumed session.
 */
export function endRunStartup(runId: string) {
  const entry = entriesByRunId.get(runId);
  if (!entry || entry.stage === null) return;
  entry.stage = null;
  entry.pluginStage = null;
  entry.updatedAt = new Date();
  publish(runId, entry);
}

/** Forgets the execution attempt once it ends. */
export function finishRunStartupStages(runId: string) {
  const entry = entriesByRunId.get(runId);
  if (!entry) return;
  entriesByRunId.delete(runId);
  if (entry.stage !== null) publish(runId, entry, null, new Date());
}

/**
 * Opens the window in which a plugin may report a stage for one of its tasks:
 * the duration of one environment task operation for a run. Call the returned
 * function when the operation returns; the run's own stage then shows again.
 */
export function openPluginStartupWindow(pluginId: string, taskId: string, runId: string): () => void {
  return openWindow(pluginWindows, pluginId, taskId, runId);
}

function openWindow(windows: typeof pluginWindows, pluginId: string, taskId: string, runId: string): () => void {
  const key = windowKey(pluginId, taskId);
  const slot = windows.get(key);
  if (slot && slot.runId === runId) slot.open += 1;
  else windows.set(key, { runId, open: 1 });
  let closed = false;
  return () => {
    if (closed) return;
    closed = true;
    const current = windows.get(key);
    if (!current || current.runId !== runId) return;
    current.open -= 1;
    if (current.open > 0) return;
    windows.delete(key);
    const entry = entriesByRunId.get(runId);
    if (!entry || entry.pluginStage === null) return;
    const shown = shownStage(entry);
    entry.pluginStage = null;
    entry.updatedAt = new Date();
    if (shownStage(entry) !== shown) publish(runId, entry);
  };
}

/**
 * Fork: opens the plugin startup-stage reporting window around an
 * environmentAcquireLease call for a run. An acquire call has no task id, so a
 * plugin may name either the call's runId or its creationOperationId; both
 * windows point at the same run and close together. Login allocations and
 * ad-hoc calls without a run never get a window. One plugin process serves
 * many acquisitions at once, so the ids alone don't admit a report: see
 * `reportPluginStartupStage`.
 */
export function openPluginAcquireStartupWindow(
  pluginId: string,
  call: { runId: string | null; creationOperationId: string | null; purpose?: "run" | "login" },
): () => void {
  if (!call.runId || call.purpose === "login") return () => {};
  const closers = [openWindow(acquireWindows, pluginId, call.runId, call.runId)];
  if (call.creationOperationId && call.creationOperationId !== call.runId) {
    closers.push(openWindow(acquireWindows, pluginId, call.creationOperationId, call.runId));
  }
  let closed = false;
  return () => {
    if (closed) return;
    closed = true;
    for (const close of closers.reverse()) close();
  };
}

/**
 * A plugin reports the stage of its task. Accepted only inside an open window
 * for that plugin and task, and only before the run's agent turn starts.
 *
 * Fork: `call` is the host's own record of the call that the report arrived
 * from; the plugin can't set it. A report from an acquire call finds only the
 * window of that acquire, for the same run. A report from a task operation
 * finds only that task. Both must be of the run's own company, so one plugin
 * process that serves many runs at once can't change another run's display. A
 * report from outside any call has no record and keeps the window's rule alone.
 */
export function reportPluginStartupStage(pluginId: string, taskId: string, stage: RunStartupStage,
  call?: { companyId: string; runId?: string; taskId?: string }): boolean {
  if (!STAGE_ORDER.has(stage)) return false;
  const slot = (call?.runId === undefined ? pluginWindows : acquireWindows).get(windowKey(pluginId, taskId));
  if (!slot || (call?.runId ?? slot.runId) !== slot.runId || (call?.taskId ?? taskId) !== taskId) return false;
  const entry = entriesByRunId.get(slot.runId);
  if (!entry || entry.stage === null || (call && entry.companyId !== call.companyId)) return false;
  const shown = shownStage(entry);
  entry.pluginStage = stage;
  entry.updatedAt = new Date();
  if (shownStage(entry) !== shown) publish(slot.runId, entry);
  return true;
}

export function getRunStartupStage(
  runId: string,
  expected: { companyId?: string | null; agentId?: string | null; now?: Date } = {},
): { stage: RunStartupStage | null; sessionResumed: boolean } | null {
  const entry = entriesByRunId.get(runId);
  if (!entry) return null;
  const now = expected.now ?? new Date();
  // Only a shown stage can go stale; a started attempt keeps its resume flag
  // until the attempt ends (or the store's size bound evicts it).
  if (entry.stage !== null && now.getTime() - entry.updatedAt.getTime() > RUN_STARTUP_STAGE_TTL_MS) {
    entriesByRunId.delete(runId);
    return null;
  }
  if (expected.companyId != null && entry.companyId !== expected.companyId) return null;
  if (expected.agentId != null && entry.agentId !== expected.agentId) return null;
  return { stage: shownStage(entry), sessionResumed: entry.sessionResumed };
}

/** Forgets a run without publishing, e.g. once a terminal status is observed. */
export function clearRunStartupStage(runId: string) {
  entriesByRunId.delete(runId);
}

export function clearAllRunStartupStages() {
  entriesByRunId.clear();
  pluginWindows.clear();
  acquireWindows.clear();
}
