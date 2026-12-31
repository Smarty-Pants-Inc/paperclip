import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { publishLiveEvent } from "../live-events.js";
import { saveRemoteWorkspace, type RemoteWorkspaceSaveTiming } from "../remote-workspaces.js";
import { WORKSPACE_SAVE_EVENT_TYPE } from "./workspace-save-event.fork.js";

/** Most saves end sooner. A page that is open then reads nothing extra, and shows no word for a blink. */
const TELL_PAGES_AFTER_MS = 1_000;

/** Open pages read the run again, and with it that its files are being saved (execution-projection.ts). */
async function tellPages(run: { db: Db; companyId: string; runId: string }): Promise<void> {
  const [row] = await run.db.select({ agentId: heartbeatRuns.agentId, issueId: heartbeatRuns.issueId, nativeIssueId: heartbeatRuns.nativeIssueId,
    startedAt: heartbeatRuns.startedAt }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, run.runId),
    eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.status, "running")));
  if (row) publishLiveEvent({ companyId: run.companyId, type: "heartbeat.run.status", payload: { runId: run.runId, agentId: row.agentId,
    issueId: row.nativeIssueId ?? row.issueId, status: "running", startedAt: row.startedAt?.toISOString() ?? null, finishedAt: null } });
}

/**
 * Fork: saves the files of a run whose turn is over, and leaves two events in the run: the save began, and how it ended, with
 * the times the save measured. Each try leaves its own pair. The events hold no file contents, path or environment; one that
 * cannot be written changes nothing in the closing. The first names the server that saves, so that a reader can tell a save
 * that still runs from one that ended with its server.
 */
export async function saveWorkspaceAtTurnEnd(run: { db: Db; companyId: string; agentId: string; runId: string },
  save: Omit<Parameters<typeof saveRemoteWorkspace>[0], "db" | "runId" | "timing">): ReturnType<typeof saveRemoteWorkspace> {
  const started = performance.now(), startedAt = new Date().toISOString(), timing: RemoteWorkspaceSaveTiming = {};
  const record = (message: string, payload: Record<string, unknown>, level = "info") => appendHeartbeatRunEvent(run.db, {
    companyId: run.companyId, agentId: run.agentId, runId: run.runId, eventType: WORKSPACE_SAVE_EVENT_TYPE, stream: "system", level,
    message: `workspace save: ${message}`, payload: { schema: "paperclip.workspace-save.v1", ...payload, startedAt },
  }).catch(error => logger.warn({ ...boundedErrorFields(error), runId: run.runId }, "the save of a run's files could not be recorded"));
  const ended = (outcome: "saved" | "unchanged" | "failed") => {
    const durationMs = Math.max(0, Math.round(performance.now() - started));
    // Named one by one: a measure added to the save later does not reach the event unseen.
    const { captureMs, transferMs, uploadMs, publishMs, entries, byteSize } = timing;
    return record(`${outcome} in ${durationMs} ms`, { state: "ended", outcome, durationMs,
      timing: { captureMs, transferMs, uploadMs, publishMs, entries, byteSize } }, outcome === "failed" ? "warn" : "info");
  };
  await record("started", { state: "started", controllerBootId: currentControllerBootId() });
  const slow = setTimeout(() => void tellPages(run).catch(error =>
    logger.warn({ ...boundedErrorFields(error), runId: run.runId }, "open pages could not be told that a run's files are being saved")), TELL_PAGES_AFTER_MS);
  slow.unref();
  let saved: Awaited<ReturnType<typeof saveRemoteWorkspace>>;
  try {
    saved = await saveRemoteWorkspace({ ...save, db: run.db, runId: run.runId, timing });
  } catch (error) {
    await ended("failed");
    throw error;
  } finally {
    clearTimeout(slow);
  }
  await ended(saved.unchanged ? "unchanged" : "saved");
  return saved;
}
