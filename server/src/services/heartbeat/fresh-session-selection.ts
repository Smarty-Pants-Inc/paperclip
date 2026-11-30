// Ours: capture only under admission; diagnose only after it commits.
import type { Db, heartbeatRuns } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";
import { logger } from "../../middleware/logger.js";
import { deriveTaskKey } from "./run-preparation.js";
import { describeFreshSessionSelection, persistFreshSessionSelection } from "./session-continuity.js";

type SelectionInput = Parameters<typeof describeFreshSessionSelection>[1];

// Process-local loss count accompanies each best-effort drop warning; no retry,
// poller, or durable execution state is created for optional diagnostic work.
let freshSessionNameDrops = 0;

export function createFreshSessionSelection(db: Db, input: {
  session: { configFreshness?: Record<string, unknown> };
}, run: Pick<typeof heartbeatRuns.$inferSelect, "id">,
  agent: { companyId: string; id: string; adapterType: string },
  context: Record<string, unknown>, issueRef: { id: string }, taskResumeSessionId: string | null,
) {
    const freshSelection: { input?: Parameters<typeof describeFreshSessionSelection>[1]; nativeSessionId?: string } = {};
  return {
    capture(lockedRun: SelectionInput["run"], previousNativeRun: unknown | null,
      nativeResumeCheckpoint: unknown | null, lockedProfile: Record<string, unknown>,
      persistedNativeExecutionInput: unknown | null, persistedNativeSessionId: string) {
      // Capture selection inputs only. The diagnostic's history reads must not
      // extend this run lock or participate in the admission transaction.
      freshSelection.input = {
        run: lockedRun, taskKey: deriveTaskKey(context, null) ?? issueRef.id,
        adapterType: agent.adapterType, taskResumeSessionId,
        previousNativeRunFound: previousNativeRun !== null,
        hasCheckpoint: nativeResumeCheckpoint !== null || lockedProfile.sessionCheckpoint != null,
        persistedInput: persistedNativeExecutionInput !== null,
        configFreshness: input.session.configFreshness,
      };
      freshSelection.nativeSessionId = persistedNativeSessionId;
    },
    returningStatementTime(write: (fields: { at: SQL<string> }) => Promise<{ at: string }[]>) {
      return write({ at: sql<string>`statement_timestamp()::text` });
    },
    recordedAt(selectionWrite: { at: string }) {
      freshSelection.input!.selectionRecordedAt = selectionWrite!.at;
    },
    dispatch() {
    // Admission has committed. Detached naming must not delay dispatch; a failed
    // read/write cannot undo selection or leave its transaction aborted.
    void (async () => {
    try {
      const sessionContinuity = freshSelection.input
        ? await describeFreshSessionSelection(db, freshSelection.input) : null;
      if (sessionContinuity) await persistFreshSessionSelection(db, {
        companyId: agent.companyId, agentId: agent.id, issueId: issueRef.id, runId: run.id,
        nativeSessionId: freshSelection.nativeSessionId!, continuity: sessionContinuity,
      });
    } catch (err) {
      logger.warn({ err, runId: run.id, issueId: issueRef.id,
        diagnosticOutcome: "dropped", freshSessionNameDrops: ++freshSessionNameDrops },
        "Could not describe NAMED fresh-session selection; continuing without sessionContinuity");
    } finally {
      logger.debug({ runId: run.id }, "Fresh-session diagnostic settled");
    }
    })();
    },
  };
}
