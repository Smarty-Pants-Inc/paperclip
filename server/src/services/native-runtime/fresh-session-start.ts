// Ours: named-start hooks share the port's existing marker transaction and lock.
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type issues, type Db } from "@paperclipai/db";
import { logger } from "../../middleware/logger.js";
import type { ActivityPublication } from "../activity-log.js";
import { writeFreshSessionMarker } from "./fresh-session-notice.js";
import { lastTurnWasNotSaved, unsavedLastTurnReason } from "./unsaved-last-turn.fork.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];

function record(value: unknown): Record<string, unknown> {
  return typeof value === "object" && value !== null && !Array.isArray(value)
    ? value as Record<string, unknown>
    : {};
}

export function createFreshSessionStartNotice(db: Db, binding: {
  companyId: string; issueId: string; runId: string; agentId: string;
}) {
      let namedFresh = false;
      let freshContinuity: Record<string, unknown> = {};
  return {
    observe(run: typeof heartbeatRuns.$inferSelect | undefined) {
        freshContinuity = record(record(run?.runnerProfileJson).sessionContinuity);
        namedFresh = freshContinuity.freshWithPriorConversation === true;
    },
    mayWrite(persisted: { disposition: string }) {
      return (persisted.disposition === "committed" || namedFresh);
    },
    async write(tx: Transaction, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect,
      prior: { id: string } | undefined, legacy: () => Promise<void>,
      onPublication: (publication: ActivityPublication | null) => void,
    ): Promise<void> {
      // A first-turn import bootstraps a new Runner but the provider reopened
      // the existing conversation. Do not announce a reset on the task.
      if (run.runnerProfileJson?.historyRecovery === "store" && run.runnerProfileJson.historyFirstTurn) return;
      // Unnamed starts keep Paperclip's byte-unchanged writer; named starts use
      // v6's shared writer. Both run under the caller's same issue lock/transaction.
      // Fork: the saved conversation was selected and lost only at the start of the program, so the selection named nothing.
      // Where the last turn could not be saved, that is the reason, and the person reads it here too.
      const unsaved = namedFresh || prior === undefined ? null : await lastTurnWasNotSaved(tx as unknown as Db, {
        companyId: run.companyId, agentId: run.agentId, issueId: issue.id, before: run.createdAt });
      if (!namedFresh && !unsaved) return legacy();
        let publication: ActivityPublication | null = null;
          publication = await writeFreshSessionMarker(tx, { issue, run, mayInsert: Boolean(prior || namedFresh),
            ...(unsaved ? { reason: unsavedLastTurnReason(unsaved) } : {}) });
      onPublication(publication);
    },
    async warn(err: unknown) {
        // A read may fail before the marker transaction reaches the run. Recover
        // its durable selection name for the warning only; diagnostics are best effort too.
        if (!namedFresh) {
          try {
            const [run] = await db.select({ runnerProfileJson: heartbeatRuns.runnerProfileJson })
              .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, binding.companyId),
                eq(heartbeatRuns.id, binding.runId)));
            freshContinuity = record(record(run?.runnerProfileJson).sessionContinuity);
            namedFresh = freshContinuity.freshWithPriorConversation === true;
          } catch { /* A failed diagnostic read must not fail the committed start. */ }
        }
        logger.warn({ err, runId: binding.runId, issueId: binding.issueId,
          namedFresh, reason: freshContinuity.reason }, namedFresh
          ? "Could not record NAMED fresh-session marker; continuing after committed session.started"
          : "Could not record fresh-session marker; continuing after committed session.started");
    },
  };
}
