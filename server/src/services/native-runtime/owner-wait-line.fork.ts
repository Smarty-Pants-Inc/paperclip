import { and, desc, eq } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { noteRunWaitsForSave } from "../run-startup-stage.js";
import { NATIVE_RETAINED_OWNER_WAIT } from "./native-recovery-wait-codes.js";

type WaitingRun = { companyId: string; agentId: string; runId: string };
const EVENT = "native.runner_connection";
/** What the person reads while a turn waits until the one before it is saved: by this server, or by another that holds it. */
export const SAVE_WAIT_MESSAGES = {
  saving_last_turn: "The last turn of this conversation is not saved yet. This turn starts once it is.",
  restored: "The last turn of this conversation is saved.",
  save_not_finished: "The last turn of this conversation could not be saved in time.",
} as const;
export type SaveWaitState = keyof typeof SAVE_WAIT_MESSAGES;

/** Fork: the chat's status line. While files are prepared the run is not native yet and the page reads its startup stage; later
 * it reads this event. A page that does not know a state draws nothing. */
export async function writeSaveWait(db: Db, run: WaitingRun, state: SaveWaitState): Promise<void> {
  noteRunWaitsForSave(run.runId, state === "saving_last_turn");
  await appendHeartbeatRunEvent(db, { ...run, eventType: EVENT, stream: "system", level: state === "restored" ? "info" : "warn",
    message: SAVE_WAIT_MESSAGES[state], payload: { state } });
}

async function saysItWaits(db: Db, run: WaitingRun): Promise<boolean> {
  const [last] = await db.select({ payload: heartbeatRunEvents.payload }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, run.companyId), eq(heartbeatRunEvents.runId, run.runId), eq(heartbeatRunEvents.eventType, EVENT)))
    .orderBy(desc(heartbeatRunEvents.seq)).limit(1);
  return last?.payload?.state === "saving_last_turn";
}

export const ownerWaitLine = { afterMs: 5_000 };

/** The run waits for the server that still holds its conversation, and asks again every few seconds. The person reads so once,
 * after the first five seconds, whichever server asks then. */
export function sayOwnerWait(db: Db, run: WaitingRun, since: number): void {
  setTimeout(() => {
    void (async () => {
      const [waits] = await db.select({ phase: nativeRunFinalizations.phase, code: nativeRunFinalizations.failureCode, status: heartbeatRuns.status })
        .from(nativeRunFinalizations).innerJoin(heartbeatRuns, eq(heartbeatRuns.id, nativeRunFinalizations.runId))
        .where(and(eq(nativeRunFinalizations.runId, run.runId), eq(nativeRunFinalizations.companyId, run.companyId)));
      // It went on, ended, or asks again right now: that next answer decides.
      if (waits?.phase !== "retryable_failure" || waits.code !== NATIVE_RETAINED_OWNER_WAIT || waits.status !== "running") return;
      if (!await saysItWaits(db, run)) await writeSaveWait(db, run, "saving_last_turn");
    })().catch(err => logger.warn({ ...boundedErrorFields(err), runId: run.runId }, "could not say that a run waits for the server that holds its conversation"));
  }, Math.max(0, since + ownerWaitLine.afterMs - Date.now())).unref();
}

/** The wait is over. Writes nothing for a run that never said it waits. */
export async function endSaidWait(db: Db, run: WaitingRun, state: Exclude<SaveWaitState, "saving_last_turn">): Promise<void> {
  if (await saysItWaits(db, run)) await writeSaveWait(db, run, state);
}
