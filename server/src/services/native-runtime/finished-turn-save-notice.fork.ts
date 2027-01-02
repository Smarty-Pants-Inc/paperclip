// Fork: the word that a turn of a conversation may be in no save (finished-turn-save.fork.ts). Every server that shares the work hears it.
import type { Db } from "@paperclipai/db";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";

/** Any run of the conversation. The work looks for its newest finished turn. `fell`: only if this run ended without one of its own. */
export type UnsavedTurnScope = { companyId: string; runId: string; fell?: true };

export const notifyUnsavedTurn = (tx: object, { companyId, runId, fell }: UnsavedTurnScope) =>
  notifyDeliveryWork(tx, DELIVERY_QUEUES.finishedTurnSaves, JSON.stringify({ companyId, runId, fell }));

/** A session ended here, or its close failed, and this server knows of no save of its last turn. */
export function noteTurnLeftUnsaved(db: Db | undefined, scope: UnsavedTurnScope): void {
  void (async () => db?.transaction(tx => notifyUnsavedTurn(tx, scope)))().catch(error => {
    logger.warn({ ...boundedErrorFields(error), runId: scope.runId }, "could not ask for the save of a turn that is in none; the next server start looks for it");
  });
}
