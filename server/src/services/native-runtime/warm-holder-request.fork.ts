import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { predecessorWarmOwner, WARM_OWNER_RECHECK_MS, warmSessionClosedHint } from "./native-restart-recovery.js";

type StartingRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "createdAt"> & { issueId: string };
/** The saved conversation this start goes on in, and the last run that used it. */
type Continued = { lastRunId: string; sessionId: string };

/** How long a start waits, before it touches the box, for the server that holds its conversation. Past it the start goes on, and
 * the retained-owner wait and its own bound apply as they do without this request. A test can shorten it. */
export const warmHolderStartWait = { ms: 30_000 };

/** The other live server that holds the conversation this run continues, by the judgement a waiting run's re-check uses. */
async function warmHolder(db: Db, run: StartingRun, { lastRunId, sessionId }: Continued) {
  const [last] = await db.select({ status: heartbeatRuns.status,
    providerSessionId: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`,
    lifecyclePolicy: sql<unknown>`${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,session,lifecyclePolicy}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, lastRunId), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, run.issueId), eq(heartbeatRuns.runtimeMode, "native"),
    sql`${heartbeatRuns.nativeSessionId}::text = ${sessionId}`));
  // The turn of a failed run can be past saving. This run then goes on without it, and decides that as it prepares: it asks there.
  if (!last || last.status === "failed") return null;
  const holder = await predecessorWarmOwner(db, { ...run, nativeIssueId: run.issueId, nativeSessionId: sessionId,
    runnerProfileJson: { nativeExecutionInput: { session: { lifecyclePolicy: last.lifecyclePolicy } } } }, last.providerSessionId, new Date());
  return holder?.controllerBootId && holder.controllerBootId !== currentControllerBootId()
    ? { companyId: run.companyId, runId: holder.runId, controllerBootId: holder.controllerBootId } : null;
}

async function handOver(db: Db, run: StartingRun, continued: Continued, over: AbortSignal): Promise<void> {
  let asked: string | undefined, closed = false, wake = () => {};
  const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeWarmOwnerClosed, (event, hints) => {
    if (event !== "settled" || (hints && !(asked && hints.has(asked)))) return;
    closed = true;
    wake();
  });
  const stop = () => { unsubscribe(); wake(); };
  over.addEventListener("abort", stop, { once: true });
  try {
    while (!over.aborted) {
      closed = false;
      const holder = await warmHolder(db, run, continued);
      if (!holder || over.aborted) return;
      asked = warmSessionClosedHint(holder);
      // Asked again at each re-check, as a waiting run asks: a hint can be lost, and a holder that still releases its turn
      // leaves its session alone. The database can answer late: a request is sent as its transaction commits, and it is taken back
      // when the start has gone on or was stopped by then.
      await db.transaction(async tx => {
        over.throwIfAborted();
        await notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover, warmOwnerHandoverHint(holder));
        over.throwIfAborted();
      });
      let timer: ReturnType<typeof setTimeout> | undefined;
      await new Promise<void>(resolve => {
        wake = resolve;
        if (closed || over.aborted) return resolve();
        timer = setTimeout(resolve, WARM_OWNER_RECHECK_MS);
      });
      clearTimeout(timer);
    }
  } finally { over.removeEventListener("abort", stop); unsubscribe(); }
}

/**
 * Fork: a run can start on another server than the one that still holds its conversation warm. That server was asked to hand it over
 * only once this run had prepared, and the run then prepared all over again. So a run that goes on in a saved conversation asks as
 * soon as it knows that it does, and waits here while the holder closes and saves the session. It is over when the holder said so,
 * when nobody holds it, at a Stop, or past the bound, also while the database does not answer; it never rejects. A holder whose
 * turn is still at work is left alone.
 */
export async function waitForWarmHolder(db: Db, run: StartingRun, continued: Continued, signal: AbortSignal): Promise<void> {
  const over = new AbortController(), end = () => over.abort();
  const bound = setTimeout(end, warmHolderStartWait.ms);
  signal.addEventListener("abort", end, { once: true });
  if (signal.aborted || warmHolderStartWait.ms <= 0) end();
  const ended = new Promise<void>(resolve => over.signal.aborted ? resolve() : over.signal.addEventListener("abort", () => resolve(), { once: true }));
  try {
    await Promise.race([ended, handOver(db, run, continued, over.signal).catch(error => {
      if (!over.signal.aborted) logger.warn({ ...boundedErrorFields(error), runId: run.id }, "could not ask the server that holds the conversation for it as the run starts");
    })]);
  } finally {
    clearTimeout(bound);
    signal.removeEventListener("abort", end);
    end();
  }
}
