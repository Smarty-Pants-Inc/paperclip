import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type agentTaskSessions, type Db } from "@paperclipai/db";
import { subscribeDatabaseWork } from "@paperclipai/db/work-signals";
import { boundedErrorFields } from "../../lib/bounded-log.js";
import { logger } from "../../middleware/logger.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "../delivery-work-notifications.js";
import { warmOwnerHandoverHint } from "./native-controller-recovery.js";
import { predecessorWarmOwner, WARM_OWNER_RECHECK_MS } from "./native-restart-recovery.js";

type StartingRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "companyId" | "agentId" | "createdAt"> & { issueId: string };
type TaskSession = Pick<typeof agentTaskSessions.$inferSelect, "lastRunId" | "sessionParamsJson">;

/** How long a start waits, before it touches the box, for the server that holds its conversation. Past it the start goes on, and
 * the retained-owner wait and its ten-minute bound apply as they do without this request. A test can shorten it. */
export const warmHolderStartWait = { ms: 30_000 };

/** The other live server that holds the conversation this task continues, by the judgement a waiting run's re-check uses. */
async function warmHolder(db: Db, run: StartingRun, session: TaskSession) {
  const sessionId = session.sessionParamsJson?.sessionId;
  if (!session.lastRunId || typeof sessionId !== "string") return null;
  const [last] = await db.select({
    providerSessionId: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,providerSessionId}'`,
    lifecyclePolicy: sql<unknown>`${heartbeatRuns.runnerProfileJson}#>'{nativeExecutionInput,session,lifecyclePolicy}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, session.lastRunId), eq(heartbeatRuns.companyId, run.companyId),
    eq(heartbeatRuns.agentId, run.agentId), eq(heartbeatRuns.nativeIssueId, run.issueId), eq(heartbeatRuns.runtimeMode, "native"),
    sql`${heartbeatRuns.nativeSessionId}::text = ${sessionId}`));
  if (!last) return null;
  const holder = await predecessorWarmOwner(db, { ...run, nativeIssueId: run.issueId, nativeSessionId: sessionId,
    runnerProfileJson: { nativeExecutionInput: { session: { lifecyclePolicy: last.lifecyclePolicy } } } }, last.providerSessionId, new Date());
  return holder?.controllerBootId && holder.controllerBootId !== currentControllerBootId()
    ? { runId: holder.runId, controllerBootId: holder.controllerBootId } : null;
}

async function handOver(db: Db, run: StartingRun, session: TaskSession, signal: AbortSignal): Promise<void> {
  const deadline = Date.now() + warmHolderStartWait.ms;
  let asked: string | undefined, closed = false, wake = () => {};
  const unsubscribe = subscribeDatabaseWork(db, DELIVERY_QUEUES.nativeWarmOwnerClosed, (event, hints) => {
    if (event !== "settled" || (hints && !(asked && hints.has(asked)))) return;
    closed = true;
    wake();
  });
  signal.addEventListener("abort", () => wake(), { once: true });
  try {
    while (!signal.aborted) {
      closed = false;
      const holder = await warmHolder(db, run, session);
      const left = deadline - Date.now();
      if (!holder || left <= 0 || signal.aborted) return;
      asked = holder.runId;
      // Asked again at each re-check, as a waiting run asks: a hint can be lost, and a holder that still releases its turn
      // leaves its session alone.
      await db.transaction(tx => notifyDeliveryWork(tx, DELIVERY_QUEUES.nativeWarmOwnerHandover,
        warmOwnerHandoverHint({ ...holder, companyId: run.companyId })));
      let timer: ReturnType<typeof setTimeout> | undefined;
      await new Promise<void>(resolve => {
        wake = resolve;
        if (closed || signal.aborted) return resolve();
        timer = setTimeout(resolve, Math.min(left, WARM_OWNER_RECHECK_MS));
      });
      clearTimeout(timer);
    }
  } finally { unsubscribe(); }
}

/**
 * Fork: a run that starts right after the one before it can start on another server, while the first still holds the conversation
 * warm. That server was asked to hand it over only once this run had prepared, and the run then prepared all over again. So the
 * run asks as it starts, and the holder closes and saves the session while this run reads its task. `settled` is over when the
 * holder said so, when nobody holds it, or past the bound; it never rejects. A holder whose turn is still at work is left alone.
 */
export function askWarmHolderAtStart(db: Db, run: StartingRun, session: TaskSession, signal: AbortSignal) {
  const over = new AbortController();
  return {
    settled: handOver(db, run, session, AbortSignal.any([signal, over.signal])).catch(error => {
      logger.warn({ ...boundedErrorFields(error), runId: run.id }, "could not ask the server that holds the conversation for it as the run starts");
    }),
    stop: () => over.abort(),
  };
}
