import { and, eq, isNull, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { PROCESS_IDENTITY_RECORDED } from "../native-process-start-events.js";

/**
 * Fork: the executor's own record that no try of a run launched a Runner, because our own transport failed first (an upload, the
 * read of the saved state, or the Runner's address; launch-transport.fork.ts). Such a run did nothing: it asked nobody about
 * the saved conversation and changed no file. So the next run goes on in the same conversation, in the same folder.
 */
export type LaunchTransportFailure = "upload" | "download" | "address";

const SCHEMA = "paperclip.no-runner-launched.v1";
const CAUSES: readonly unknown[] = ["upload", "download", "address"] satisfies LaunchTransportFailure[];
/** One cause for each try of the run, so a try that is not in it leaves the whole record without force. */
export type NoRunnerLaunched = { schema: typeof SCHEMA; runId: string; causes: LaunchTransportFailure[] };

export function readNoRunnerLaunched(value: unknown, run: { runId: string; attempt: number }): NoRunnerLaunched | null {
  if (!value || typeof value !== "object") return null;
  const { schema, runId, causes } = value as Partial<NoRunnerLaunched>;
  return schema === SCHEMA && runId === run.runId && Array.isArray(causes) && causes.length === run.attempt && causes.length > 0
    && causes.every(cause => CAUSES.includes(cause)) ? { schema, runId, causes } : null;
}

/** This try's failure added to the record of the tries before it. Null when one of them is not proven. */
export function addNoRunnerLaunched(prior: unknown, input: { runId: string; attempt: number; cause: LaunchTransportFailure }): NoRunnerLaunched | null {
  const before = input.attempt === 1 ? { causes: [] } : readNoRunnerLaunched(prior, { runId: input.runId, attempt: input.attempt - 1 });
  return before && { schema: SCHEMA, runId: input.runId, causes: [...before.causes, input.cause] };
}

/** Read afresh each time. Anything the run may have done since, or a process of its own, takes the force from the record. */
export async function runLaunchedNoRunner(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<boolean> {
  const [row] = await db.select({ attempt: nativeRunFinalizations.attempt, detail: nativeRunFinalizations.failureDetail,
    run: { id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, agentId: heartbeatRuns.agentId, nativeSessionId: heartbeatRuns.nativeSessionId,
      createdAt: heartbeatRuns.createdAt, processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId,
      processStartedAt: heartbeatRuns.processStartedAt },
    ownProcess: sql<boolean>`exists (select 1 from ${heartbeatRunEvents} where company_id = ${input.companyId} and run_id = ${input.runId}
      and event_type = ${PROCESS_IDENTITY_RECORDED})`,
  }).from(nativeRunFinalizations).innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId),
    eq(heartbeatRuns.id, nativeRunFinalizations.runId))).where(and(eq(nativeRunFinalizations.companyId, input.companyId),
    eq(nativeRunFinalizations.runId, input.runId), isNull(nativeRunFinalizations.leaseOwner), isNull(nativeRunFinalizations.resultId)));
  if (!row || row.ownProcess || row.detail?.providerEventsExist !== false
    || !readNoRunnerLaunched(row.detail.noRunnerLaunched, { runId: input.runId, attempt: row.attempt })) return false;
  // A follow-up starts with the process identity of the run before it. Exactly that one is not its own.
  return (row.run.processPid === null && row.run.processGroupId === null)
    || (await import("./native-inherited-runner-retry.js")).carriesInheritedRunnerIdentity(db, row.run);
}

/** The run's own journal holds its attachment, bound to this run and never sent: no connection, ticket, lease, command or event was
 * ever used. The other kind, a journal with a new session's first commands, is told by nativeRunnerNeverAuthenticated. */
export async function ownAttachmentNeverSent(db: Pick<Db, "select">, binding: { companyId: string; issueId: string; runId: string },
  identity: { normalizedSessionId: string; runnerInstanceId: string }): Promise<boolean> {
  try {
    const { loadNativeRunnerCheckpoint } = await import("./native-runner-checkpoint.js");
    const records = (await loadNativeRunnerCheckpoint(db, binding))?.records;
    if (!records || [...records.keys()].some(part => !["header", "cursor", "run-attach-template", "command:1"].includes(part))) return false;
    const read = (part: string) => JSON.parse(records.get(part) ?? "null") as Record<string, unknown> | null;
    const state = read("header")?.state as Record<string, unknown> | undefined, command = read("command:1");
    const bound = state?.identity as Record<string, unknown> | undefined;
    const none = (value: unknown) => !!value && typeof value === "object" && Object.keys(value).length === 0;
    return !!state && bound?.runId === binding.runId && bound.normalizedSessionId === identity.normalizedSessionId
      && bound.runnerInstanceId === identity.runnerInstanceId && state.connectionCount === 0 && state.lastLeaseId === null
      && none(state.leases) && none(state.commandDeliveryCounts)
      && Object.values((state.tickets ?? {}) as Record<string, { usedAt?: unknown }>).every(ticket => ticket.usedAt === null)
      && command?.type === "run.attach" && command.status === "pending" && command.result == null;
  } catch { return false; }
}
