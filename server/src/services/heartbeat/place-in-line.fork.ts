// Fork: the line of waiting runs under a run limit (PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE). A run that fell only because the provider had no
// computer for it did nothing. The server tries it again as a new run, and that one stood in the line by its own age, behind everybody who had
// come meanwhile, and as the server's own work also when a person had asked for the first one. Now it keeps the age of its chain's first run, and
// who asked for that. Both are handed on from try to try, so nobody walks through a chain.
import { heartbeatRuns } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";
import { ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE } from "../environment-provider-unavailable-error.js";
import { runSlotShare } from "./run-slot-settings.js";

export const PLACE_IN_LINE_KEY = "placeInLine";
/** `after`: the fallen run that handed it on. `first`, `wake`, `reason`: the chain's first run, its wake and what it was started for. */
type PlaceInLine = { since: string; after: string; first: string; wake: string | null; reason: string | null };

/** On with the exact text `true`, read at every pass. Off: the order and the starts are as they were before the line. */
/** With places given by priority (run-slot-settings.ts) there is only that one line. */
export const runsWaitInLine = () => process.env.PAPERCLIP_SERVER_RUNS_WAIT_IN_LINE === "true" && runSlotShare() === null;

type FallenRun = Pick<typeof heartbeatRuns.$inferSelect, "id" | "errorCode" | "retryOfRunId" | "createdAt" | "wakeupRequestId" | "contextSnapshot">;

/** What the next try of this fallen run carries. `sameOutage`: the caller knows that another error was that outage as well. Null: it stands by its own age. */
export function placeInLineAfter(run: FallenRun, sameOutage: boolean): PlaceInLine | null {
  if (!runsWaitInLine() || run.errorCode !== ENVIRONMENT_PROVIDER_UNAVAILABLE_CODE && !sameOutage) return null;
  const kept = run.contextSnapshot?.[PLACE_IN_LINE_KEY] as PlaceInLine | undefined, reason = run.contextSnapshot?.wakeReason;
  if (run.retryOfRunId && kept?.after === run.retryOfRunId && Number.isFinite(Date.parse(kept.since))) return { ...kept, after: run.id };
  return { since: run.createdAt.toISOString(), after: run.id, first: run.id, wake: run.wakeupRequestId, reason: typeof reason === "string" ? reason : null };
}

/** Correlated to heartbeatRuns: what the run was handed, or null. It counts only for the try right after the run that handed it on. */
export const keptPlaceSql = (field: keyof PlaceInLine): SQL<string | null> => sql<string | null>`(case when ${heartbeatRuns.contextSnapshot} -> ${sql.raw(`'${PLACE_IN_LINE_KEY}'`)} ->> 'after' = ${heartbeatRuns.retryOfRunId}::text
  then ${heartbeatRuns.contextSnapshot} -> ${sql.raw(`'${PLACE_IN_LINE_KEY}'`)} ->> ${sql.raw(`'${field}'`)} end)`;
/** Correlated to heartbeatRuns: since when the run stands in the line. */
export const ageInLineSql = () => sql<Date>`least(${heartbeatRuns.createdAt}, ${keptPlaceSql("since")}::timestamptz)`;
