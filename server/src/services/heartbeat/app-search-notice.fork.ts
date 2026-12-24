import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";
import type { NativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { logger } from "../../middleware/logger.js";
import { submitsNoTaskOpening } from "../execution-continuation.js";
import { usesLiveApps } from "../native-runtime/app-tool-contract.js";
import { CALL_TOOL, SEARCH_TOOL } from "../native-runtime/assigned-mcp-tools.js";
import { usableAppAssignment } from "../native-runtime/runtime-context.js";

/**
 * Fork: a Pi conversation from before live app discovery knows the tools of its connected apps by names that are no longer all listed,
 * and nothing else tells it. Kept across that change it is told once, in its next turn, also when it crossed in an earlier release.
 */
export const APP_SEARCH_NOTICE = "This is a Paperclip system notice, not a message from a person. "
  + "The tools of your connected apps are reached by search now, and may not be in your tool list under a name you used before. "
  + `Find them with ${SEARCH_TOOL} and call them with ${CALL_TOOL}.`;

/** Saved with each run: why its conversation knows this. The id of the run that told it, or that it never needed telling. */
const NEVER_NEEDED = "never_needed";
/** More than one, because a server of either kind can have started the first ones while a release went out. */
const OLDEST_RUNS = 5;

/** What the log may say of a failure: its class and its code. Its text, its cause and its fields can hold a secret. */
function failureLabels(error: unknown): { errorClass: string; errorCode: string | null } {
  const code = (value: unknown) => {
    const found = value !== null && typeof value === "object" ? (value as { code?: unknown }).code : undefined;
    return typeof found === "string" && /^[A-Z0-9_]{1,40}$/.test(found) ? found : null;
  };
  const name = error instanceof Error ? error.constructor.name : typeof error;
  return { errorClass: /^[A-Za-z]{1,60}$/.test(name) ? name : "Error", errorCode: code(error) ?? code(error instanceof Error ? error.cause : null) };
}

export async function appSearchNotice(db: Db, input: {
  run: { id: string; companyId: string; agentId: string }; context: unknown; execution: NativeExecutionInput; resumed: boolean;
  /** The run whose saved conversation this one continues, and whether the provider took that run's turn. */
  previous: { run: { id: string; nativeSessionId: string | null; runnerProfileJson: unknown }; submitted: boolean } | null;
}): Promise<{ notice: string | null; knownFrom: string | null }> {
  const { run, previous } = input;
  if (input.execution.provider.kind !== "pi_rpc" || !usesLiveApps(input.execution)) return { notice: null, knownFrom: null };
  if (!input.resumed || !previous?.run.nativeSessionId) return { notice: null, knownFrom: NEVER_NEEDED };
  const knownFrom = parseObject(previous.run.runnerProfileJson).nativeAppSearchKnownFrom;
  // A run that was to tell it and whose turn the provider never took has told nothing.
  if (typeof knownFrom === "string" && (knownFrom !== previous.run.id || previous.submitted)) return { notice: null, knownFrom };
  // Compact now and a goal's control send no text: the next task turn tells it.
  if (submitsNoTaskOpening(input.context)) return { notice: null, knownFrom: null };
  // A look that fails says nothing and marks nothing. It never costs the run its start.
  try {
    // Whether it began before the change: its oldest runs say so. A saved run can hold megabytes and a conversation hundreds of runs,
    // so only a few are opened, by id: a condition or a sort over the saved input would open them all.
    const oldest = await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId),
      eq(heartbeatRuns.nativeSessionId, previous.run.nativeSessionId), eq(heartbeatRuns.agentId, run.agentId), ne(heartbeatRuns.id, run.id),
      // Set together with the saved input. A run that ended before it has none and says nothing.
      eq(heartbeatRuns.runtimeMode, "native")))
      // Not the bare column: that lets the database walk the company's runs from its first one instead of this conversation's.
      .orderBy(sql`${heartbeatRuns.createdAt} + interval '0'`).limit(OLDEST_RUNS);
    const forms = await db.select({
      form: sql<string | null>`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,runtimeContext,mcp,assignmentSetId}'`,
    }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, run.companyId), inArray(heartbeatRuns.id, oldest.map(row => row.id))));
    // Every tool by its name.
    if (!forms.some(({ form }) => form?.startsWith("sha256:"))) return { notice: null, knownFrom: NEVER_NEEDED };
    // Nothing to find without an allowed action of an app that is connected and on now. Not marked, so it is told when there is one.
    const { tools } = await usableAppAssignment({ db, agent: { id: run.agentId, companyId: run.companyId }, runId: run.id });
    return tools.length > 0 ? { notice: APP_SEARCH_NOTICE, knownFrom: run.id } : { notice: null, knownFrom: null };
  } catch (err) {
    logger.warn({ runId: run.id, ...failureLabels(err) }, "could not check whether the conversation knows how its apps' tools are found now");
    return { notice: null, knownFrom: null };
  }
}
