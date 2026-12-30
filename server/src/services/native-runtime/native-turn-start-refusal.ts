import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";

/**
 * Fork: a run whose start was refused for a reason that never gets better by itself: the task's mode, or another setting
 * of the turn, that this agent's provider cannot do. Nothing was sent to the provider. It is a final answer of that
 * start and not an interruption: no resume of the run, no new run by itself. A person changes the cause and retries.
 */
export const NATIVE_TURN_START_REFUSED = "native_turn_start_refused";
export const NATIVE_TURN_START_REFUSED_TITLE = "This agent can't work in the task's mode";

const NEXT_STEP = "No agent work started, and nothing is tried again by itself. Change the task's mode or choose another agent, then press Retry.";
export const NATIVE_TURN_START_REFUSED_ACTION = `The agent's provider can't work in the mode this task asks for. ${NEXT_STEP}`;
const PLAN_MODE_MESSAGE = `This agent can't work in Plan mode. ${NEXT_STEP}`;
const REASONING_MESSAGE = "This agent's provider can't change its reasoning for one message. No agent work started, and nothing is tried "
  + "again by itself. Change the agent's settings or choose another agent, then press Retry.";

/** The provider answered, and it has no plan mode to open. A transport that failed while asking is not such an answer. */
const NO_PLAN_MODE = /planning_mode_unsupported: (?:Codex reported no model for native plan collaboration mode|[^\n]*\bplan preset (?:is absent|did not resolve a model)\b)/;
/** The Pi driver's and the Cursor Cloud proxy's own refusals of a turn that asks for plan mode. */
const PROVIDER_REFUSED_PLAN = /Pi base (?:supports default collaboration mode only|does not implement plan)|Cursor Cloud native plan\/reasoning override is unsupported/;
/** contracts/native-execution.ts and runtime-host.ts: planning with the computer's own provider login. */
const PRECONFIGURED_PLAN = /^preconfigured ACPX read-only execution is not supported\b/;

/** Nothing of a refused start reached the provider, so the task's conversation is as the run found it: a Retry goes on in
 * it, unless the refused run was itself asked for a new one. */
export async function refusedStartKeepsSession(db: Pick<Db, "select">, input: { companyId: string; runId: string }): Promise<boolean> {
  const [run] = await db.select({ errorCode: heartbeatRuns.errorCode, status: heartbeatRuns.status, context: heartbeatRuns.contextSnapshot })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  return run?.status === "failed" && run.errorCode === NATIVE_TURN_START_REFUSED && run.context?.forceFreshSession !== true;
}

/** The plain reason of a refused start, or null when the failure is anything else. */
export function nativeTurnStartRefusalMessage(error: unknown, depth = 0): string | null {
  if (!error || typeof error !== "object" || depth > 5) return null;
  const value = error as { code?: unknown; message?: unknown; refusal?: { kind?: unknown; requested?: unknown }; cause?: unknown };
  if (value.code === NATIVE_TURN_START_REFUSED) {
    if (value.refusal?.kind === "turn_reasoning") return REASONING_MESSAGE;
    return value.refusal?.requested === "plan" ? PLAN_MODE_MESSAGE : NATIVE_TURN_START_REFUSED_ACTION;
  }
  if (typeof value.message === "string" && (NO_PLAN_MODE.test(value.message)
    || PROVIDER_REFUSED_PLAN.test(value.message) || PRECONFIGURED_PLAN.test(value.message))) return PLAN_MODE_MESSAGE;
  return nativeTurnStartRefusalMessage(value.cause, depth + 1);
}
