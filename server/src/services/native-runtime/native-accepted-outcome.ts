import { and, eq, sql, type SQL, type AnyColumn } from "drizzle-orm";
import type { PrpTerminalState } from "../../vendor/paperclip-runner/index.js";
import type { ProviderFailure } from "@paperclipai/shared";
import { nativeAcceptedResultOutlivesProviderFailure } from "./native-provider-failure.js";

/** Saved beside the raw terminal, which stays unchanged because the result's integrity digest covers it. */
export const NATIVE_ACCEPTED_OUTCOME_KEY = "acceptedOutcome";
const SCHEMA = "paperclip.native-accepted-outcome.v1";
const CAUSE = "transient_provider_refusal_after_finish";

export interface NativeAcceptedOutcome {
  schema: typeof SCHEMA;
  cause: typeof CAUSE;
  runTerminalState: "succeeded";
  turnTerminalState: "completed";
  providerFailure: { provider: string; category: string };
}

const CLOSED_VALUE = /^[a-z0-9_.-]{1,64}$/;

function record(value: unknown): Record<string, unknown> {
  return value !== null && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
}

export function deriveNativeAcceptedOutcome(input: {
  terminal: PrpTerminalState;
  providerFailure: { errorCode: string; diagnostic?: unknown } | null;
  providerExplanation: ProviderFailure | null;
}): NativeAcceptedOutcome | null {
  if (!nativeAcceptedResultOutlivesProviderFailure(input)) return null;
  const source = input.providerExplanation
    ? { provider: input.providerExplanation.provider, category: input.providerExplanation.category }
    : record(input.providerFailure?.diagnostic);
  const provider = typeof source.provider === "string" && CLOSED_VALUE.test(source.provider) ? source.provider : "unknown";
  const category = typeof source.category === "string" && CLOSED_VALUE.test(source.category) ? source.category : "unknown";
  return { schema: SCHEMA, cause: CAUSE, runTerminalState: "succeeded", turnTerminalState: "completed",
    providerFailure: { provider, category } };
}

export function readNativeAcceptedOutcome(resultJson: unknown): NativeAcceptedOutcome | null {
  const value = record(record(resultJson)[NATIVE_ACCEPTED_OUTCOME_KEY]);
  if (value.schema !== SCHEMA || value.cause !== CAUSE || value.runTerminalState !== "succeeded" ||
      value.turnTerminalState !== "completed") return null;
  const failure = record(value.providerFailure);
  const closed = (field: unknown) => typeof field === "string" && CLOSED_VALUE.test(field) ? field : "unknown";
  return { schema: SCHEMA, cause: CAUSE, runTerminalState: "succeeded", turnTerminalState: "completed",
    providerFailure: { provider: closed(failure.provider), category: closed(failure.category) } };
}

export function applyNativeAcceptedOutcome<T extends Record<string, unknown> | PrpTerminalState>(
  outcome: NativeAcceptedOutcome | null, terminal: T,
): T {
  return outcome ? { ...terminal, runTerminalState: outcome.runTerminalState, turnTerminalState: outcome.turnTerminalState } : terminal;
}

export function nativeEffectiveTerminal<T extends Record<string, unknown> | PrpTerminalState>(resultJson: unknown, terminal: T): T {
  return applyNativeAcceptedOutcome(readNativeAcceptedOutcome(resultJson), terminal);
}

const ALIAS = /^[a-z_][a-z0-9_]*(\.[a-z_][a-z0-9_]*)?$/;
type TerminalField = "runTerminalState" | "turnTerminalState";
const SETTLED: Record<TerminalField, string> = { runTerminalState: "succeeded", turnTerminalState: "completed" };

export function nativeEffectiveRunTerminalStateSqlText(resultJson: string, field: TerminalField = "runTerminalState"): string {
  if (!ALIAS.test(resultJson)) throw new Error("native_accepted_outcome_column_invalid");
  const outcome = `${resultJson}->'${NATIVE_ACCEPTED_OUTCOME_KEY}'`;
  return `(case when ${outcome}->>'schema' = '${SCHEMA}' and ${outcome}->>'cause' = '${CAUSE}'
    and ${outcome}->>'runTerminalState' = 'succeeded' and ${outcome}->>'turnTerminalState' = 'completed'
    then '${SETTLED[field]}' else ${resultJson}->'terminal'->>'${field}' end)`;
}

const settledTerminalJson = sql`${JSON.stringify(SETTLED)}::jsonb`.inlineParams();
const acceptedOutcomeJson = sql`${JSON.stringify({ schema: SCHEMA, cause: CAUSE, ...SETTLED })}::jsonb`.inlineParams();

function acceptedOutcomeCondition(resultJson: AnyColumn | SQL) {
  return sql`${resultJson}->'acceptedOutcome' @> ${acceptedOutcomeJson}`;
}

export function nativeEffectiveRunTerminalStateSql(resultJson: AnyColumn | SQL, field: TerminalField = "runTerminalState"): SQL<string> {
  return sql<string>`(case when ${acceptedOutcomeCondition(resultJson)}
    then ${SETTLED[field]} else ${resultJson}->'terminal'->>${field} end)`;
}

/** An interrupted turn also ends its run as cancelled, but keeps ordinary queue recovery. */
export function nativeCancelledTerminalCondition(resultJson: AnyColumn | SQL) {
  return and(
    eq(nativeEffectiveRunTerminalStateSql(resultJson), "cancelled"),
    eq(nativeEffectiveRunTerminalStateSql(resultJson, "turnTerminalState"), "cancelled"),
  )!;
}

export function nativeSuccessfulTerminalCondition(resultJson: AnyColumn | SQL) {
  return sql`(${acceptedOutcomeCondition(resultJson)} or ${resultJson}->'terminal' @> ${settledTerminalJson})`;
}

/** A transient refusal came from the remote model service and the turn ended cleanly, so the warm process stays usable. */
export function nativeRetainsWarmSession(input: {
  terminal: { runTerminalState: string };
  acceptedOutcome: NativeAcceptedOutcome | null;
  continuationKind?: string;
}) {
  return (input.terminal.runTerminalState === "succeeded" || input.acceptedOutcome !== null)
    && input.continuationKind !== "case_handoff";
}

/**
 * A runner session checkpoint whose run ended failed, read at the checkpoint that follows an accepted result. It is the
 * runner's own terminal, not a stored result: a failed result whose report was accepted keeps the session its turn used,
 * as run completion saves it, whatever outcome the accepted result settles.
 */
export function nativeCheckpointRunFailed(terminal: { runTerminalState?: unknown } | null | undefined): boolean {
  return terminal?.runTerminalState === "failed";
}

/** A person's Stop asks whether the run already ended well. Neither read is a stored result: the saved
 * prpRunTerminalState is written effective at acceptance, and the other is the control plane's own terminal event. */
export const nativeRunSavedSucceeded = (resultJson: unknown) => record(resultJson).prpRunTerminalState === "succeeded";
export const nativeTerminalEventSucceededSql = (payload: AnyColumn | SQL) =>
  sql`${payload}#>>'{prpEvent,payload,runTerminalState}' = 'succeeded'`;

/** The saved PRP summary is already effective. A raw terminal needs the accepted outcome applied first. */
export function nativeRunCompleted(resultJson: unknown): boolean {
  if (nativeRunSavedSucceeded(resultJson)) return true;
  const terminal = nativeEffectiveTerminal(resultJson, record(record(resultJson).terminal));
  return terminal.runTerminalState === "succeeded" && terminal.turnTerminalState === "completed";
}

/** Keep the same completion evidence in bounded run projections, without loading the full result. */
export function nativeRunCompletionFieldsSql(resultJson: AnyColumn | SQL) {
  return sql`jsonb_build_object(
    'prpRunTerminalState', ${resultJson}->'prpRunTerminalState',
    'terminal', jsonb_build_object(
      'runTerminalState', ${nativeEffectiveRunTerminalStateSql(resultJson)},
      'turnTerminalState', ${nativeEffectiveRunTerminalStateSql(resultJson, "turnTerminalState")},
      'stopReason', ${resultJson}->'terminal'->'stopReason'
    )
  )`;
}
