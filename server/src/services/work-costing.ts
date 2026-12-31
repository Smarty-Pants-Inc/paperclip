// Fork: the one switch for work costing (enableWorkCosting in the instance's experimental settings, off by default).
import { eq, sql, type SQL } from "drizzle-orm";
import { heartbeatRuns, instanceSettings, toolConnections, type Db } from "@paperclipai/db";
import { normalizeExperimentalSettings } from "./instance-settings.js";
import { WORK_COSTING_CONTEXT_KEYS } from "./work-costing-context.js";

type Run = typeof heartbeatRuns.$inferSelect;

/** Reads the stored row only and never creates it, so a settlement transaction can ask. */
async function readWorkCosting(db: Db) {
  const [row] = await db.select({ experimental: instanceSettings.experimental }).from(instanceSettings)
    .where(eq(instanceSettings.singletonKey, "default"));
  const experimental = normalizeExperimentalSettings(row?.experimental);
  return { enabled: experimental.enableWorkCosting, turn: experimental.workCostingEnabledAt };
}

/** Is the switch on? For what is shown and who may set it. What a run records asks `workCostingCoversRun`. */
export async function workCostingEnabled(db: Db): Promise<boolean> {
  return (await readWorkCosting(db)).enabled;
}

/** The turn of the switch that a run was claimed under, saved in its context. A run without one started while it was off. */
export const workCostingTurn = (contextSnapshot: Run["contextSnapshot"] | undefined): string | null =>
  typeof contextSnapshot?.workCostingTurn === "string" ? contextSnapshot.workCostingTurn : null;
export const workCostingTurnColumn = sql<string | null>`${heartbeatRuns.contextSnapshot}->>'workCostingTurn'`;

const savedKeys = sql.raw(`array[${WORK_COSTING_CONTEXT_KEYS.map(key => `'${key}'`).join(", ")}]`);
/** The context that a claim saves, for the statement that starts the run: with the switch's present turn, if it is on and
 * the run never started before. A context copied from another run loses what that run saved. Otherwise nothing changes. */
export const contextUnderWorkCosting = (context: SQL = sql`${heartbeatRuns.contextSnapshot}`) => sql<Run["contextSnapshot"]>`(
  select case when ${heartbeatRuns.startedAt} is not null then claim.context
    when ${instanceSettings.experimental} ? 'workCostingEnabledAt' then (coalesce(claim.context, '{}'::jsonb) - ${savedKeys})
      || jsonb_build_object('workCostingTurn', ${instanceSettings.experimental}->>'workCostingEnabledAt')
    when claim.context ?| ${savedKeys} then claim.context - ${savedKeys} else claim.context end
  from (select ${context} as context) claim left join ${instanceSettings}
    on ${instanceSettings.singletonKey} = 'default' and ${instanceSettings.experimental}->>'enableWorkCosting' = 'true')`;

/** The configuration of an AI connection for a save that writes it whole: `config`, with the gateway's mark as it is stored
 * now. The rest was read before. Without this, a renewal or a new name puts back a mark that the owner took off meanwhile. */
export const withStoredSubscriptionMark = (config: Record<string, unknown>) => sql<Record<string, unknown>>`(
  ${JSON.stringify(config)}::jsonb - 'aiSubscriptionBacked') || case when ${toolConnections.config} ? 'aiSubscriptionBacked'
    then jsonb_build_object('aiSubscriptionBacked', ${toolConnections.config}->'aiSubscriptionBacked') else '{}'::jsonb end`;

/** Was a run's account marked when it was prepared? "partly": a later preparation of the run found no mark any more, for
 * instance after a restart with the switch off, but usage from before can be billed under it. Null: it never was. */
export const workCostingMarkedColumn = sql<"always" | "partly" | null>`${heartbeatRuns.contextSnapshot}->>'workCostingMarked'`;
/** The context that a preparation saves: `patch`, and the history of the mark. A run that never had one gets nothing. */
export const contextAfterPreparation = (patch: Record<string, unknown>, marked: boolean) => sql<Run["contextSnapshot"]>`
  coalesce(${heartbeatRuns.contextSnapshot}, '{}'::jsonb) || ${JSON.stringify(patch)}::jsonb || ${marked
    ? sql`case when ${heartbeatRuns.contextSnapshot} ? 'workCostingMarked' then '{}'::jsonb else '{"workCostingMarked":"always"}'::jsonb end`
    : sql`case when ${heartbeatRuns.contextSnapshot} ? 'workCostingMarked' then '{"workCostingMarked":"partly"}'::jsonb else '{}'::jsonb end`}`;

/** The one rule for every part of work costing: it covers a run that was claimed under the switch's present turn. The
 * claim decides, so a run that started before an admin turned the switch on is never covered, and each later question
 * about a run has the same answer until the switch is turned off. A mark asks at launch, the list price at settlement. */
export async function workCostingCoversRun(db: Db, turn: string | null): Promise<boolean> {
  if (turn === null) return false;
  const now = await readWorkCosting(db);
  return now.enabled && now.turn === turn;
}
