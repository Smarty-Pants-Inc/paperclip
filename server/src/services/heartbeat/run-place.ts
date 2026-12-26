import { heartbeatRuns } from "@paperclipai/db";
import { sql, type SQL } from "drizzle-orm";
import { currentControllerProcessStamp } from "../controller-process-identity.js";

// Fork: the stamp records the place of this start, even after its answer has been delivered
// or the setting has changed. Finished rows keep it for the queue watchdog's historical counts.
const stamp = heartbeatRuns.controllerProcess;
export const onExtraPlaceSql = (column: SQL | typeof stamp = stamp) =>
  sql<boolean>`coalesce(${column} @> '{"extraPlace":true}'::jsonb, false)`;

export const withoutExtraPlaceSql = () =>
  sql`case when ${onExtraPlaceSql()} then ${stamp} - 'extraPlace' else ${stamp} end`;

/** A fresh claim replaces the legacy stamp, but a native run keeps the other fields. */
export function claimedPlace(runtimeMode: string, extraPlace: boolean) {
  if (runtimeMode !== "native") return extraPlace ? { controllerProcess: { ...currentControllerProcessStamp(), extraPlace } } : {};
  return { controllerProcess: extraPlace ? sql`coalesce(${stamp}, '{}'::jsonb) || '{"extraPlace":true}'::jsonb` : withoutExtraPlaceSql() };
}

/** A running-to-running handoff keeps its place. Reopening a finished run is not
 * a queue claim: its old place was released and may already belong to another run. */
export function resumingRun() {
  return {
    status: "running",
    controllerProcess: sql`case when ${heartbeatRuns.status} = 'running' then ${stamp} else ${withoutExtraPlaceSql()} end`,
  };
}
