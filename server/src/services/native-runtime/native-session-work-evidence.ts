import { sql, type SQL } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, nativeHarnessBackups, nativeRunnerCheckpoints, nativeRunResults } from "@paperclipai/db";

// Keep this SQL shared by checkpoint selection and execution admission below both service graphs.
// Exact runner startup lifecycle events (event-v3 schema): they open no turn.
// Every other runner-sourced event counts as provider work, so a new, unlisted
// or turn-scoped event (for example workspace.diff.recorded or a session goal)
// keeps the hold (fail closed). Server-side records without a source event
// (spans, process identity, lifecycle) count only when they name turn or
// provider work.
export const PROVIDER_STARTUP_EVENT_TYPES = ["harness.starting", "harness.ready", "harness.diagnostic", "harness.exited",
  "session.starting", "session.started", "session.resuming", "session.resumed", "session.reconciled", "session.updated",
  "session.capabilities.updated", "session.closed", "session.failed", "workspace.ready", "runtime.phase.changed",
  "runtime.activity.recorded", "provider.notice.recorded", "auth.credentials.updated", "run.attached", "run.detached",
  "mcp_app.discovered", "mcp_app.initializing", "mcp_app.ready", "mcp_app.resource.resolved",
  "mcp_app.host_context.changed", "mcp_app.teardown", "mcp_app.failed"] as const;
const SERVER_TURN_WORK_EVENT_PREFIXES = ["turn.", "item.", "tool.", "semantic_tool.", "run.result."] as const;
const SERVER_TURN_WORK_EVENT_TYPES = ["provider.event", "provider.rpc_result"] as const;

const anyPrefix = (eventType: SQL, prefixes: readonly string[]) =>
  sql.join(prefixes.map(prefix => sql`starts_with(${eventType}, ${prefix})`), sql` or `);
const anyType = (eventType: SQL, types: readonly string[]) =>
  sql`${eventType} in (${sql.join(types.map(type => sql`${type}`), sql`, `)})`;

/** SQL truth for an event row (alias columns) that may prove provider turn work. */
export function providerTurnWorkEventCondition(eventType: SQL, sourceEventId: SQL) {
  return sql`((${sourceEventId} is not null and not ${anyType(eventType, PROVIDER_STARTUP_EVENT_TYPES)})
    or ${anyType(eventType, SERVER_TURN_WORK_EVENT_TYPES)} or ${anyPrefix(eventType, SERVER_TURN_WORK_EVENT_PREFIXES)})`;
}

/** A controller-only failure may be passed over only if this run left no session evidence.
 * Opening a session or an app can touch it even without a turn. Unknown Runner events count
 * as work; server-only operations such as a lease hand-off do not. Correlated to heartbeatRuns. */
export function nativeSessionWorkRecorded() {
  return sql<boolean>`(${heartbeatRuns.sessionIdAfter} is not null
    or coalesce(${heartbeatRuns.resultJson}#>>'{executionRecovery,providerWorkStarted}', 'false') <> 'false'
    or exists (select 1 from ${heartbeatRunEvents} work
      where work.company_id = ${heartbeatRuns.companyId} and work.run_id = ${heartbeatRuns.id}
        and (${providerTurnWorkEventCondition(sql`work.event_type`, sql`work.source_event_id`)}
          or ${anyPrefix(sql`work.event_type`, ["session.", "runtime_request.", "mcp_app."])}
          or work.event_type in ('harness.ready', 'usage.reported', 'context.compacted')))
    or exists (select 1 from ${nativeRunnerCheckpoints} journal
      where journal.company_id = ${heartbeatRuns.companyId} and journal.run_id = ${heartbeatRuns.id})
    or exists (select 1 from ${nativeHarnessBackups} backup
      where backup.company_id = ${heartbeatRuns.companyId} and backup.run_id = ${heartbeatRuns.id})
    or exists (select 1 from ${nativeRunResults} result
      where result.company_id = ${heartbeatRuns.companyId} and result.run_id = ${heartbeatRuns.id}))`;
}
