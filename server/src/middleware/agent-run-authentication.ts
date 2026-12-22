import { and, eq, sql, type Placeholder } from "drizzle-orm";
import { heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { PRIMARY_AGENT_LINK_ORIGIN_KIND } from "@paperclipai/shared";
import { requestRunIdentityFields } from "../services/run-identity.js";
import { preparedStatement } from "../services/prepared-statements.js";

type Bound<Value> = Value | Placeholder;
export type AgentRunAuthenticationBinding = { runId: Bound<string>; companyId: Bound<string>; agentId: Bound<string> };

const contextTaskId = (key: "issueId" | "taskId") => sql`case when ${heartbeatRuns.contextSnapshot}->>${sql.raw(`'${key}'`)}
  ~* '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' then (${heartbeatRuns.contextSnapshot}->>${sql.raw(`'${key}'`)})::uuid end`;
/**
 * Fork: the link thread a stored run works on, or null when its task is no such thread. Only a run on a link thread reads it
 * (`linkThreadId` in responsibility-privacy.ts). A run's task stands in one of four places, asked in the order a send asks them.
 */
export const runLinkThreadId = sql<string | null>`(select t.id from ${issues} t where t.company_id = ${heartbeatRuns.companyId}
  and t.id = coalesce(${heartbeatRuns.nativeIssueId}, ${heartbeatRuns.issueId}, ${contextTaskId("issueId")}, ${contextTaskId("taskId")})
  and t.origin_kind = ${sql.raw(`'${PRIMARY_AGENT_LINK_ORIGIN_KIND}'`)})`;

export function agentRunAuthenticationQuery(db: Db, input: AgentRunAuthenticationBinding) {
  return db.select({
    activeIdentityContextId: heartbeatRuns.activeIdentityContextId,
    responsibleUserId: heartbeatRuns.responsibleUserId,
    status: heartbeatRuns.status,
    resultJson: sql<Record<string, unknown>>`jsonb_build_object(
      'executionCancellation', jsonb_build_object(
        'state', ${heartbeatRuns.resultJson}->'executionCancellation'->'state'
      ),
      'freshContinuationSupersededAt', ${heartbeatRuns.resultJson}->'freshContinuationSupersededAt'
    )`,
    contextSnapshot: sql<Record<string, unknown>>`jsonb_build_object(
      'conversationMode', ${heartbeatRuns.contextSnapshot}->'conversationMode'
    )`,
    ...requestRunIdentityFields,
    linkThreadId: runLinkThreadId,
  }).from(heartbeatRuns).where(and(
    eq(heartbeatRuns.id, input.runId),
    eq(heartbeatRuns.companyId, input.companyId),
    eq(heartbeatRuns.agentId, input.agentId),
  ));
}

const agentRunAuthenticationStatement = preparedStatement(db => agentRunAuthenticationQuery(db, {
  runId: sql.placeholder("runId"),
  companyId: sql.placeholder("companyId"),
  agentId: sql.placeholder("agentId"),
}).prepare("agent_run_authentication"));

export function loadAgentRunAuthentication(db: Db, input: {
  runId: string;
  companyId: string;
  agentId: string;
}) {
  return agentRunAuthenticationStatement(db).execute(input);
}
