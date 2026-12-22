// Fork: one automatic successor of an unanswered Codex resume. The failed
// follower did not write the conversation. Only the task's live writer can.
import { and, eq, sql } from "drizzle-orm";
import { agents, agentTaskSessions, heartbeatRuns, instanceSettings, issues, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";

/** No process-local cache: an operator can withdraw permission between the
 * failed attach, settlement, delivery and claim. Within a transaction the
 * share lock serializes that decision with the operator's settings write. */
export async function codexResumeTimeoutEnabled(db: Pick<Db, "select">) {
  const [row] = await db.select({
    enabled: sql<boolean>`${instanceSettings.experimental}->'enableCodexResumeTimeoutRecovery' = 'true'::jsonb`,
  }).from(instanceSettings).where(eq(instanceSettings.singletonKey, "default")).for("share");
  return row?.enabled === true;
}

export type CodexRelease = {
  status: string; statusVersion: number; lastStatusDecisionId: string | null;
  sourceRunId: string; writerRunId: string | null;
  nativeSessionId: string; sessionId: string; providerSessionId: string;
};

type Scope = { companyId: string; agentId: string; issueId: string };

// Match getTaskSession: an older issue may also have an identifier-keyed
// pointer. Pick the current one first, never search past it for an old match.
async function currentWriter(tx: Db, { companyId, agentId, issueId }: Scope) {
  const [row] = await tx.select({ writer: agentTaskSessions.lastRunId,
    session: sql<string | null>`${agentTaskSessions.sessionParamsJson}->>'sessionId'`,
  }).from(agentTaskSessions).where(and(eq(agentTaskSessions.companyId, companyId),
    eq(agentTaskSessions.agentId, agentId), eq(agentTaskSessions.adapterType, "paperclip_runner"),
    sql`(${agentTaskSessions.taskKey} = ${issueId} or ${agentTaskSessions.taskKey} =
      (select identifier from ${issues} where company_id = ${companyId} and id = ${issueId}))`,
    sql`(${agentTaskSessions.sessionParamsJson} is not null or nullif(${agentTaskSessions.sessionDisplayId}, '') is not null)`,
  )).orderBy(sql`${agentTaskSessions.updatedAt} desc, (${agentTaskSessions.taskKey} = ${issueId}) desc`).limit(1)
    .for("share", { of: agentTaskSessions });
  return row;
}

export async function codexRelease(tx: Db, issue: typeof issues.$inferSelect, run: typeof heartbeatRuns.$inferSelect): Promise<CodexRelease> {
  const checkpoint = parseObject(run.runnerProfileJson?.sessionCheckpoint);
  const row = await currentWriter(tx, { companyId: run.companyId, agentId: run.agentId, issueId: issue.id });
  return {
    sourceRunId: run.id, writerRunId: row?.writer ?? null, nativeSessionId: run.nativeSessionId ?? "",
    sessionId: typeof checkpoint.sessionId === "string" ? checkpoint.sessionId : "",
    providerSessionId: typeof checkpoint.providerSessionId === "string" ? checkpoint.providerSessionId : "",
    // Settlement releases the failed run's own block to todo in this transaction.
    status: issue.status === "blocked" ? "todo" : issue.status,
    statusVersion: issue.statusVersion + Number(issue.status === "blocked"), lastStatusDecisionId: issue.lastStatusDecisionId,
  };
}

export function codexDecision(run: Pick<typeof heartbeatRuns.$inferSelect, "contextSnapshot" | "wakeupRequestId">) {
  const decision = run.contextSnapshot?.codexResumeDecision as (CodexRelease & { wakeId: string }) | undefined;
  return decision && run.wakeupRequestId && decision.wakeId === run.wakeupRequestId ? decision : null;
}

export function codexTaskCurrent(task: Pick<typeof issues.$inferSelect, "status" | "statusVersion" | "lastStatusDecisionId">,
  release: CodexRelease, checkedOut = false) {
  return (release.status === "todo" || release.status === "in_progress") && task.status === (checkedOut ? "in_progress" : release.status)
    && task.statusVersion === release.statusVersion + Number(checkedOut && release.status === "todo")
    && task.lastStatusDecisionId === release.lastStatusDecisionId;
}

export function configuredForCodex(agent: Pick<typeof agents.$inferSelect, "adapterType" | "adapterConfig">) {
  return agent.adapterType === "paperclip_runner" && (agent.adapterConfig?.provider ?? "codex") === "codex";
}

/** Under the caller's task lock. Share the exact pointer through this gate,
 * not across Runner I/O. Reset Sessions and a provider change revoke it. */
export async function codexResumeRefusal(tx: Db, scope: Scope, release: CodexRelease) {
  const [agent] = await tx.select({ adapterType: agents.adapterType, adapterConfig: agents.adapterConfig }).from(agents)
    .where(and(eq(agents.companyId, scope.companyId), eq(agents.id, scope.agentId))).for("share");
  if (!agent || !configuredForCodex(agent)) return "provider_changed";
  const row = await currentWriter(tx, scope);
  if (!release.writerRunId || !release.nativeSessionId || !release.sessionId || !release.providerSessionId ||
      row?.writer !== release.writerRunId || row.session !== release.nativeSessionId) return "session_changed";
  return await codexResumeTimeoutEnabled(tx) ? null : "automatic_resume_disabled";
}
