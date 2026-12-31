import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import { issueReadSqlCondition } from "./authorization.js";
import { nativeRunKeyScope } from "./native-runtime/native-skill-test-scope.js";

/**
 * Fork: the tasks that a tool session's own tools may name: those its agent can open, for the person who opened the session or else for its
 * run's person. It is the question that the task's own page asks of the agent, so a tool tells no more than the page.
 */
export async function sessionReadableTasks(db: Db, session: { companyId: string; agentId: string | null; runId: string | null; issueId: string | null;
  createdByUserId?: string | null; identityContextId?: string | null; responsibleUserId?: string | null }) {
  const [run] = session.runId ? await db.select({ person: heartbeatRuns.responsibleUserId, contextSnapshot: sql`jsonb_build_object(
      'paperclipAgentJwtScope', ${heartbeatRuns.contextSnapshot}->'paperclipAgentJwtScope', 'paperclipSkillTest', ${heartbeatRuns.contextSnapshot}->'paperclipSkillTest',
      'paperclipIssue', jsonb_build_object('workMode', ${heartbeatRuns.contextSnapshot}->'paperclipIssue'->'workMode'))` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, session.runId), eq(heartbeatRuns.companyId, session.companyId))) : [];
  return issueReadSqlCondition(db, { type: "agent", source: "agent_jwt", companyId: session.companyId, agentId: session.agentId, runId: session.runId,
    keyScope: nativeRunKeyScope({ contextSnapshot: run?.contextSnapshot, issueId: session.issueId ?? "" }),
    ignoreOwnerPrimary: !!session.createdByUserId, // What an owner's primary agent reads beyond that is not for whoever opens a session with it.
    onBehalfOfUserId: session.createdByUserId ?? (session.identityContextId ? session.responsibleUserId : run?.person ?? session.responsibleUserId) ?? null });
}
