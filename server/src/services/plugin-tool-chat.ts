import { and, desc, eq, isNull } from "drizzle-orm";
import { heartbeatRuns, issueComments, issues, type Db } from "@paperclipai/db";
import type { ToolRunChat } from "@paperclipai/plugin-sdk";
import { textAsUuid } from "../database-id-filter.js";
import { directHumanCommentCondition } from "./issue-participation.js";
import { boundRunIssueIdSql } from "./run-task-binding.js";

/**
 * Whose chat a plugin tool call comes from: set only when the run belongs to a
 * person's own chat with the agent that makes the call. It is read from the
 * stored run, so neither the agent nor the tool's arguments can name a chat.
 *
 * A session that a person opened on a run (`openedByUserId`) gets nothing: the
 * caller is then not the agent, and may not be the person whose chat it is.
 *
 * The chat can be private. The plugin learns who and when, never the words,
 * the title or the task's ID.
 */
export async function pluginToolChat(db: Db, call: {
  companyId: string;
  agentId?: string | null;
  runId?: string | null;
  openedByUserId?: string | null;
}): Promise<{ chat?: ToolRunChat }> {
  if (!call.agentId || !call.runId || call.openedByUserId) return {};
  const [chat] = await db
    .select({ issueId: issues.id, userId: issues.conversationUserId })
    .from(heartbeatRuns)
    .innerJoin(issues, and(
      eq(issues.id, textAsUuid(boundRunIssueIdSql())),
      eq(issues.companyId, heartbeatRuns.companyId),
      eq(issues.conversationAgentId, heartbeatRuns.agentId),
    ))
    .where(and(
      eq(heartbeatRuns.id, call.runId),
      eq(heartbeatRuns.companyId, call.companyId),
      eq(heartbeatRuns.agentId, call.agentId),
    ))
    .limit(1);
  if (!chat?.userId) return {};
  const [message] = await db
    .select({ id: issueComments.id, createdAt: issueComments.createdAt })
    .from(issueComments)
    .where(and(
      eq(issueComments.companyId, call.companyId),
      eq(issueComments.issueId, chat.issueId),
      eq(issueComments.authorUserId, chat.userId),
      isNull(issueComments.deletedAt),
      directHumanCommentCondition(),
    ))
    .orderBy(desc(issueComments.createdAt), desc(issueComments.id))
    .limit(1);
  return {
    chat: {
      userId: chat.userId,
      latestMessage: message ? { id: message.id, createdAt: message.createdAt.toISOString() } : null,
    },
  };
}
