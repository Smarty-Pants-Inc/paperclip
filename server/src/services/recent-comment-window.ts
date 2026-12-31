import type { issueComments } from "@paperclipai/db";

type Comment = typeof issueComments.$inferSelect;

const extra = 3;
const taskSize = 4;
const conversationSize = 20;
export const taskCommentLimit = taskSize + extra + 2 + 1;
export const conversationCommentLimit = conversationSize + extra + 1;

/** Keep an agent's last answer to the person's last message, however many notices were saved after it. */
export function answerToKeep(human: Comment | undefined, agent: Comment | undefined): Comment[] {
  return agent && (!human || agent.createdAt >= human.createdAt) ? [agent] : [];
}

export function recentReplyWindow(rows: Comment[], conversation: boolean) {
  const size = conversation ? conversationSize : taskSize;
  let end = size;
  const edge = rows[size - 1];
  const next = rows[size];
  if (edge?.createdByRunId && next?.createdByRunId === edge.createdByRunId &&
      rows[size + 1]?.origin === "fast_response") end++;
  if (rows[end]?.origin === "fast_response") end++;
  if (rows[end - 1]?.origin === "fast_response" && rows[end]?.authorUserId) end++;
  return rows.slice(0, end);
}
