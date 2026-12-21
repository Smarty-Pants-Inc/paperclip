import type { issueComments } from "@paperclipai/db";

type Comment = typeof issueComments.$inferSelect;

const extra = 3;
const taskSize = 4;
const conversationSize = 20;
export const taskCommentLimit = taskSize + extra + 2 + 1;
export const conversationCommentLimit = conversationSize + extra + 1;

export function recentReplyWindow(rows: Comment[], conversation: boolean) {
  const size = conversation ? conversationSize : taskSize;
  let end = size;
  const edge = rows[size - 1];
  const next = rows[size];
  if (edge?.createdByRunId && next?.createdByRunId === edge.createdByRunId &&
      rows[size + 1]?.origin === "fast_response") end++;
  if (rows[end]?.origin === "fast_response") end++;
  if (rows[end - 1]?.origin === "fast_response" && rows[end]?.authorUserId) end++;
  // A deleted comment is a tombstone: keep it in the window even after later
  // ordinary notes push it out, so its run still knows which final it owned.
  if (rows.slice(end).some(row => row.deletedAt)) {
    return rows.filter((row, index) => index < end || row.deletedAt);
  }
  return rows.slice(0, end);
}
