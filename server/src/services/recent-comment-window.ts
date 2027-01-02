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
  // Reusing earlier comments only works if the initial task view can
  // still show the start of this reply. Use the existing spare rows;
  // never widen the query, split a fast-response pair or cross runs.
  if (!conversation && end === size && edge?.createdByRunId && edge.origin !== "fast_response") {
    while (end < size + extra && rows[end]?.createdByRunId === edge.createdByRunId &&
           rows[end]?.origin !== "fast_response") end++;
  }
  return rows.slice(0, end);
}
