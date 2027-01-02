import type { QueryClient } from "@tanstack/react-query";
import type { IssueComment, IssueRecentComments } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { readFromIssueChatBootstrap } from "./issue-chat-bootstrap";
import { isRestoredSavedRead } from "./persisted-query-cache";
import { queryKeys } from "./queryKeys";

export function mergeWindowComments(...windows: readonly IssueComment[][]): IssueComment[] {
  const byId = new Map<string, IssueComment>();
  for (const rows of windows) {
    for (const comment of rows) {
      // An older page or local acknowledgement must not undo a confirmed deletion.
      if (!comment.deletedAt && byId.get(comment.id)?.deletedAt) continue;
      byId.set(comment.id, comment);
    }
  }
  return [...byId.values()]
    .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime() || a.id.localeCompare(b.id));
}

export function getIssueRecentCommentsQueryOptions(queryClient: QueryClient, issueRef: string) {
  const recentKey = [...queryKeys.issues.comments(issueRef), "recent"] as const;
  return {
    queryKey: recentKey,
    queryFn: async ({ signal }: { signal: AbortSignal }): Promise<IssueRecentComments> => {
      // A window restored from the saved read cache was never confirmed in this
      // page (a comment may have been deleted since): read it like a cold open
      // and replace it, never merge it.
      const previous = isRestoredSavedRead(queryClient, recentKey) ? undefined : queryClient.getQueryData<IssueRecentComments>(recentKey);
      // A cold open may already have this window in a loading bootstrap.
      if (!previous) {
        return readFromIssueChatBootstrap(queryClient, recentKey, issueRef, (item) => item.recentComments, () => issuesApi.recentComments(issueRef, { signal }));
      }
      const snapshot = await issuesApi.recentComments(issueRef, { signal });
      // A burst can contain more than the cold-open window. Catch up from the
      // saved cursor instead of dropping messages between two invalidations.
      let cursor = previous.latestCommentId;
      const incoming: IssueComment[] = [];
      // Fork: withdrawn messages are gone, and with them the saved cursor and any number of rows before it. In a chat, any
      // known row that the fresh window still holds joins the two: every later message is in that window. Reading from the
      // start instead put a long chat's whole history on every open page. Only a chat's window is one unbroken stretch, and
      // it names its oldest row. A task's holds a person's last message too, however old, and says nothing of what lies between.
      const fresh = new Set(snapshot.comments.map((comment) => comment.id));
      if (cursor && snapshot.oldestCommentId !== undefined && !fresh.has(cursor) && previous.comments.some((comment) => fresh.has(comment.id))) {
        cursor = snapshot.latestCommentId;
      }
      // Canceling queued input deletes its comment, including a saved cursor.
      // Retry from an earlier observed row, then from the oldest one, then from
      // the start if those rows were also deleted. Never advance to the preview
      // past unread replies.
      const earlier = previous.comments.findLast((comment) => comment.id !== cursor)?.id ?? null;
      const oldest = previous.comments[0]?.id ?? null;
      const recoveryAnchors = [...new Set([earlier, oldest === cursor ? null : oldest, null])];
      while (cursor !== snapshot.latestCommentId) {
        const page = await issuesApi.listComments(issueRef, {
          order: "asc",
          ...(cursor ? { after: cursor } : {}),
          limit: 50,
        }, { signal });
        if (signal.aborted) throw new DOMException("Aborted", "AbortError");
        if (!page.length) {
          if (cursor && recoveryAnchors.length) {
            cursor = recoveryAnchors.shift() ?? null;
            continue;
          }
          break;
        }
        incoming.push(...page);
        const next = page.at(-1)!.id;
        if (next === cursor) break;
        cursor = next;
        if (page.length < 50 || page.some((comment) => comment.id === snapshot.latestCommentId)) break;
      }
      return {
        ...snapshot,
        hasMore: previous.hasMore,
        oldestCommentId: previous.oldestCommentId,
        latestCommentId: incoming.at(-1)?.id ?? snapshot.latestCommentId,
        comments: mergeWindowComments(previous.comments, incoming, snapshot.comments),
      };
    },
  };
}
