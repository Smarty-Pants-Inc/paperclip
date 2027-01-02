import type { QueryClient } from "@tanstack/react-query";
import type { IssueComment, IssueRecentComments } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { readFromIssueChatBootstrap } from "./issue-chat-bootstrap";
import { isRestoredSavedRead } from "./persisted-query-cache";
import { queryKeys } from "./queryKeys";

export function mergeWindowComments(...windows: readonly IssueComment[][]): IssueComment[] {
  return [...new Map(windows.flat().map((comment) => [comment.id, comment])).values()]
    .sort((a, b) => new Date(a.createdAt).getTime() - new Date(b.createdAt).getTime() || a.id.localeCompare(b.id));
}

/** Fork: the one notice about waiting agent messages. The server rewrites it, however old its row is, and puts it at the end when a new wait begins.
 * So its place says nothing of what this page has read: no read may go on from it, or the messages it has passed would be missing. */
const isWaitingNotice = (comment: IssueComment) => comment.authorType === "system" && /^(No a|A)gent messages waiting/.test(comment.presentation?.title ?? "");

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
      const notice = previous.comments.find(isWaitingNotice);
      // A comment that a link has led to can be newer than what this page has read: only the rows up to the saved cursor are known to have no gap after them.
      const ordered = mergeWindowComments(previous.comments), end = ordered.findIndex((comment) => comment.id === previous.latestCommentId);
      const known = ordered.slice(0, end < 0 ? ordered.length : end + 1).filter((comment) => !isWaitingNotice(comment));
      let cursor = notice && previous.latestCommentId === notice.id ? known.at(-1)?.id ?? null : previous.latestCommentId;
      const incoming: IssueComment[] = [];
      // Fork: withdrawn messages are gone, and with them the saved cursor and any number of rows before it. In a chat, any
      // known row that the fresh window still holds joins the two: every later message is in that window. Reading from the
      // start instead put a long chat's whole history on every open page. Only a chat's window is one unbroken stretch, and
      // it names its oldest row. A task's holds a person's last message too, however old, and says nothing of what lies between.
      const fresh = new Set(snapshot.comments.map((comment) => comment.id));
      const noticeNow = notice && (snapshot.comments.find((comment) => comment.id === notice.id)
        ?? await issuesApi.getComment(issueRef, notice.id, { signal }).catch(() => null));
      if (cursor && snapshot.oldestCommentId !== undefined && !fresh.has(cursor) && known.some((comment) => fresh.has(comment.id))) {
        cursor = snapshot.latestCommentId;
      }
      // Canceling queued input deletes its comment, including a saved cursor.
      // Retry from the observed rows before it, the newest first, then from the
      // start if all of them were also deleted. Never advance to the preview past
      // unread replies. Fork: nor jump to the oldest one while a later one is still
      // there: in a task that can be a message from long ago, and all since would be read.
      const recoveryAnchors = [...known.map((comment) => comment.id).filter((id) => id !== cursor).reverse(), null];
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
        // Fork: nor from the notice at the end of a full page. It can move before the next one is read, which then holds it again.
        const next = page.findLast((comment) => !isWaitingNotice(comment))?.id ?? cursor;
        if (next === cursor) break;
        cursor = next;
        if (page.length < 50 || page.some((comment) => comment.id === snapshot.latestCommentId)) break;
      }
      return {
        ...snapshot,
        hasMore: previous.hasMore,
        oldestCommentId: previous.oldestCommentId,
        latestCommentId: incoming.at(-1)?.id ?? snapshot.latestCommentId,
        comments: mergeWindowComments(previous.comments, incoming, snapshot.comments, noticeNow ? [noticeNow] : []),
      };
    },
  };
}
