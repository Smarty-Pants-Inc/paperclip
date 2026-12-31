import { createContext, useContext, useMemo, type ReactNode } from "react";
import { keepPreviousData, skipToken, useQuery } from "@tanstack/react-query";
import { isUuidLike, type IssueCommentSignIn } from "@paperclipai/shared";
import { issuesApi } from "../../api/issues";
import { queryKeys } from "../../lib/queryKeys";

type OwnMessage = {
  id: string; authorUserId?: string | null; authorAgentId?: string | null; deletedAt?: Date | string | null;
  createdAt: Date | string; updatedAt: Date | string;
};
/** `detail` is always there for a pointer; `note` stands in the line. */
type SignInWords = { note: string | null; detail: string };

const EMPTY: ReadonlyMap<string, SignInWords> = new Map();
const CommentSignInsContext = createContext(EMPTY);
const time = (value: Date | string) => new Date(value).getTime() || 0;
const since = (value: string, timeStyle: "short" | "medium") => new Date(value).toLocaleString(undefined, { dateStyle: "medium", timeStyle });

/**
 * A `note` only when the messages came through more than one sign-in; it names the time when two are of the same kind,
 * to the second when they are of the same minute. Each sign-in is put into words once, however many messages it has.
 */
function inWords(signIns: readonly IssueCommentSignIn[]): ReadonlyMap<string, SignInWords> {
  const key = (entry: IssueCommentSignIn) => `${entry.label}\n${entry.signedInAt}`;
  const distinct = new Map(signIns.map(entry => [key(entry), { label: entry.label, at: entry.signedInAt, short: since(entry.signedInAt, "short") }]));
  const words = new Map([...distinct].map(([id, own]) => {
    const twins = [...distinct].filter(([other, entry]) => other !== id && entry.label === own.label);
    const at = twins.some(([, entry]) => entry.short === own.short) ? since(own.at, "medium") : own.short;
    return [id, { note: distinct.size > 1 ? `${own.label}${twins.length ? `, since ${at}` : ""}` : null, detail: `Sent through ${own.label}, since ${at}` }];
  }));
  return new Map(signIns.map(entry => [entry.commentId, words.get(key(entry))!]));
}

/** The sign-ins the reader's own messages on this page came through. Asked again when one is written, edited or loaded. */
export function CommentSignInsProvider({ companyId, issueId, userId, comments, children }: {
  companyId?: string | null; issueId?: string | null; userId?: string | null; comments: readonly OwnMessage[]; children: ReactNode;
}) {
  const own = useMemo(() => {
    // Only saved messages have a UUID; the page also shows drafts on their way and answered cards as the reader's own.
    const mine = userId ? comments.filter(comment => comment.authorUserId === userId && !comment.authorAgentId &&
      !comment.deletedAt && isUuidLike(comment.id)) : [];
    if (!mine.length) return null;
    const oldest = mine.reduce((first, comment) => time(comment.createdAt) < time(first.createdAt) ? comment : first).id;
    const changed = mine.reduce((latest, comment) => Math.max(latest, time(comment.updatedAt)), 0);
    return { oldest, updated: new Map(mine.map(comment => [comment.id, time(comment.updatedAt)])), revision: `${oldest}:${mine.length}:${changed}` };
  }, [comments, userId]);
  const { data } = useQuery({
    queryKey: queryKeys.issues.commentSignIns(companyId ?? "", issueId ?? "", userId ?? "", own?.revision ?? ""),
    queryFn: issueId && own ? () => issuesApi.listCommentSignIns(issueId, own.oldest) : skipToken,
    staleTime: Infinity, placeholderData: keepPreviousData,
  });
  // While a newer answer is on its way, a message edited since shows none, not the sign-in of its earlier words.
  const words = useMemo(() => data && own ? inWords(data.filter(entry => own.updated.get(entry.commentId) === time(entry.updatedAt))) : EMPTY, [data, own]);
  return <CommentSignInsContext.Provider value={words}>{children}</CommentSignInsContext.Provider>;
}

export function useCommentSignIn(commentId: string | null): SignInWords | null {
  const words = useContext(CommentSignInsContext);
  return commentId ? words.get(commentId) ?? null : null;
}
