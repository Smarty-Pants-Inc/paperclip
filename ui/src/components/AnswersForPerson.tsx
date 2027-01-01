import { useContext } from "react";
import { QueryClientContext, useQuery } from "@tanstack/react-query";
import type { AnswerForPerson, IssueThreadInteraction } from "@paperclipai/shared";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { Link } from "@/lib/router";
import { cn } from "@/lib/utils";
import { approvalsApi } from "../api/approvals";
import { issuesApi } from "../api/issues";
import { queryKeys } from "../lib/queryKeys";

/** `updatedAt` is the item's own: each answer changes it, and then the list is read again. */
type Item = ({ approvalId: string } | { issueId: string; interactionId: string }) & { updatedAt: Date | string | undefined };
type People = { viewerId?: string | null; personLabel?: (userId: string) => string | null | undefined };

export function answersForPersonQuery(item: Item) {
  const [id, queryKey] = "approvalId" in item ? [item.approvalId, queryKeys.approvals.answersForPerson(item.approvalId)]
    : [item.interactionId, queryKeys.issues.answersForPerson(item.issueId, item.interactionId)];
  return {
    queryKey: [...queryKey, String(item.updatedAt ?? "")],
    queryFn: () => "approvalId" in item ? approvalsApi.answersForPerson(item.approvalId) : issuesApi.answersForPerson(item.issueId, item.interactionId),
    staleTime: 60_000,
    refetchOnWindowFocus: false,
    // The same item's list stays in sight while it is read again, never another item's.
    placeholderData: (shown: { answers: AnswerForPerson[] } | undefined, query?: { queryKey: readonly unknown[] }) => query?.queryKey.includes(id) ? shown : undefined,
  };
}

/** Which words stood behind the answer: a link for a reader who may open that chat, a plain sentence for everybody else. */
function Words({ answer, isViewer }: { answer: AnswerForPerson; isViewer: boolean }) {
  if (!answer.words) return null;
  const { message } = answer.words;
  return <>{" "}{message
    ? <Link to={`/issues/${message.issueId}#comment-${message.commentId}`} className="underline underline-offset-2 hover:text-foreground">
      {isViewer ? "What you wrote" : "What they wrote"}</Link>
    : isViewer ? "You had written to your main agent since this came up." : "They had written to their main agent since this came up."}</>;
}

function Answers({ item, lastStands, footerNames, viewerId, personLabel, className }: People & { item: Item; className?: string;
  /** Whether the item is closed with the last of these answers. Otherwise it is open, or somebody else decided it after them. */ lastStands: boolean;
  /** Whom a card's own footer names already: who answered, and for whom. */ footerNames?: { agentId?: string | null; forUserId?: string | null } }) {
  const { data } = useQuery(answersForPersonQuery(item));
  if (!data?.answers.length) return null;
  return <ul className={cn("mt-1 space-y-1 text-xs text-muted-foreground", className)} data-testid="answers-for-person">
    {data.answers.map((answer, index) => {
      const isViewer = answer.forUserId === viewerId;
      const named = footerNames?.agentId === answer.agentId && footerNames.forUserId === answer.forUserId;
      const stands = lastStands && index === data.answers.length - 1;
      return <li key={`${answer.agentId}:${answer.answeredAt}`}>
        {named ? null : <>Answered {stands ? "" : "earlier "}by <span className="font-medium text-foreground">{answer.agentName}</span>, for {isViewer ? "you" : personLabel?.(answer.forUserId) ?? "someone else"}.{" "}</>}
        {answer.reason ? <span className={cn("break-words", ANALYTICS_MASK_CLASS)}>{answer.reason}</span> : null}
        <Words answer={answer} isViewer={isViewer} />
      </li>;
    })}
  </ul>;
}

/**
 * What a person's primary agent said each time it answered this card or approval for them: its reason, and the person's words
 * behind it. Its caller asks whether the agent ever answered, never who finished the item: the person can look it up afterwards too.
 */
export function AnswersForPerson(props: Parameters<typeof Answers>[0]) {
  // The card is also drawn where nothing can be fetched, as in an export.
  return useContext(QueryClientContext) ? <Answers {...props} /> : null;
}

/**
 * Whether a primary agent ever answered on this card for its person. The card's own fields name only whoever finished it. On a
 * card with several verdicts each item keeps who gave its own, while the card is open and after somebody else gave the last one.
 */
const everAnsweredForPerson = (card: IssueThreadInteraction) => Boolean(card.resolvedForUserId)
  || (card.kind === "request_item_verdicts" && Boolean(card.result?.items.some((item) => item.resolvedForUserId)));

/** The same for a card, open or closed. The one place that says when a card has such a history to show. */
export function CardAnswersForPerson({ card, ...props }: People & { card: IssueThreadInteraction } & Pick<Parameters<typeof Answers>[0], "footerNames" | "className">) {
  if (!everAnsweredForPerson(card)) return null;
  return <AnswersForPerson {...props} item={{ issueId: card.issueId, interactionId: card.id, updatedAt: card.updatedAt }} lastStands={Boolean(card.resolvedForUserId)} />;
}
