import { useContext } from "react";
import { QueryClientContext, useQuery } from "@tanstack/react-query";
import type { AnswerForPerson } from "@paperclipai/shared";
import { ANALYTICS_MASK_CLASS } from "@/lib/analytics/privacy";
import { Link } from "@/lib/router";
import { cn } from "@/lib/utils";
import { approvalsApi } from "../api/approvals";
import { issuesApi } from "../api/issues";
import { queryKeys } from "../lib/queryKeys";

type Item = { approvalId: string } | { issueId: string; interactionId: string };

/** Which words stood behind the answer: a link for a reader who may open that chat, a plain sentence for everybody else. */
function Words({ answer, isViewer }: { answer: AnswerForPerson; isViewer: boolean }) {
  if (!answer.words) return null;
  const { message } = answer.words;
  return <>{" "}{message
    ? <Link to={`/issues/${message.issueId}#comment-${message.commentId}`} className="underline underline-offset-2 hover:text-foreground">
      {isViewer ? "What you wrote" : "What they wrote"}</Link>
    : isViewer ? "You had written to your main agent since this came up." : "They had written to their main agent since this came up."}</>;
}

function Answers({ item, viewerId, personLabel, namesWho = false }: { item: Item; viewerId?: string | null; personLabel?: (userId: string) => string | null | undefined;
  /** Whether it says who answered for whom. A card's own footer does that already. */ namesWho?: boolean }) {
  const approval = "approvalId" in item;
  const { data } = useQuery({
    queryKey: approval ? queryKeys.approvals.answersForPerson(item.approvalId) : queryKeys.issues.answersForPerson(item.issueId, item.interactionId),
    queryFn: () => approval ? approvalsApi.answersForPerson(item.approvalId) : issuesApi.answersForPerson(item.issueId, item.interactionId),
    staleTime: 60_000,
    refetchOnWindowFocus: false,
  });
  if (!data?.answers.length) return null;
  return <ul className="mt-1 space-y-1 text-xs text-muted-foreground" data-testid="answers-for-person">
    {data.answers.map((answer) => {
      const isViewer = answer.forUserId === viewerId;
      return <li key={`${answer.agentId}:${answer.answeredAt}`}>
        {namesWho ? <>Answered by <span className="font-medium text-foreground">{answer.agentName}</span>, for {isViewer ? "you" : personLabel?.(answer.forUserId) ?? "someone else"}.{" "}</> : null}
        {answer.reason ? <span className={cn("break-words", ANALYTICS_MASK_CLASS)}>{answer.reason}</span> : null}
        <Words answer={answer} isViewer={isViewer} />
      </li>;
    })}
  </ul>;
}

/** What a person's primary agent said when it answered this card or approval for them: its reason, and the person's words behind it. */
export function AnswersForPerson(props: Parameters<typeof Answers>[0]) {
  // The card is also drawn where nothing can be fetched, as in an export.
  return useContext(QueryClientContext) ? <Answers {...props} /> : null;
}
