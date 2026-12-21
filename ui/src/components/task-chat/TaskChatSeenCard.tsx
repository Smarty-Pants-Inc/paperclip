import { createContext, useContext, useState } from "react";
import type { AskUserQuestionsAnswer, AskUserQuestionsInteraction } from "@paperclipai/shared";
import { Inbox } from "lucide-react";
import { Button } from "@/components/ui/button";
import { acknowledgementOption, questionSetForInteraction } from "@/lib/question-card";
import { markdownToPlainText } from "@/lib/markdown-plain-text";
import { Link } from "@/lib/router";
import { describeInteractionResolutionFailure } from "@/lib/interaction-resolution-error";

// Ours: a "Seen" card is an acknowledgement question the agent raised in the same run as a chat message.
// It is drawn as one thin line at the foot of that message, not as a composer takeover or a timeline card.

type Comment = {
  id: string;
  authorType: string;
  createdAt: Date | string;
  createdByRunId?: string | null;
  runId?: string | null;
  derivedCreatedByRunId?: string | null;
  questionReceipt?: unknown;
};

export type TaskChatSeenCards = {
  /** The pending card each message carries at its foot. */
  byMessageId: ReadonlyMap<string, AskUserQuestionsInteraction>;
  /** Every such card, answered or not: none of them is drawn as a card or a receipt elsewhere. */
  hiddenIds: ReadonlySet<string>;
  submit?: (interaction: AskUserQuestionsInteraction, answers: AskUserQuestionsAnswer[]) => Promise<void> | void;
  /** Puts the cursor back in the chat's composer when a card goes. */
  focusComposer?: () => void;
};

export const TaskChatSeenCardsContext = createContext<TaskChatSeenCards | null>(null);

const at = (value: Date | string) => new Date(value).getTime();

/**
 * Ties each acknowledgement card to the latest agent message of the same run posted before it.
 * A card or a message without a run id is never tied: it is drawn as any other card.
 * Computed once per thread render from the interactions and comments the chat already loaded.
 */
export function taskChatSeenCards(interactions: readonly { kind: string }[] | undefined, comments: readonly Comment[]) {
  const byMessageId = new Map<string, AskUserQuestionsInteraction>();
  const hiddenIds = new Set<string>();
  // One pass over the comments: each agent message goes under its run, its time read once.
  const byRun = new Map<string, { id: string; at: number }[]>();
  for (const comment of comments) {
    const runId = comment.createdByRunId ?? comment.runId ?? comment.derivedCreatedByRunId;
    if (!runId || comment.authorType !== "agent" || comment.questionReceipt) continue;
    const list = byRun.get(runId) ?? [];
    list.push({ id: comment.id, at: at(comment.createdAt) });
    byRun.set(runId, list);
  }
  for (const card of (interactions ?? []) as AskUserQuestionsInteraction[]) {
    if (card.kind !== "ask_user_questions" || !card.sourceRunId || !acknowledgementOption(questionSetForInteraction(card))) continue;
    const cardAt = at(card.createdAt);
    let message: { id: string; at: number } | undefined;
    for (const candidate of byRun.get(card.sourceRunId) ?? []) if (candidate.at <= cardAt && (!message || candidate.at >= message.at)) message = candidate;
    if (!message) continue;
    if (card.status !== "pending") hiddenIds.add(card.id);
    else if (!byMessageId.has(message.id)) { byMessageId.set(message.id, card); hiddenIds.add(card.id); }
  }
  return { byMessageId, hiddenIds };
}

/** One thin line under a message: a link to the card's Inbox item and the card's one button. */
export function TaskChatSeenCard({ messageId }: { messageId: string }) {
  const seen = useContext(TaskChatSeenCardsContext);
  const [working, setWorking] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const card = seen?.byMessageId.get(messageId);
  const question = card && questionSetForInteraction(card).questions[0];
  const option = card && acknowledgementOption(questionSetForInteraction(card));
  if (!seen || !card || !question || !option) return null;
  const title = markdownToPlainText(card.title ?? question.prompt);
  const answer = async () => {
    setWorking(true);
    setError(null);
    try {
      if (!seen.submit) throw new Error("Answering this card is unavailable.");
      await seen.submit(card, [{ questionId: question.id, optionIds: [option.id] }]);
      // The card goes with its record; keep the person's place in the chat.
      seen.focusComposer?.();
    } catch (cause) {
      // A card that was already answered, cancelled or expired goes on the refetch the page makes: no error.
      const failure = describeInteractionResolutionFailure(cause);
      if (failure.kind !== "settled") { setError(failure.message); setWorking(false); }
    }
  };
  return (
    <div className="w-full min-w-0 pt-1" data-testid="task-chat-seen-card" data-interaction-id={card.id}>
      <div role="group" aria-label={`Seen card: ${title}`}
        className="flex min-h-8 w-full min-w-0 items-center gap-2 rounded-md border border-border px-2 text-xs text-muted-foreground pointer-coarse:min-h-11">
        <Link to={`/decisions?decisionId=${card.id}`}
          className="flex min-w-0 flex-1 items-center gap-1.5 rounded-sm hover:text-foreground focus-visible:outline-none focus-visible:ring-2 focus-visible:ring-ring">
          <Inbox aria-hidden className="size-3 shrink-0" />
          <span className="min-w-0 truncate">{title}</span>
        </Link>
        <Button type="button" size="xs" variant="secondary" disabled={working} aria-busy={working} aria-label={`${option.label}: ${title}`} onClick={() => void answer()}
          className="relative shrink-0 pointer-coarse:h-9 pointer-coarse:after:absolute pointer-coarse:after:inset-x-0 pointer-coarse:after:-inset-y-1">
          {option.label}
        </Button>
      </div>
      {error ? <p role="alert" className="px-1 pt-1 text-xs text-destructive">{error}</p> : null}
    </div>
  );
}
