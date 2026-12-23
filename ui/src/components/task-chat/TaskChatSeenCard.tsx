import { createContext, useContext, useEffect, useRef, useState } from "react";
import type { AskUserQuestionsAnswer, AskUserQuestionsInteraction } from "@paperclipai/shared";
import { Inbox } from "lucide-react";
import { Button } from "@/components/ui/button";
import { acknowledgementOfCard, questionSetForInteraction } from "@/lib/question-card";
import { markdownToPlainText } from "@/lib/markdown-plain-text";
import { Link } from "@/lib/router";
import { interactionQuestionDraftKey, retireQuestionDraft } from "@/lib/question-draft";
import { questionImages } from "./question-images";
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
  /** The pending cards each message carries at its foot, in the list's order. */
  byMessageId: ReadonlyMap<string, readonly AskUserQuestionsInteraction[]>;
  /** Every such card, answered or not: none of them is drawn as a card or a receipt elsewhere. */
  hiddenIds: ReadonlySet<string>;
  userId?: string | null;
  submit?: (interaction: AskUserQuestionsInteraction, answers: AskUserQuestionsAnswer[]) => Promise<void> | void;
};

export const TaskChatSeenCardsContext = createContext<TaskChatSeenCards | null>(null);

const at = (value: Date | string) => new Date(value).getTime();

/**
 * Ties each acknowledgement card to the latest agent message of the same run posted at or before it, else to the first
 * one after it (a note written as reply text is saved after its card). With no run id on either, it is drawn as any card.
 * Computed once per thread render from the interactions and comments the chat already loaded.
 */
export function taskChatSeenCards(interactions: readonly { kind: string }[] | undefined, comments: readonly Comment[]) {
  const byMessageId = new Map<string, AskUserQuestionsInteraction[]>();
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
    if (card.kind !== "ask_user_questions" || !card.sourceRunId || !acknowledgementOfCard(card)) continue;
    const cardAt = at(card.createdAt);
    let message: { id: string; at: number } | undefined;
    for (const next of byRun.get(card.sourceRunId) ?? []) if (!message || (next.at <= cardAt ? message.at > cardAt || next.at >= message.at : next.at < message.at)) message = next;
    if (!message) continue;
    hiddenIds.add(card.id);
    if (card.status === "pending") byMessageId.set(message.id, [...(byMessageId.get(message.id) ?? []), card]);
  }
  return { byMessageId, hiddenIds };
}

/**
 * Plain Paperclip retires a card's saved answer draft once the card is no longer pending, in the card it draws. A Seen card is
 * never drawn as a card, so this does it here, once for each card that has settled, however it settled (answered here or in the
 * Inbox, cancelled or expired). One effect for the thread, no fetch.
 */
export function useSeenCardDraftCleanup(interactions: readonly { kind: string }[] | undefined, hiddenIds: ReadonlySet<string>, userId?: string | null) {
  const retired = useRef(new Set<string>());
  useEffect(() => {
    for (const card of (interactions ?? []) as AskUserQuestionsInteraction[]) {
      if (card.kind !== "ask_user_questions" || card.status === "pending" || !hiddenIds.has(card.id) || retired.current.has(card.id)) continue;
      retired.current.add(card.id);
      retireQuestionDraft(interactionQuestionDraftKey(card, userId));
    }
  }, [interactions, hiddenIds, userId]);
}

/** The thin lines under a message, one for each pending card tied to it. */
export function TaskChatSeenCard({ messageId }: { messageId: string }) {
  const cards = useContext(TaskChatSeenCardsContext)?.byMessageId.get(messageId);
  return cards ? <>{cards.map(card => <TaskChatSeenLine key={card.id} card={card} />)}</> : null;
}

/** One thin line: a link to the card's Inbox item and the card's one button. The state is the card's own. */
function TaskChatSeenLine({ card }: { card: AskUserQuestionsInteraction }) {
  const seen = useContext(TaskChatSeenCardsContext);
  const [working, setWorking] = useState(false);
  const [error, setError] = useState<string | null>(null);
  const lineRef = useRef<HTMLDivElement>(null);
  const question = questionSetForInteraction(card).questions[0];
  const option = acknowledgementOfCard(card);
  if (!seen || !question || !option) return null;
  const title = markdownToPlainText(card.title ?? question.prompt);
  const answer = async () => {
    setWorking(true);
    setError(null);
    // The line goes with its card, so take the message's answer group now, before the answer.
    const group = lineRef.current?.closest<HTMLElement>("[data-seen-focus-target]");
    try {
      if (!seen.submit) throw new Error("Answering this card is unavailable.");
      await seen.submit(card, [{ questionId: question.id, optionIds: [option.id] }]);
      // The card goes with its record. Focus the message it hung under, never the composer: on a phone that raises the keyboard.
      group?.focus({ preventScroll: true });
      // Plain Paperclip's own send clears the files staged for the card once it succeeds (QuestionForm.tsx), under the form's own key. The line has
      // no form, so it makes that same call, only after the answer went through, and a clear that fails is dropped: the card is answered.
      void questionImages(interactionQuestionDraftKey(card, seen.userId) ?? card.id).clear().catch(() => undefined);
    } catch (cause) {
      // A card that was already answered, cancelled or expired goes on the refetch the page makes: no error.
      const failure = describeInteractionResolutionFailure(cause);
      if (failure.kind !== "settled") { setError(failure.message); setWorking(false); }
    }
  };
  return (
    <div ref={lineRef} className="w-full min-w-0 pt-1" data-testid="task-chat-seen-card" data-interaction-id={card.id}>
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
