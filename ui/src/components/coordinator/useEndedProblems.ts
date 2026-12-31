import { useCallback, useEffect, useRef, useState } from "react";
import type { AttentionItem, Issue } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { attentionObligationEvidence, type FoldedAttentionObligations } from "@/lib/attention-obligations";

/** The card as it last stood, with the lines folded into it, so that it keeps its height. `moving` once its task was read. */
type EndedProblem = { item: AttentionItem; evidence: readonly AttentionItem[]; moving: boolean };
const NONE: ReadonlyMap<string, EndedProblem> = new Map();
const cardKey = (item: AttentionItem) => `${item.sourceKind}:${item.subject.id}`;
/** One time a card came, as it then read: the same task stuck anew has another id, also with the same instruction. */
export const attentionOccurrence = (item: AttentionItem) => `${item.id} ${item.changeFingerprint}`;
const taskIds = (item: AttentionItem) => [item.relatedIssue?.id, item.subject.kind === "issue" ? item.subject.id : undefined,
  typeof item.subject.metadata?.issueId === "string" ? item.subject.metadata.issueId : undefined].filter((id): id is string => Boolean(id));

type CompleteRead = { folded: FoldedAttentionObligations; items: readonly AttentionItem[] };
/** `problems`: the live ones of the last complete read. `cards`: those that left it by themselves. */
type State = { scope: string; read: CompleteRead | null; problems: ReadonlyMap<string, EndedProblem>; cards: ReadonlyMap<string, EndedProblem> };

/** Another view, also one without a read of its own, ends what the last one kept: coming back starts from the server's list. */
function advance(state: State, scope: string, read: CompleteRead | null, handled: Map<string, string>): State {
  const from = state.scope === scope ? state : { scope, read: null, problems: NONE, cards: NONE };
  if (!read) return from;
  const problems = new Map(read.folded.cards.filter(item => item.sourceKind === "blocker_attention")
    .map(item => [cardKey(item), { item, evidence: attentionObligationEvidence(read.folded, item), moving: false }]));
  for (const [key, { item }] of problems) if (handled.get(key) !== attentionOccurrence(item)) handled.delete(key);
  const openTasks = new Set(read.items.flatMap(taskIds));
  const stillOpen = (item: AttentionItem) => taskIds(item).some(id => openTasks.has(id));
  const next = new Map([...from.problems, ...from.cards].filter(([key, { item }]) => !problems.has(key) && !handled.has(key) && !stillOpen(item)));
  const same = next.size === from.cards.size && [...next.keys()].every(key => from.cards.has(key));
  return { scope, read, problems, cards: same ? from.cards : next };
}

/** The blocked task itself: a card about the end of a blocker chain names it as its related task. */
const blockedTaskId = (item: AttentionItem) => item.relatedIssue?.id ?? item.subject.id;
function isStillStuck(task: Issue) {
  const attention = task.blockerAttention;
  return task.status === "blocked" && (Boolean(task.unblockDescriptor) ||
    Boolean(attention && !attention.blockingTreeLive && (attention.state === "stalled" || attention.state === "needs_attention")));
}

/**
 * Fork: a stuck task that moves again while the person has the Inbox open keeps its card, greyed, until they leave the
 * page or the view. Without this it vanished under their eyes, and they could not tell whether it was solved or lost.
 * A card can also leave because the person closed or answered it, here (`markHandled`) or in another window, or because
 * it went to somebody else. So its task is read once, and only a task that is no longer stuck keeps its card. `read` is
 * null while there is no complete read for this scope.
 */
export function useEndedProblems(scope: string, read: CompleteRead | null) {
  /** What the person closed or answered here (attentionOccurrence). */
  const handled = useRef(new Map<string, string>());
  const markHandled = useCallback((item: AttentionItem, isHandled: boolean) => {
    if (isHandled) handled.current.set(cardKey(item), attentionOccurrence(item)); else handled.current.delete(cardKey(item));
  }, []);
  const [state, setState] = useState<State>({ scope, read: null, problems: NONE, cards: NONE });
  // In the render that first lacks the card, not after it: no frame is without it, and nothing takes it for gone.
  let current = state;
  if (state.scope !== scope || (read && state.read !== read)) {
    if (state.scope !== scope) handled.current.clear();
    current = advance(state, scope, read, handled.current);
    setState(current);
  }
  const asked = useRef(new Set<EndedProblem>());
  useEffect(() => {
    for (const [key, problem] of state.cards) {
      if (problem.moving || asked.current.has(problem)) continue;
      asked.current.add(problem);
      // A read that fails proves nothing: the card leaves, as it would without this.
      void issuesApi.get(blockedTaskId(problem.item)).then(task => !isStillStuck(task), () => false).then(moving => setState(now => {
        if (now.scope !== state.scope || now.cards.get(key) !== problem) return now;
        const cards = new Map(now.cards);
        if (moving) cards.set(key, { ...problem, moving }); else cards.delete(key);
        return { ...now, cards };
      }));
    }
  }, [state]);
  return { ended: current.cards, markHandled };
}
