import { useCallback, useEffect, useLayoutEffect, useRef, useState } from "react";
import type { AttentionItem, Issue } from "@paperclipai/shared";
import { issuesApi } from "@/api/issues";
import { attentionObligationEvidence, type FoldedAttentionObligations } from "@/lib/attention-obligations";

/** The card as it last stood, with the lines folded into it, so that it keeps its height. `moving` once its task was read. */
type EndedProblem = { item: AttentionItem; evidence: readonly AttentionItem[]; moving: boolean };
const NONE: ReadonlyMap<string, EndedProblem> = new Map();
const cardKey = (item: AttentionItem) => `${item.sourceKind}:${item.subject.id}`;
const taskIds = (item: AttentionItem) => [item.relatedIssue?.id, item.subject.kind === "issue" ? item.subject.id : undefined,
  typeof item.subject.metadata?.issueId === "string" ? item.subject.metadata.issueId : undefined].filter((id): id is string => Boolean(id));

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
export function useEndedProblems(scope: string, read: { folded: FoldedAttentionObligations; items: readonly AttentionItem[] } | null) {
  const [ended, setEnded] = useState({ scope, cards: NONE });
  const last = useRef({ scope, cards: NONE });
  const handled = useRef(new Set<string>());
  const markHandled = useCallback((item: AttentionItem, isHandled: boolean) => {
    if (isHandled) handled.current.add(cardKey(item)); else handled.current.delete(cardKey(item));
  }, []);
  // Before paint, so that no frame lacks the card while its task is read.
  useLayoutEffect(() => {
    if (!read) return;
    const problems = new Map(read.folded.cards.filter(item => item.sourceKind === "blocker_attention")
      .map(item => [cardKey(item), { item, evidence: attentionObligationEvidence(read.folded, item), moving: false }]));
    const before = last.current.scope === scope ? last.current.cards : NONE;
    if (last.current.scope !== scope) handled.current.clear();
    last.current = { scope, cards: problems };
    const openTasks = new Set(read.items.flatMap(taskIds));
    const stillOpen = (item: AttentionItem) => taskIds(item).some(id => openTasks.has(id));
    setEnded(current => {
      const kept = current.scope === scope ? current.cards : NONE;
      const next = new Map([...before, ...kept].filter(([key, { item }]) => !problems.has(key) && !handled.current.has(key) && !stillOpen(item)));
      const same = current.scope === scope && next.size === kept.size && [...next.keys()].every(key => kept.has(key));
      return same ? current : { scope, cards: next };
    });
  }, [scope, read]);
  const asked = useRef(new Set<EndedProblem>());
  useEffect(() => {
    for (const [key, problem] of ended.cards) {
      if (problem.moving || asked.current.has(problem)) continue;
      asked.current.add(problem);
      // A read that fails proves nothing: the card leaves, as it would without this.
      void issuesApi.get(blockedTaskId(problem.item)).then(task => !isStillStuck(task), () => false).then(moving => setEnded(current => {
        if (current.scope !== ended.scope || current.cards.get(key) !== problem) return current;
        const cards = new Map(current.cards);
        if (moving) cards.set(key, { ...problem, moving }); else cards.delete(key);
        return { scope: current.scope, cards };
      }));
    }
  }, [ended]);
  return { ended: ended.scope === scope ? ended.cards : NONE, markHandled };
}
