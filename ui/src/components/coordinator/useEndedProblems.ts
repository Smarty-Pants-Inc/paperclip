import { useCallback, useLayoutEffect, useRef, useState } from "react";
import type { AttentionItem } from "@paperclipai/shared";
import { attentionObligationEvidence, type FoldedAttentionObligations } from "@/lib/attention-obligations";
import { needsYouSection } from "./NeedsYouCardKit";

/** The card as it last stood, with the lines folded into it, so that it keeps its height. */
type EndedProblem = { item: AttentionItem; evidence: readonly AttentionItem[] };
const NONE: ReadonlyMap<string, EndedProblem> = new Map();
const cardKey = (item: AttentionItem) => `${item.sourceKind}:${item.subject.id}`;
const taskIds = (item: AttentionItem) => [item.relatedIssue?.id, item.subject.kind === "issue" ? item.subject.id : undefined,
  typeof item.subject.metadata?.issueId === "string" ? item.subject.metadata.issueId : undefined].filter((id): id is string => Boolean(id));

/**
 * Fork: a problem that ends by itself while the person has the Inbox open keeps its card, greyed, until they leave the
 * page or the view. Without this it vanished under their eyes, and they could not tell whether it was solved or lost.
 * A card the person closed or answered here (`markHandled`) leaves as before, and so does one that another card of the
 * same task replaces. `read` is null while there is no complete read for this scope.
 */
export function useEndedProblems(scope: string, read: { folded: FoldedAttentionObligations; items: readonly AttentionItem[] } | null) {
  const [ended, setEnded] = useState({ scope, cards: NONE });
  const last = useRef({ scope, cards: NONE });
  const handled = useRef(new Set<string>());
  const markHandled = useCallback((item: AttentionItem, isHandled: boolean) => {
    if (isHandled) handled.current.add(cardKey(item)); else handled.current.delete(cardKey(item));
  }, []);
  // Before paint, so that no frame lacks the card.
  useLayoutEffect(() => {
    if (!read) return;
    const problems = new Map(read.folded.cards.filter(item => needsYouSection(item) === "problems")
      .map(item => [cardKey(item), { item, evidence: attentionObligationEvidence(read.folded, item) }]));
    const before = last.current.scope === scope ? last.current.cards : NONE;
    if (last.current.scope !== scope) handled.current.clear();
    last.current = { scope, cards: problems };
    const openTasks = new Set(read.items.flatMap(taskIds));
    const stillOpen = (item: AttentionItem) => taskIds(item).some(id => openTasks.has(id));
    setEnded(current => {
      const kept = current.scope === scope ? current.cards : NONE;
      const next = new Map([...kept, ...before].filter(([key, { item }]) => !problems.has(key) && !handled.current.has(key) && !stillOpen(item)));
      const same = current.scope === scope && next.size === kept.size && [...next.keys()].every(key => kept.has(key));
      return same ? current : { scope, cards: next };
    });
  }, [scope, read]);
  return { ended: ended.scope === scope ? ended.cards : NONE, markHandled };
}
