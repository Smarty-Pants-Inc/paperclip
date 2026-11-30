import { createContext, useCallback, useContext, useMemo, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";

export interface SavedAnswerPlacement {
  answerId: string;
  questionId: string;
  transcriptPrefix: string;
}

type PlacementContext = {
  byId: ReadonlyMap<string, SavedAnswerPlacement>;
  byTranscriptPrefix: ReadonlyMap<string, SavedAnswerPlacement>;
  byQuestion: ReadonlyMap<string, readonly SavedAnswerPlacement[]>;
  targets: ReadonlyMap<string, HTMLDivElement>;
  register: (id: string, node: HTMLDivElement | null) => void;
};
const Context = createContext<PlacementContext | null>(null);

/** Render ownership only. Never feeds the run/segment/status projection. */
export function TaskChatAnswerPlacementProvider({ answers, children }: {
  answers: readonly SavedAnswerPlacement[];
  children: ReactNode;
}) {
  const [targets, setTargets] = useState<ReadonlyMap<string, HTMLDivElement>>(() => new Map());
  const register = useCallback((id: string, node: HTMLDivElement | null) => {
    setTargets(previous => {
      if (previous.get(id) === node || (!node && !previous.has(id))) return previous;
      const next = new Map(previous);
      if (node) next.set(id, node);
      else next.delete(id);
      return next;
    });
  }, []);
  const owners = useMemo(() => {
    const byId = new Map<string, SavedAnswerPlacement>();
    const byTranscriptPrefix = new Map<string, SavedAnswerPlacement>();
    const byQuestion = new Map<string, SavedAnswerPlacement[]>();
    for (const answer of answers) {
      byId.set(answer.answerId, answer);
      byTranscriptPrefix.set(answer.transcriptPrefix, answer);
      const group = byQuestion.get(answer.questionId) ?? [];
      group.push(answer);
      byQuestion.set(answer.questionId, group);
    }
    return { byId, byTranscriptPrefix, byQuestion };
  }, [answers]);
  const value = useMemo(() => ({ ...owners, targets, register }), [owners, targets, register]);
  return <Context.Provider value={value}>{children}</Context.Provider>;
}

function AnswerTarget({ answerId }: { answerId: string }) {
  const context = useContext(Context)!;
  const ref = useCallback((node: HTMLDivElement | null) => context.register(answerId, node), [context.register, answerId]);
  return <div ref={ref} data-saved-answer-slot={answerId} className="empty:hidden" />;
}

export function useTaskChatAnswerQuestions() {
  return useContext(Context)?.byQuestion;
}

/** A question's group ends before the next question, not at a session read. */
export function TaskChatAnswerSlot({ questionId }: { questionId: string }) {
  const context = useContext(Context);
  return <>{context?.byQuestion.get(questionId)?.map(answer =>
    <AnswerTarget key={answer.answerId} answerId={answer.answerId} />)}</>;
}

export function useTaskChatAnswerTarget(itemId: string) {
  const context = useContext(Context);
  // Transcript message IDs end in an event sequence/local index. Use that
  // delimiter, not a prefix search: native item IDs can themselves contain ':'.
  const separator = itemId.lastIndexOf(":") + 1;
  const answer = context?.byId.get(itemId) ??
    (/^\d+$/.test(itemId.slice(separator)) ? context?.byTranscriptPrefix.get(itemId.slice(0, separator)) : undefined);
  return answer ? context?.targets.get(answer.answerId) : undefined;
}

export function TaskChatPlacedAnswer({ itemId, children }: { itemId: string; children: ReactNode }) {
  const target = useTaskChatAnswerTarget(itemId);
  return target ? createPortal(children, target, itemId) : children;
}
