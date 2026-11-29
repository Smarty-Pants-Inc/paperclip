import { createContext, Fragment, useCallback, useContext, useMemo, useState, type ReactNode } from "react";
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
// A group owns placement for its descendants; a bubble must not portal twice.
const PlacedGroup = createContext(false);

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

function answerFor(context: PlacementContext | null, itemId: string) {
  // Transcript message IDs end in an event sequence/local index. Use that
  // delimiter, not a prefix search: native item IDs can themselves contain ':'.
  const separator = itemId.lastIndexOf(":") + 1;
  return context?.byId.get(itemId) ??
    (/^\d+$/.test(itemId.slice(separator)) ? context?.byTranscriptPrefix.get(itemId.slice(0, separator)) : undefined);
}

export function useTaskChatAnswerLookup() {
  const context = useContext(Context);
  return (itemId: string) => answerFor(context, itemId);
}

export function useTaskChatAnswerTarget(itemId: string) {
  const context = useContext(Context);
  const grouped = useContext(PlacedGroup);
  const answer = answerFor(context, itemId);
  return !grouped && answer ? context?.targets.get(answer.answerId) : undefined;
}

export function TaskChatPlacedGroupContent({ children }: { children: ReactNode }) {
  return <PlacedGroup.Provider value>{children}</PlacedGroup.Provider>;
}

export interface AnswerGroupPart {
  key: string;
  /** Present only for an answer, never for work that follows it. */
  answerId?: string;
  content: ReactNode;
  timeline?: boolean;
  /** Prose, artifacts and status retain their base slot; only preceding work travels. */
  stay?: boolean;
}

/** Split only the drawing, after base has selected its headers, clocks and work. */
export function TaskChatPlacedGroup({ header, identity, parts, renderParts = parts => parts.map(part => <Fragment key={part.key}>{part.content}</Fragment>) }: {
  header: ReactNode;
  identity: ReactNode;
  parts: readonly AnswerGroupPart[];
  renderParts?: (parts: readonly AnswerGroupPart[]) => ReactNode;
}) {
  const context = useContext(Context);
  const blocks: { key: string; target?: HTMLDivElement; parts: AnswerGroupPart[] }[] = [];
  let pending: AnswerGroupPart[] = [];
  for (const part of parts) {
    pending.push(part);
    if (!part.answerId) continue;
    const answer = answerFor(context, part.answerId);
    blocks.push({ key: part.key, target: answer ? context?.targets.get(answer.answerId) : undefined, parts: pending });
    pending = [];
  }
  if (pending.length) blocks.push({ key: pending[0]!.key, parts: pending });
  if (!blocks.some(block => block.target)) return <>{header}{renderParts(parts)}</>;
  const moved = blocks.filter(block => block.target).map(block => ({ ...block, parts: block.parts.filter(part => !part.stay) }));
  const movedParts = new Set(moved.flatMap(block => block.parts));
  const remaining = parts.filter(part => !movedParts.has(part));
  // Keep all other content in base order under the original header. If none
  // remains, the whole group (including its clock) travels with the answer.
  return <TaskChatPlacedGroupContent>
    {remaining.length ? <div data-answer-group-block="">{header}{renderParts(remaining)}</div> : null}
    {moved.map((block, index) => createPortal(<div data-answer-group-block="">
      {!remaining.length && index === 0 ? header ?? identity : identity}
      {renderParts(block.parts)}
    </div>, block.target!, block.key))}
  </TaskChatPlacedGroupContent>;
}

export function TaskChatPlacedAnswer({ itemId, children }: { itemId: string; children: ReactNode }) {
  const target = useTaskChatAnswerTarget(itemId);
  return target ? createPortal(children, target, itemId) : children;
}
