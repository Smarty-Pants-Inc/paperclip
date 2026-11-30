import { createContext, Fragment, useCallback, useContext, useId, useLayoutEffect, useMemo, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";
import type { TaskChatItem } from "./task-chat-model";

export interface SavedAnswerPlacement {
  answerId: string;
  questionId: string;
  runId?: string;
  transcriptPrefix: string;
  /** Fallback until the authored transcript block is available. */
  atMs?: number;
  /** Native first-authored time, independent of a final display/read clock. */
  authoredAtMs?: number;
}

export interface RunPlacementBoundary { runId: string; questionId: string; atMs: number }
type Position = { node: HTMLDivElement; questionId: string; atMs: number; owner?: string };
type Source = { answerId: string; atMs: number };
type PlacementContext = {
  byId: ReadonlyMap<string, SavedAnswerPlacement>;
  byTranscriptPrefix: ReadonlyMap<string, SavedAnswerPlacement>;
  byQuestion: ReadonlyMap<string, readonly SavedAnswerPlacement[]>;
  positions: ReadonlyMap<string, Position>;
  sources: ReadonlyMap<string, Source>;
  targets: ReadonlyMap<string, HTMLDivElement>;
  boundaries: readonly RunPlacementBoundary[];
  itemRuns: ReadonlyMap<string, string>;
  runIdentities: ReadonlyMap<string, ReactNode>;
  registerRunItem: (id: string, placement: SavedAnswerPlacement | null) => void;
  registerTarget: (id: string, node: HTMLDivElement | null) => void;
  register: (id: string, position: Position | null) => void;
  registerSource: (id: string, source: Source | null) => void;
};
const Context = createContext<PlacementContext | null>(null);
const Question = createContext<string | undefined>(undefined);
const Identity = createContext<ReactNode>(null);
const PlacementOwner = createContext<string | undefined>(undefined);
const RetainedContent = createContext<((id: string, present: boolean) => void) | null>(null);
const EMPTY_BOUNDARIES: readonly RunPlacementBoundary[] = [];
const EMPTY_ITEM_RUNS: ReadonlyMap<string, string> = new Map();
const EMPTY_IDENTITIES: ReadonlyMap<string, ReactNode> = new Map();

/** Render ownership only. Never feeds the run/segment/status projection. */
export function TaskChatAnswerPlacementProvider({ answers, boundaries = EMPTY_BOUNDARIES, itemRuns = EMPTY_ITEM_RUNS, runIdentities = EMPTY_IDENTITIES, children }: {
  answers: readonly SavedAnswerPlacement[];
  boundaries?: readonly RunPlacementBoundary[];
  itemRuns?: ReadonlyMap<string, string>;
  runIdentities?: ReadonlyMap<string, ReactNode>;
  children: ReactNode;
}) {
  const [positions, setPositions] = useState<ReadonlyMap<string, Position>>(() => new Map());
  const [sources, setSources] = useState<ReadonlyMap<string, Source>>(() => new Map());
  const [targets, setTargets] = useState<ReadonlyMap<string, HTMLDivElement>>(() => new Map());
  const [runItems, setRunItems] = useState<ReadonlyMap<string, SavedAnswerPlacement>>(() => new Map());
  const registerRunItem = useCallback((id: string, placement: SavedAnswerPlacement | null) => {
    setRunItems(previous => {
      const old = previous.get(id);
      if (old?.questionId === placement?.questionId && old?.atMs === placement?.atMs) return previous;
      const next = new Map(previous);
      if (placement) next.set(id, placement); else next.delete(id);
      return next;
    });
  }, []);
  const registerTarget = useCallback((id: string, node: HTMLDivElement | null) => {
    setTargets(previous => {
      if (previous.get(id) === (node ?? undefined)) return previous;
      const next = new Map(previous);
      if (node) next.set(id, node); else next.delete(id);
      return next;
    });
  }, []);
  const register = useCallback((id: string, position: Position | null) => {
    setPositions(previous => {
      const old = previous.get(id);
      if (old?.node === position?.node && old?.questionId === position?.questionId && old?.atMs === position?.atMs && old?.owner === position?.owner) return previous;
      const next = new Map(previous);
      if (position) next.set(id, position); else next.delete(id);
      return next;
    });
  }, []);
  const registerSource = useCallback((id: string, source: Source | null) => {
    setSources(previous => {
      const old = previous.get(id);
      if (old?.answerId === source?.answerId && old?.atMs === source?.atMs) return previous;
      const next = new Map(previous);
      if (source) next.set(id, source); else next.delete(id);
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
    for (const placement of runItems.values()) {
      const group = byQuestion.get(placement.questionId) ?? [];
      group.push(placement);
      byQuestion.set(placement.questionId, group);
    }
    return { byId, byTranscriptPrefix, byQuestion };
  }, [answers, runItems]);
  const value = useMemo(() => ({ ...owners, positions, sources, targets, boundaries, itemRuns, runIdentities, register, registerSource, registerTarget, registerRunItem }), [owners, positions, sources, targets, boundaries, itemRuns, runIdentities, register, registerSource, registerTarget, registerRunItem]);
  return <Context.Provider value={value}>{children}</Context.Provider>;
}

export function TaskChatQuestionGroup({ questionId, children }: { questionId?: string; children: ReactNode }) {
  return <Question.Provider value={questionId}>{children}</Question.Provider>;
}

export function useTaskChatAnswerQuestions() {
  return useContext(Context)?.byQuestion;
}

function answerFor(context: PlacementContext | null, itemId: string) {
  const separator = itemId.lastIndexOf(":") + 1;
  return context?.byId.get(itemId) ??
    (/^\d+$/.test(itemId.slice(separator)) ? context?.byTranscriptPrefix.get(itemId.slice(0, separator)) : undefined);
}

function authoredAt(context: PlacementContext, answer: SavedAnswerPlacement) {
  return answer.authoredAtMs ?? [...context.sources.values()].find(source => source.answerId === answer.answerId)?.atMs ?? answer.atMs ?? -Infinity;
}
function firstIdentity(context: PlacementContext | null, answer: SavedAnswerPlacement | undefined) {
  if (!context || !answer?.runId) return true;
  const first = context.byQuestion.get(answer.questionId)?.filter(candidate => candidate.runId === answer.runId)
    .sort((a, b) => authoredAt(context, a) - authoredAt(context, b) || a.answerId.localeCompare(b.answerId))[0];
  return !first || first.answerId === answer.answerId;
}
function positionFor(context: PlacementContext, answer: SavedAnswerPlacement) {
  const authored = authoredAt(context, answer);
  const positions = [...context.positions.entries()].filter(([, position]) => position.questionId === answer.questionId && position.atMs > authored &&
    !position.owner);
  // Placed activity is already cut at saved-answer times. Its internal slots
  // are not new destinations: keep sibling parts (and their names) separate.
  // DOM order is base order. The first later authored item wins, including a
  // later item INSIDE a turn. The group's end is only the final fallback.
  return positions.sort(([, a], [, b]) => {
    // A group's end can contain placed work. It is still the last fallback,
    // not a boundary before every later-authored child inside that work.
    if (a.atMs === Infinity || b.atMs === Infinity) return a.atMs === b.atMs ? 0 : a.atMs === Infinity ? 1 : -1;
    return a.node === b.node ? 0 : a.node.compareDocumentPosition(b.node) & 4 ? -1 : 1;
  })[0]?.[0];
}

/** A boundary before retained content, or (without atMs) the end of a question. */
export function TaskChatAnswerSlot({ questionId: explicitQuestion, atMs = Infinity }: { questionId?: string; atMs?: number }) {
  const context = useContext(Context);
  const inheritedQuestion = useContext(Question);
  const questionId = explicitQuestion ?? inheritedQuestion;
  const owner = useContext(PlacementOwner);
  const id = useId();
  const ref = useCallback((node: HTMLDivElement | null) => {
    context?.register(id, node && questionId ? { node, questionId, atMs, owner } : null);
  }, [context?.register, id, questionId, atMs, owner]);
  if (!context || !questionId || (!context.byQuestion.size && !context.boundaries.length)) return null;
  return <div ref={ref} className="empty:hidden">{context && questionId ? context.byQuestion.get(questionId)?.filter(answer => positionFor(context, answer) === id).sort((a, b) => authoredAt(context, a) - authoredAt(context, b) || a.answerId.localeCompare(b.answerId)).map(answer =>
    <AnswerTarget key={answer.answerId} answerId={answer.answerId} />) : null}</div>;
}

// Targets are discovered from their slots, not by changing any transcript row.
function AnswerTarget({ answerId }: { answerId: string }) {
  const context = useContext(Context)!;
  const ref = useCallback((node: HTMLDivElement | null) => context.registerTarget(answerId, node), [context.registerTarget, answerId]);
  return <div ref={ref} data-saved-answer-slot={answerId} className="empty:hidden" />;
}

export function useTaskChatAnswerLookup() {
  const context = useContext(Context);
  return (itemId: string) => answerFor(context, itemId);
}

export function useTaskChatAnswerIdentity(itemId: string) {
  const context = useContext(Context);
  return firstIdentity(context, answerFor(context, itemId));
}

export function useTaskChatAnswerTarget(itemId: string) {
  const context = useContext(Context);
  const questionId = useContext(Question);
  const answer = answerFor(context, itemId);
  if (!context || !answer || answer.questionId === questionId) return undefined;
  return context.targets.get(answer.answerId);
}

export interface AnswerGroupPart {
  key: string;
  answerId?: string;
  content: ReactNode;
  timeline?: boolean;
  /** A phase with work retains that work even when its prose is placed. */
  retained?: boolean;
  placement?: { questionId: string; atMs: number; runId?: string };
}

/** Only answer text portals. Headers, work, clocks and all other nodes stay. */
export function TaskChatPlacedGroup({ header, identity, parts, renderParts = parts => parts.map(part => <Fragment key={part.key}>{part.content}</Fragment>) }: {
  header: ReactNode;
  identity: ReactNode;
  parts: readonly AnswerGroupPart[];
  renderParts?: (parts: readonly AnswerGroupPart[]) => ReactNode;
}) {
  const context = useContext(Context);
  const questionId = useContext(Question);
  const [retainedContent, setRetainedContent] = useState<ReadonlySet<string>>(() => new Set());
  const retain = useCallback((id: string, present: boolean) => setRetainedContent(previous => {
    if (previous.has(id) === present) return previous;
    const next = new Set(previous);
    if (present) next.add(id); else next.delete(id);
    return next;
  }), []);
  const moves = (part: AnswerGroupPart) => {
    const answer = part.answerId ? answerFor(context, part.answerId) : undefined;
    return !!(context && answer && answer.questionId !== questionId && context.positions.has(positionFor(context, answer) ?? ""));
  };
  const empty = !retainedContent.size && parts.length > 0 && parts.every(part => part.placement || (!part.retained && moves(part)));
  const blocks: AnswerGroupPart[][] = [];
  for (const part of parts) {
    const prior = blocks.at(-1);
    const previousPlacement = prior?.[0]?.placement;
    const crossesAnswer = previousPlacement && part.placement && (context?.byQuestion.get(part.placement.questionId) ?? []).some(answer => {
      if (!answer.transcriptPrefix) return false;
      const atMs = authoredAt(context!, answer);
      return atMs > Math.min(previousPlacement.atMs, part.placement!.atMs) && atMs < Math.max(previousPlacement.atMs, part.placement!.atMs);
    });
    // Folding adjacent work must not swallow a saved answer's authored slot.
    if (prior && previousPlacement?.questionId === part.placement?.questionId && !crossesAnswer) prior.push(part);
    else blocks.push([part]);
  }
  return <RetainedContent.Provider value={retain}><Identity.Provider value={identity}>{empty ? null : header}{blocks.map(block => block[0]!.placement
    ? <TaskChatPlacedRunItem key={block[0]!.key} itemId={block[0]!.key} placement={block[0]!.placement!}>{renderParts(block)}</TaskChatPlacedRunItem>
    : <Fragment key={block[0]!.key}>{renderParts(block)}</Fragment>)}</Identity.Provider></RetainedContent.Provider>;
}

/** Non-text answer content stays in its source group and keeps that header. */
export function TaskChatRetainedContent({ present = true, children }: { present?: boolean; children?: ReactNode }) {
  const retain = useContext(RetainedContent);
  const id = useId();
  useLayoutEffect(() => {
    retain?.(id, present);
    return () => retain?.(id, false);
  }, [retain, id, present]);
  return children;
}

/** Explicit ACKs can move later-authored work forward, never backward. */
export function useTaskChatRunItemPlacement(runId?: string | null, preserveFinishedAnswers = false) {
  const context = useContext(Context);
  const questionId = useContext(Question);
  return (atMs: number | undefined) => {
    if (!context || !runId || atMs === undefined || !Number.isFinite(atMs)) return undefined;
    const boundary = context.boundaries.filter(boundary => boundary.runId === runId && boundary.atMs < atMs).at(-1);
    // A finished saved answer is a chronological floor, not an inferred ACK.
    // Preserve its known owner: later prose must not leap above that answer
    // merely because an old saved stream omitted all delivery events.
    const previousAnswer = boundary || !preserveFinishedAnswers ? undefined : [...context.byId.values()]
      .filter(answer => answer.runId === runId && authoredAt(context, answer) < atMs)
      .sort((a, b) => authoredAt(context, b) - authoredAt(context, a))[0];
    const destination = boundary ?? previousAnswer;
    if (!destination || destination.questionId === questionId) return undefined;
    const end = (id: string) => [...context.positions.values()].find(position => position.questionId === id && position.atMs === Infinity && !position.owner)?.node;
    const from = questionId ? end(questionId) : undefined;
    const to = end(destination.questionId);
    // A deferred/unloaded question is not a drawing destination. Until its
    // actual group mounts, keep the complete base part (and its header).
    if (!to || (from && !(from.compareDocumentPosition(to) & 4))) return undefined;
    return { questionId: destination.questionId, atMs, runId };
  };
}

function TaskChatPlacedRunItem({ itemId, placement, children }: { itemId: string; placement: { questionId: string; atMs: number; runId?: string }; children: ReactNode }) {
  const context = useContext(Context);
  const identity = useContext(Identity);
  const id = useId();
  const key = `run-item:${itemId}:${id}`;
  useLayoutEffect(() => {
    context?.registerRunItem(key, { answerId: key, transcriptPrefix: "", ...placement });
    return () => context?.registerRunItem(key, null);
  }, [context?.registerRunItem, key, placement.questionId, placement.atMs, placement.runId]);
  const target = context?.targets.get(key);
  return target ? createPortal(<RetainedContent.Provider value={null}><PlacementOwner.Provider value={key}><TaskChatQuestionGroup questionId={placement.questionId}>{firstIdentity(context, { answerId: key, transcriptPrefix: "", ...placement }) ? identity : null}{children}</TaskChatQuestionGroup></PlacementOwner.Provider></RetainedContent.Provider>, target, key) : children;
}

/** Run-provenanced notices and creation cards use the same receipt boundary. */
export function TaskChatChronologicalItem({ item, children }: { item: TaskChatItem; children: ReactNode }) {
  const context = useContext(Context);
  const runId = item.kind === "marker" ? item.runId : context?.itemRuns.get(item.id);
  const placeAt = useTaskChatRunItemPlacement(runId);
  const placement = placeAt(taskChatAuthoredAt(item));
  if (!placement) return children;
  const identity = item.kind === "marker" || (item.kind === "message" && item.author === "system") ? null : context?.runIdentities.get(runId!);
  return <Identity.Provider value={identity}><TaskChatPlacedRunItem itemId={item.id} placement={placement}>{children}</TaskChatPlacedRunItem></Identity.Provider>;
}

/** Timestamp metadata is used only to choose a drawing boundary. */
export function taskChatAuthoredAt(item: TaskChatItem): number | undefined {
  if (item.kind === "activity_phase") return (item.interstitial ? taskChatAuthoredAt(item.interstitial) : undefined) ?? item.items.map(taskChatAuthoredAt).find(time => time !== undefined);
  if (item.kind === "turn") return item.items.map(taskChatAuthoredAt).find(time => time !== undefined) ?? (item.finalResponse ? taskChatAuthoredAt(item.finalResponse) : undefined);
  if (item.kind === "message" && item.authoredAtMs !== undefined) return item.authoredAtMs;
  if ("atMs" in item && typeof item.atMs === "number") return item.atMs;
  if ("createdAtIso" in item && item.createdAtIso) return Date.parse(item.createdAtIso);
  if ("startedAt" in item && typeof item.startedAt === "string") return Date.parse(item.startedAt);
  if ((item.kind === "task_created" || item.kind === "project_created" || item.kind === "skill_created") && item.timestamp) return Date.parse(item.timestamp);
  return undefined;
}

export function TaskChatPlacedAnswer({ itemId, atMs, identity, children }: { itemId: string; atMs?: number; identity?: ReactNode; children: ReactNode }) {
  const context = useContext(Context);
  const inheritedIdentity = useContext(Identity);
  const answer = answerFor(context, itemId);
  const id = useId();
  useLayoutEffect(() => {
    if (!answer || atMs === undefined || !Number.isFinite(atMs)) return;
    context?.registerSource(id, { answerId: answer.answerId, atMs });
    return () => context?.registerSource(id, null);
  }, [context?.registerSource, id, answer?.answerId, atMs]);
  const target = useTaskChatAnswerTarget(itemId);
  return target ? createPortal(<>{firstIdentity(context, answer) ? identity ?? inheritedIdentity : null}{children}</>, target, itemId) : children;
}
