import { createContext, Fragment, useCallback, useContext, useId, useLayoutEffect, useMemo, useState, type ReactNode } from "react";
import { createPortal } from "react-dom";
import type { TaskChatItem } from "./task-chat-model";
import { authoredBeforeHeard, type RunHeardPoint } from "./transcript-adapter";

export interface SavedAnswerPlacement {
  /** Notices/endings are never candidates for a block's identity. */
  identity?: boolean;
  answerId: string;
  questionId: string;
  runId?: string;
  transcriptPrefix: string;
  /** Fallback until the authored transcript block is available. */
  atMs?: number;
  /** Native first-authored time, independent of a final display/read clock. */
  authoredAtMs?: number;
  /** Keep the authored slot even within the current heard-input group. */
  chronological?: boolean;
}

type RunPlacementBoundary = Pick<RunHeardPoint, "runId" | "questionId" | "atMs" | "afterEventSeq">;
type Position = { node: HTMLDivElement; questionId: string; atMs: number; owner?: string };
type Source = { answerId: string; atMs: number };
type PlacementContext = {
  logicalRunKeys: ReadonlyMap<string, readonly unknown[]>;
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
function usePlacementContext(keys: (context: PlacementContext) => readonly unknown[], enabled = true) {
  const sharedStore = useContext(Context);
  const store = enabled ? sharedStore : null;
  const cache = useRef<{
    source: PlacementContext;
    select: typeof keys;
    keys: readonly unknown[];
    value: PlacementContext;
  } | undefined>(undefined);
    // React may check a snapshot repeatedly without a publication. Select once
    // for that store value, but reselect when this row's input/selector changes.
    if (previous?.source === store.value && previous.select === keys) return previous.value;
    const next = keys(store.value);
    const value = previous && previous.keys.length === next.length && next.every((value, i) => Object.is(value, previous.keys[i]))
      ? previous.value : store.value;
    cache.current = { source: store.value, select: keys, keys: next, value };
    return value;
const Question = createContext<string | undefined>(undefined);
const QuestionOrder = createContext<ReadonlyMap<string, number> | null>(null);

/** The rendered backbone already establishes which question groups will mount. */
export function TaskChatQuestionOrder({ items, children }: { items: readonly TaskChatItem[]; children: ReactNode }) {
  const questions = useTaskChatAnswerQuestions();
  const order = useMemo(() => new Map(items.flatMap((item, index) =>
    item.kind === "message" && (item.author === "human" || questions?.has(item.id)) ? [[item.id, index] as const] : [])), [items, questions]);
  const stableOrder = useRef(order);
  if (order.size !== stableOrder.current.size || [...order].some(([id, index]) => stableOrder.current.get(id) !== index)) stableOrder.current = order;
  return <QuestionOrder.Provider value={stableOrder.current}>{children}</QuestionOrder.Provider>;
}
const Identity = createContext<ReactNode>(null);
const PlacementOwner = createContext<string | undefined>(undefined);
const RetainedContent = createContext<((id: string, present: boolean) => void) | null>(null);
const EMPTY_BOUNDARIES: readonly RunPlacementBoundary[] = [];
const EMPTY_ITEM_RUNS: ReadonlyMap<string, string> = new Map();
const EMPTY_IDENTITIES: ReadonlyMap<string, ReactNode> = new Map();

  const pendingRevision = useRef(false);
    if (!pendingRevision.current) {
      pendingRevision.current = true;
      setRevision(revision => revision + 1);
    }
  const snapshot = useMemo(() => {
    pendingRevision.current = false;
    return new Map(current.current);
  }, [revision]);
const sameRunItem = (a?: SavedAnswerPlacement, b?: SavedAnswerPlacement) => a?.questionId === b?.questionId && a?.atMs === b?.atMs && a?.runId === b?.runId && a?.identity === b?.identity;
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
        if (answer.identity !== false) {
          if (!answer.runId || !seenRuns.has(answer.runId)) firstIdentityIds.add(answer.answerId);
          if (answer.runId) seenRuns.add(answer.runId);
        }
    const logicalRunKeys = new Map<string, unknown[]>();
      for (const boundary of boundariesByRun.get(runId) ?? []) keys.push(boundary.questionId, boundary.atMs, boundary.afterEventSeq, endByQuestion.get(boundary.questionId));
      const logical: unknown[] = [];
      for (const boundary of boundariesByRun.get(runId) ?? []) logical.push(boundary.questionId, boundary.atMs, boundary.afterEventSeq);
      for (const answer of answersByRun.get(runId) ?? []) logical.push(answer.answerId, answer.questionId, authoredByAnswer.get(answer.answerId), answer.chronological);
      logicalRunKeys.set(runId, logical);
    return { authoredByAnswer, positionByAnswer, answersByPosition, firstIdentityIds, boundariesByRun, answersByRun, endByQuestion, runKeys, logicalRunKeys };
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

function needsAnswerPlacement(context: PlacementContext, answer: SavedAnswerPlacement, questionId?: string) {
  // The source already owns its group's end, including retained attachments.
  // Only an intervening authored item needs a same-question prose portal.
  return answer.questionId !== questionId || (answer.chronological &&
    context.positions.get(positionFor(context, answer) ?? "")?.atMs !== Infinity);
}

/** A boundary before retained content, or (without atMs) the end of a question. */
export function TaskChatAnswerSlot({ questionId: explicitQuestion, atMs = Infinity }: { questionId?: string; atMs?: number }) {
  const context = useContext(Context);
  const inheritedQuestion = useContext(Question);
  const questionId = explicitQuestion ?? inheritedQuestion;
  const owner = useContext(PlacementOwner);
  const id = useId();
  const context = usePlacementContext(context => [context.register, context.registerTarget, Boolean(context.byQuestion.size || context.boundaries.length), ...(context.answersByPosition.get(id) ?? []).map(answer => answer.answerId)]);
  const registerTarget = context?.registerTarget;
  const targetRefs = useMemo(() => new Map<string, (node: HTMLDivElement | null) => void>(), [registerTarget]);
  const targetRef = (answerId: string) => {
    let ref = targetRefs.get(answerId);
    if (!ref) {
      ref = node => registerTarget?.(answerId, node);
      targetRefs.set(answerId, ref);
    }
    return ref;
  };
  const ref = useCallback((node: HTMLDivElement | null) => {
    context?.register(id, node && questionId ? { node, questionId, atMs, owner } : null);
  }, [context?.register, id, questionId, atMs, owner]);
  if (!context || !questionId || (!context.byQuestion.size && !context.boundaries.length)) return null;
  return <div ref={ref} className="empty:hidden">{context && questionId ? context.byQuestion.get(questionId)?.filter(answer => positionFor(context, answer) === id).sort((a, b) => authoredAt(context, a) - authoredAt(context, b) || a.answerId.localeCompare(b.answerId)).map(answer =>
  const context = useContext(Context)!;
    <div key={answer.answerId} ref={targetRef(answer.answerId)} data-saved-answer-slot={answer.answerId} className="empty:hidden" />) : null}</div>;
}

export function useTaskChatAnswerLookup() {
  const context = useContext(Context);
  return (itemId: string) => answerFor(context, itemId);
}

  const context = useContext(Context);
export function useTaskChatAnswerIdentity(itemId: string, enabled = true) {
  const context = usePlacementContext(context => [firstIdentity(context, answerFor(context, itemId))], enabled);
  return firstIdentity(context, answerFor(context, itemId));
}

export function useTaskChatAnswerTarget(itemId: string, enabled = true) {
  const context = useContext(Context);
  const questionId = useContext(Question);
    return [questionId, answer?.questionId, answer ? needsAnswerPlacement(context, answer, questionId) : false,
      answer ? context.targets.get(answer.answerId) : undefined];
  }, enabled);
  const answer = answerFor(context, itemId);
  if (!context || !answer || !needsAnswerPlacement(context, answer, questionId)) return undefined;
  return context.targets.get(answer.answerId);
}

export interface AnswerGroupPart {
  identity?: boolean;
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
    return [answer?.questionId, answer ? needsAnswerPlacement(context, answer, questionId) : false, answer ? context.positionByAnswer.get(answer.answerId) : undefined,
  const [retainedContent, setRetainedContent] = useState<ReadonlySet<string>>(() => new Set());
  const retain = useCallback((id: string, present: boolean) => setRetainedContent(previous => {
    if (previous.has(id) === present) return previous;
    const next = new Set(previous);
    if (present) next.add(id); else next.delete(id);
    return next;
  }), []);
  const moves = (part: AnswerGroupPart) => {
    const answer = part.answerId ? answerFor(context, part.answerId) : undefined;
    return !!(context && answer && needsAnswerPlacement(context, answer, questionId) && context.positions.has(positionFor(context, answer) ?? ""));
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
    if (prior && previousPlacement?.questionId === part.placement?.questionId &&
        (prior[0]!.identity !== false) === (part.identity !== false) && !crossesAnswer) prior.push(part);
    else blocks.push([part]);
  }
  return <RetainedContent.Provider value={retain}><Identity.Provider value={identity}>{empty ? null : header}{blocks.map(block => block[0]!.placement
  return <RetainedContent.Provider value={retain}><Identity.Provider value={identity}>{empty ? null : header}{blocks.map(block => block[0]!.placement
    ? <TaskChatPlacedRunItem key={block[0]!.key} itemId={block[0]!.key} placement={block[0]!.placement!} ownsIdentity={block[0]!.identity !== false}>{renderParts(block)}</TaskChatPlacedRunItem>
    : context && !context.ready ? null : <Fragment key={block[0]!.key}>{renderParts(block)}</Fragment>)}</Identity.Provider></RetainedContent.Provider>;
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

/** Keep folded work on either side of a saved answer's authored position. */
export function useTaskChatAnswerBoundary(runId?: string | null) {
  const context = usePlacementContext(context => [...(runId ? context.logicalRunKeys.get(runId) ?? [] : [])]);
  return (before: number | undefined, after: number | undefined) => before !== undefined && after !== undefined &&
    (context?.answersByRun.get(runId ?? "") ?? []).some(answer => answer.chronological &&
      authoredAt(context!, answer) >= before && authoredAt(context!, answer) < after);
}

/** The shared heard point can move later-authored work forward, never backward. */
export function useTaskChatRunItemPlacement(runId?: string | null, preserveFinishedAnswers = false) {
  const context = useContext(Context);
  const questionId = useContext(Question);
  const questionOrder = useContext(QuestionOrder);
  const context = usePlacementContext(context => questionOrder
    ? [...(runId ? context.logicalRunKeys.get(runId) ?? [] : [])]
    : [questionId ? context.endByQuestion.get(questionId) : undefined, ...(runId ? context.runKeys.get(runId) ?? [] : [])]);
  return (atMs: number | undefined, eventSeq?: number) => {
    if (!context || !runId || atMs === undefined || !Number.isFinite(atMs)) return undefined;
    const boundary = context.boundaries.filter(boundary => boundary.runId === runId && boundary.atMs < atMs).at(-1);
    const boundary = context.boundariesByRun.get(runId)?.findLast(point => !authoredBeforeHeard(atMs, eventSeq, point));
    // A finished saved answer is a chronological floor, not an inferred ACK.
    const previousAnswer = boundary || !preserveFinishedAnswers ? undefined : [...context.byId.values()]
      .filter(answer => answer.runId === runId && authoredAt(context, answer) < atMs)
      .sort((a, b) => authoredAt(context, b) - authoredAt(context, a))[0];
    // An older receipt must not pull subsequent work above that answer's
    // known question while a newer receipt is still missing.
    const previousAnswer = !preserveFinishedAnswers ? undefined : context.answersByRun.get(runId)
    const end = (id: string) => context.endByQuestion.get(id);
    const answerFollowsBoundary = previousAnswer && boundary && (questionOrder
      ? (questionOrder.get(previousAnswer.questionId) ?? -Infinity) > (questionOrder.get(boundary.questionId) ?? -Infinity)
      : Boolean(end(boundary.questionId) && end(previousAnswer.questionId) &&
        (end(boundary.questionId)!.compareDocumentPosition(end(previousAnswer.questionId)!) & 4)));
    const destination = answerFollowsBoundary ? previousAnswer : boundary ?? previousAnswer;
    if (!destination || destination.questionId === questionId) return undefined;
    if (questionOrder) {
      const to = questionOrder.get(destination.questionId);
      const from = questionId ? questionOrder.get(questionId) : undefined;
      return to !== undefined && (from === undefined || from < to)
        ? { questionId: destination.questionId, atMs, runId } : undefined;
    }
    const end = (id: string) => [...context.positions.values()].find(position => position.questionId === id && position.atMs === Infinity && !position.owner)?.node;
    const from = questionId ? end(questionId) : undefined;
    const to = end(destination.questionId);
    // A deferred/unloaded question is not a drawing destination. Until its
    // actual group mounts, keep the complete base part (and its header).
    if (!to || (from && !(from.compareDocumentPosition(to) & 4))) return undefined;
    return { questionId: destination.questionId, atMs, runId };
  };
}

function TaskChatPlacedRunItem({ itemId, placement, ownsIdentity = true, children }: { itemId: string; placement: { questionId: string; atMs: number; runId?: string }; ownsIdentity?: boolean; children: ReactNode }) {
  const context = useContext(Context);
  const identity = useContext(Identity);
  const id = useId();
  const key = `run-item:${itemId}:${id}`;
  const context = usePlacementContext(context => [context.ready, context.registerRunItem, context.targets.get(key),
    context.byQuestion.get(placement.questionId)?.some(answer => answer.answerId === key), context.positionByAnswer.get(key),
    firstIdentity(context, { answerId: key, transcriptPrefix: "", ...placement })]);
  useLayoutEffect(() => {
    context?.registerRunItem(key, { answerId: key, transcriptPrefix: "", ...placement, identity: ownsIdentity });
    return () => context?.registerRunItem(key, null);
  }, [context?.registerRunItem, key, placement.questionId, placement.atMs, placement.runId, ownsIdentity]);
  const target = context?.targets.get(key);
  return target ? createPortal(<RetainedContent.Provider value={null}><PlacementOwner.Provider value={key}><TaskChatQuestionGroup questionId={placement.questionId}>{firstIdentity(context, { answerId: key, transcriptPrefix: "", ...placement }) ? identity : null}{children}</TaskChatQuestionGroup></PlacementOwner.Provider></RetainedContent.Provider>, target, key) : children;
  return target ? createPortal(<RetainedContent.Provider value={null}><PlacementOwner.Provider value={key}><TaskChatQuestionGroup questionId={placement.questionId}>{firstIdentity(context, { answerId: key, transcriptPrefix: "", ...placement }) ? identity : null}{children}</TaskChatQuestionGroup></PlacementOwner.Provider></RetainedContent.Provider>, target, key) : context?.ready && context.byQuestion.get(placement.questionId)?.some(answer => answer.answerId === key) &&
    !context.positionByAnswer.has(key) ? children : null;
}

/** Run-provenanced notices and creation cards use the same receipt boundary. */
export function TaskChatChronologicalItem({ item, children }: { item: TaskChatItem; children: ReactNode }) {
  // Only notices and creation cards have run provenance in the backbone.
  // Ordinary bubbles and turns never need a placement subscription here.
  if (item.kind !== "marker" && item.kind !== "task_created" && item.kind !== "project_created" && item.kind !== "skill_created" &&
      !(item.kind === "message" && item.author === "system")) return children;
  return <TaskChatProvenancedItem item={item}>{children}</TaskChatProvenancedItem>;
}

function TaskChatProvenancedItem({ item, children }: { item: TaskChatItem; children: ReactNode }) {
  const context = useContext(Context);
  const runId = item.kind === "marker" ? item.runId : context?.itemRuns.get(item.id);
  const placeAt = useTaskChatRunItemPlacement(runId);
  const placement = placeAt(taskChatAuthoredAt(item));
  if (!placement) return children;
  const identity = item.kind === "marker" || (item.kind === "message" && item.author === "system") ? null : context?.runIdentities.get(runId!);
  return <Identity.Provider value={identity}><TaskChatPlacedRunItem itemId={item.id} placement={placement}>{children}</TaskChatPlacedRunItem></Identity.Provider>;
}

export function taskChatAuthoredEventSeq(item: TaskChatItem): number | undefined {
  if (item.kind === "activity_phase" || item.kind === "turn") {
    const first = (item.kind === "activity_phase" ? item.interstitial : undefined) ??
      item.items.find(child => taskChatAuthoredAt(child) !== undefined) ?? (item.kind === "turn" ? item.finalResponse : undefined);
    return first ? taskChatAuthoredEventSeq(first) : undefined;
  }
  return "eventSeq" in item ? item.eventSeq : undefined;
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

type PlacedAnswerProps = { itemId: string; atMs?: number; identity?: ReactNode; children: ReactNode; disabled?: boolean };
export function TaskChatPlacedAnswer(props: PlacedAnswerProps) {
  return props.disabled ? props.children : <TaskChatPlacedAnswerContent {...props} />;
}

function TaskChatPlacedAnswerContent({ itemId, atMs, identity, children }: PlacedAnswerProps) {
  const context = useContext(Context);
  const inheritedIdentity = useContext(Identity);
    return [context.registerSource, answer?.answerId, answer ? needsAnswerPlacement(context, answer, questionId) : false,
      context.ready, answer ? context.positionByAnswer.get(answer.answerId) : undefined, firstIdentity(context, answer)];
  const answer = answerFor(context, itemId);
  const id = useId();
  useLayoutEffect(() => {
    if (!answer || atMs === undefined || !Number.isFinite(atMs)) return;
    context?.registerSource(id, { answerId: answer.answerId, atMs });
    return () => context?.registerSource(id, null);
  }, [context?.registerSource, id, answer?.answerId, atMs]);
  const target = useTaskChatAnswerTarget(itemId);
  if (!target && context && answer && needsAnswerPlacement(context, answer, questionId) &&
  return target ? createPortal(<>{firstIdentity(context, answer) ? identity ?? inheritedIdentity : null}<div className="flex w-full flex-col gap-1">{children}</div></>, target, itemId) : children;
}
