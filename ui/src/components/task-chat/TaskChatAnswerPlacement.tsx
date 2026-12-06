import { createContext, Fragment, useCallback, useContext, useId, useLayoutEffect, useMemo, useRef, useState, useSyncExternalStore, type ReactNode } from "react";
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
type Position = { node: HTMLDivElement; questionId: string; atMs: number; owner?: string; sourceItemId?: string };
type Source = { answerId: string; atMs: number };
type PlacementIndex = {
  authoredByAnswer: ReadonlyMap<string, number>;
  positionByAnswer: ReadonlyMap<string, string>;
  answersByPosition: ReadonlyMap<string, readonly SavedAnswerPlacement[]>;
  firstIdentityIds: ReadonlySet<string>;
  orderedSourceAnswers: ReadonlySet<string>;
  boundariesByRun: ReadonlyMap<string, readonly RunPlacementBoundary[]>;
  answersByRun: ReadonlyMap<string, readonly SavedAnswerPlacement[]>;
  endByQuestion: ReadonlyMap<string, HTMLDivElement>;
  runKeys: ReadonlyMap<string, readonly unknown[]>;
  logicalRunKeys: ReadonlyMap<string, readonly unknown[]>;
};
type PlacementContext = PlacementIndex & {
  lookupKey: object;
  ready: boolean;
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
type PlacementStore = { value: PlacementContext; subscribe: (listener: () => void) => () => void; publish: (value: PlacementContext) => void };
const Context = createContext<PlacementStore | null>(null);
const noSubscription = () => () => {};

// Subscribe to the facts this row uses, not every other question's ref. A
// layout publication is synchronous: destinations settle before browser paint.
function usePlacementContext(keys: (context: PlacementContext) => readonly unknown[], enabled = true) {
  const sharedStore = useContext(Context);
  const store = enabled ? sharedStore : null;
  const cache = useRef<{
    source: PlacementContext;
    select: typeof keys;
    keys: readonly unknown[];
    value: PlacementContext;
  } | undefined>(undefined);
  const snapshot = () => {
    if (!store) return null;
    const previous = cache.current;
    // React may check a snapshot repeatedly without a publication. Select once
    // for that store value, but reselect when this row's input/selector changes.
    if (previous?.source === store.value && previous.select === keys) return previous.value;
    const next = keys(store.value);
    const value = previous && previous.keys.length === next.length && next.every((value, i) => Object.is(value, previous.keys[i]))
      ? previous.value : store.value;
    cache.current = { source: store.value, select: keys, keys: next, value };
    return value;
  };
  return useSyncExternalStore(store?.subscribe ?? noSubscription, snapshot, snapshot);
}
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

// Ref callbacks and layout effects register in one commit. Batch their writes
// and take one immutable snapshot per render, instead of copying the entire
// history's registry once for every mounted row.
function usePlacementRegistry<T>(equal: (a: T | undefined, b: T | undefined) => boolean) {
  const current = useRef(new Map<string, T>());
  const [revision, setRevision] = useState(0);
  const pendingRevision = useRef(false);
  const register = useCallback((id: string, value: T | null) => {
    if (equal(current.current.get(id), value ?? undefined)) return;
    if (value === null) current.current.delete(id); else current.current.set(id, value);
    if (!pendingRevision.current) {
      pendingRevision.current = true;
      setRevision(revision => revision + 1);
    }
  }, [equal]);
  const snapshot = useMemo(() => {
    pendingRevision.current = false;
    return new Map(current.current);
  }, [revision]);
  return [snapshot, register] as const;
}
const samePosition = (a?: Position, b?: Position) => a?.node === b?.node && a?.questionId === b?.questionId && a?.atMs === b?.atMs && a?.owner === b?.owner && a?.sourceItemId === b?.sourceItemId;
const sameSource = (a?: Source, b?: Source) => a?.answerId === b?.answerId && a?.atMs === b?.atMs;
const sameTarget = (a?: HTMLDivElement, b?: HTMLDivElement) => a === b;
const sameRunItem = (a?: SavedAnswerPlacement, b?: SavedAnswerPlacement) => a?.questionId === b?.questionId && a?.atMs === b?.atMs && a?.runId === b?.runId && a?.identity === b?.identity;

/** Render ownership only. Never feeds the run/segment/status projection. */
export function TaskChatAnswerPlacementProvider({ answers, boundaries = EMPTY_BOUNDARIES, itemRuns = EMPTY_ITEM_RUNS, runIdentities = EMPTY_IDENTITIES, children }: {
  answers: readonly SavedAnswerPlacement[];
  boundaries?: readonly RunPlacementBoundary[];
  itemRuns?: ReadonlyMap<string, string>;
  runIdentities?: ReadonlyMap<string, ReactNode>;
  children: ReactNode;
}) {
  const [ready, setReady] = useState(false);
  useLayoutEffect(() => { setReady(true); }, []);
  const [positions, register] = usePlacementRegistry(samePosition);
  const [sources, registerSource] = usePlacementRegistry(sameSource);
  const [targets, registerTarget] = usePlacementRegistry(sameTarget);
  const [runItems, registerRunItem] = usePlacementRegistry(sameRunItem);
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
  // Resolve each destination once per registry change, not once per slot or
  // transcript row. In particular, a long history must not scan every other
  // question's DOM positions for each saved answer.
  const index = useMemo<PlacementIndex>(() => {
    const sourceTimes = new Map<string, number>();
    for (const source of sources.values()) if (!sourceTimes.has(source.answerId)) sourceTimes.set(source.answerId, source.atMs);
    const authoredByAnswer = new Map<string, number>();
    const positionsByQuestion = new Map<string, [string, Position][]>();
    const endByQuestion = new Map<string, HTMLDivElement>();
    for (const [id, position] of positions) {
      if (position.owner) continue;
      const group = positionsByQuestion.get(position.questionId) ?? [];
      group.push([id, position]);
      positionsByQuestion.set(position.questionId, group);
      if (position.atMs === Infinity && !endByQuestion.has(position.questionId)) endByQuestion.set(position.questionId, position.node);
    }
    for (const group of positionsByQuestion.values()) group.sort(([, a], [, b]) => {
      if (a.atMs === Infinity || b.atMs === Infinity) return a.atMs === b.atMs ? 0 : a.atMs === Infinity ? 1 : -1;
      return a.node === b.node ? 0 : a.node.compareDocumentPosition(b.node) & 4 ? -1 : 1;
    });
    const positionByAnswer = new Map<string, string>();
    const answersByPosition = new Map<string, SavedAnswerPlacement[]>();
    const firstIdentityIds = new Set<string>();
    const orderedSourceAnswers = new Set<string>();
    const answersByRun = new Map<string, SavedAnswerPlacement[]>();
    const compare = (a: SavedAnswerPlacement, b: SavedAnswerPlacement) =>
      authoredByAnswer.get(a.answerId)! - authoredByAnswer.get(b.answerId)! || a.answerId.localeCompare(b.answerId);
    for (const [questionId, answers] of owners.byQuestion) {
      for (const answer of answers) authoredByAnswer.set(answer.answerId, answer.authoredAtMs ?? sourceTimes.get(answer.answerId) ?? answer.atMs ?? -Infinity);
      const seenRuns = new Set<string>();
      for (const answer of [...answers].sort(compare)) {
        if (answer.identity !== false) {
          if (!answer.runId || !seenRuns.has(answer.runId)) firstIdentityIds.add(answer.answerId);
          if (answer.runId) seenRuns.add(answer.runId);
        }
        const questionPositions = positionsByQuestion.get(questionId);
        const positionIndex = questionPositions?.findIndex(([, position]) => position.atMs > authoredByAnswer.get(answer.answerId)!) ?? -1;
        const position = questionPositions?.[positionIndex];
        // Native replies already inserted by authored time need no portal when
        // their source boundary immediately precedes the chosen successor.
        // An intervening row (or a source after the target) still needs placement.
        const sourceItemId = questionPositions?.[positionIndex - 1]?.[1].sourceItemId;
        if (sourceItemId && answerFor(owners, sourceItemId)?.answerId === answer.answerId) orderedSourceAnswers.add(answer.answerId);
        if (position) {
          positionByAnswer.set(answer.answerId, position[0]);
          const group = answersByPosition.get(position[0]) ?? [];
          group.push(answer);
          answersByPosition.set(position[0], group);
        }
      }
    }
    for (const answer of owners.byId.values()) if (answer.runId) {
      const group = answersByRun.get(answer.runId) ?? [];
      group.push(answer);
      answersByRun.set(answer.runId, group);
    }
    for (const group of answersByRun.values()) group.sort(compare);
    const boundariesByRun = new Map<string, RunPlacementBoundary[]>();
    for (const boundary of boundaries) {
      const group = boundariesByRun.get(boundary.runId) ?? [];
      group.push(boundary);
      boundariesByRun.set(boundary.runId, group);
    }
    const runKeys = new Map<string, unknown[]>();
    const logicalRunKeys = new Map<string, unknown[]>();
    for (const runId of new Set([...boundariesByRun.keys(), ...answersByRun.keys()])) {
      const keys: unknown[] = [];
      for (const boundary of boundariesByRun.get(runId) ?? []) keys.push(boundary.questionId, boundary.atMs, boundary.afterEventSeq, endByQuestion.get(boundary.questionId));
      for (const answer of answersByRun.get(runId) ?? []) keys.push(answer.answerId, answer.questionId, authoredByAnswer.get(answer.answerId), endByQuestion.get(answer.questionId));
      runKeys.set(runId, keys);
      const logical: unknown[] = [];
      for (const boundary of boundariesByRun.get(runId) ?? []) logical.push(boundary.questionId, boundary.atMs, boundary.afterEventSeq);
      for (const answer of answersByRun.get(runId) ?? []) logical.push(answer.answerId, answer.questionId, authoredByAnswer.get(answer.answerId), answer.chronological);
      logicalRunKeys.set(runId, logical);
    }
    return { authoredByAnswer, positionByAnswer, answersByPosition, firstIdentityIds, orderedSourceAnswers, boundariesByRun, answersByRun, endByQuestion, runKeys, logicalRunKeys };
  }, [owners, positions, sources, boundaries]);
  const lookupSignature = useMemo(() => JSON.stringify(answers), [answers]);
  const lookupKey = useMemo(() => ({}), [lookupSignature]);
  const value = useMemo(() => ({ ...owners, ...index, lookupKey, ready, positions, sources, targets, boundaries, itemRuns, runIdentities, register, registerSource, registerTarget, registerRunItem }), [owners, index, lookupKey, ready, positions, sources, targets, boundaries, itemRuns, runIdentities, register, registerSource, registerTarget, registerRunItem]);
  const [store] = useState<PlacementStore>(() => {
    const listeners = new Set<() => void>();
    const store: PlacementStore = { value, subscribe(listener) { listeners.add(listener); return () => { listeners.delete(listener); }; }, publish(next) {
      if (store.value === next) return;
      store.value = next;
      for (const listener of listeners) listener();
    } };
    return store;
  });
  useLayoutEffect(() => { store.publish(value); }, [store, value]);
  return <Context.Provider value={store}>{children}</Context.Provider>;
}

export function TaskChatQuestionGroup({ questionId, children }: { questionId?: string; children: ReactNode }) {
  return <Question.Provider value={questionId}>{children}</Question.Provider>;
}

export function useTaskChatAnswerQuestions() {
  return usePlacementContext(context => [...context.byQuestion.keys()].sort())?.byQuestion;
}

function answerFor(context: Pick<PlacementContext, "byId" | "byTranscriptPrefix"> | null, itemId: string) {
  const separator = itemId.lastIndexOf(":") + 1;
  return context?.byId.get(itemId) ??
    (/^\d+$/.test(itemId.slice(separator)) ? context?.byTranscriptPrefix.get(itemId.slice(0, separator)) : undefined);
}

function authoredAt(context: PlacementContext, answer: SavedAnswerPlacement) {
  return context.authoredByAnswer.get(answer.answerId) ?? answer.authoredAtMs ?? answer.atMs ?? -Infinity;
}
function firstIdentity(context: PlacementContext | null, answer: SavedAnswerPlacement | undefined) {
  if (!context || !answer?.runId) return true;
  return context.firstIdentityIds.has(answer.answerId) || !context.byQuestion.has(answer.questionId);
}
function positionFor(context: PlacementContext, answer: SavedAnswerPlacement) {
  return context.positionByAnswer.get(answer.answerId);
}

function needsAnswerPlacement(context: PlacementContext, answer: SavedAnswerPlacement, questionId?: string) {
  // The source already owns its group's end, including retained attachments.
  // Only an intervening authored item needs a same-question prose portal.
  return answer.questionId !== questionId || (answer.chronological &&
    !context.orderedSourceAnswers.has(answer.answerId) &&
    context.positions.get(positionFor(context, answer) ?? "")?.atMs !== Infinity);
}

/** A boundary before retained content, or (without atMs) the end of a question.
 * sourceItemId identifies the native reply already rendered after this boundary. */
export function TaskChatAnswerSlot({ questionId: explicitQuestion, atMs = Infinity, sourceItemId }: { questionId?: string; atMs?: number; sourceItemId?: string }) {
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
    context?.register(id, node && questionId ? { node, questionId, atMs, owner, sourceItemId } : null);
  }, [context?.register, id, questionId, atMs, owner, sourceItemId]);
  if (!context || !questionId || (!context.byQuestion.size && !context.boundaries.length)) return null;
  return <div ref={ref} className="empty:hidden">{context && questionId ? context.answersByPosition.get(id)?.map(answer =>
    <div key={answer.answerId} ref={targetRef(answer.answerId)} data-saved-answer-slot={answer.answerId} className="empty:hidden" />) : null}</div>;
}

export function useTaskChatAnswerLookup() {
  const context = usePlacementContext(context => [context.lookupKey]);
  return useCallback((itemId: string) => answerFor(context, itemId), [context]);
}

export function useTaskChatAnswerIdentity(itemId: string, enabled = true) {
  const context = usePlacementContext(context => [firstIdentity(context, answerFor(context, itemId))], enabled);
  return firstIdentity(context, answerFor(context, itemId));
}

export function useTaskChatAnswerTarget(itemId: string, enabled = true) {
  const questionId = useContext(Question);
  const context = usePlacementContext(context => {
    const answer = answerFor(context, itemId);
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
  const questionId = useContext(Question);
  const context = usePlacementContext(context => [context.ready, ...parts.flatMap(part => {
    const answer = part.answerId ? answerFor(context, part.answerId) : undefined;
    return [answer?.questionId, answer ? needsAnswerPlacement(context, answer, questionId) : false, answer ? context.positionByAnswer.get(answer.answerId) : undefined,
      ...(part.placement ? (context.byQuestion.get(part.placement.questionId) ?? []).filter(answer => answer.transcriptPrefix).flatMap(answer => [answer.answerId, authoredAt(context, answer)]) : [])];
  })]);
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
  const questionId = useContext(Question);
  const questionOrder = useContext(QuestionOrder);
  const context = usePlacementContext(context => questionOrder
    ? [...(runId ? context.logicalRunKeys.get(runId) ?? [] : [])]
    : [questionId ? context.endByQuestion.get(questionId) : undefined, ...(runId ? context.runKeys.get(runId) ?? [] : [])]);
  return (atMs: number | undefined, eventSeq?: number) => {
    if (!context || !runId || atMs === undefined || !Number.isFinite(atMs)) return undefined;
    const boundary = context.boundariesByRun.get(runId)?.findLast(point => !authoredBeforeHeard(atMs, eventSeq, point));
    // A finished saved answer is a chronological floor, not an inferred ACK.
    // An older receipt must not pull subsequent work above that answer's
    // known question while a newer receipt is still missing.
    const previousAnswer = !preserveFinishedAnswers ? undefined : context.answersByRun.get(runId)
      ?.findLast(answer => authoredAt(context, answer) < atMs);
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
    const from = questionId ? end(questionId) : undefined;
    const to = end(destination.questionId);
    // A deferred/unloaded question is not a drawing destination. Until its
    // actual group mounts, keep the complete base part (and its header).
    if (!to || (from && !(from.compareDocumentPosition(to) & 4))) return undefined;
    return { questionId: destination.questionId, atMs, runId };
  };
}

function TaskChatPlacedRunItem({ itemId, placement, ownsIdentity = true, children }: { itemId: string; placement: { questionId: string; atMs: number; runId?: string }; ownsIdentity?: boolean; children: ReactNode }) {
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
  const context = usePlacementContext(context => {
    const runId = item.kind === "marker" ? item.runId : context.itemRuns.get(item.id);
    return [runId, runId ? context.runIdentities.get(runId) : undefined];
  });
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
  if (item.kind === "task_handoff") return item.atMs ?? Date.parse(item.handoff.createdAt);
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
  const inheritedIdentity = useContext(Identity);
  const questionId = useContext(Question);
  const context = usePlacementContext(context => {
    const answer = answerFor(context, itemId);
    return [context.registerSource, answer?.answerId, answer ? needsAnswerPlacement(context, answer, questionId) : false,
      context.ready, answer ? context.positionByAnswer.get(answer.answerId) : undefined, firstIdentity(context, answer)];
  });
  const answer = answerFor(context, itemId);
  const id = useId();
  useLayoutEffect(() => {
    if (!answer || atMs === undefined || !Number.isFinite(atMs)) return;
    context?.registerSource(id, { answerId: answer.answerId, atMs });
    return () => context?.registerSource(id, null);
  }, [context?.registerSource, id, answer?.answerId, atMs]);
  const target = useTaskChatAnswerTarget(itemId);
  // Discover the destination in layout before parsing/drawing the same saved
  // prose twice. Missing/unmounted questions still keep their source fallback.
  if (!target && context && answer && needsAnswerPlacement(context, answer, questionId) &&
      (!context.ready || context.positionByAnswer.has(answer.answerId))) return null;
  return target ? createPortal(<>{firstIdentity(context, answer) ? identity ?? inheritedIdentity : null}<div className="flex w-full flex-col gap-1">{children}</div></>, target, itemId) : children;
}
