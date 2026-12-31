import { TranscriptSequence } from "../../lib/transcript-sequence";
import { useTranscriptLiveStream } from "../../context/LiveUpdatesProvider";
import { liveRunEvent, mergeRunEvents } from "../../lib/live-run-event";
import { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { QueryClientContext } from "@tanstack/react-query";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import type { TranscriptEntry } from "@/adapters";
import { errorCodes, errorRetryAfterMs } from "@/api/errors";
import { heartbeatsApi } from "@/api/heartbeats";
import { nativeEnvironmentStartup, nativeEnvironmentStartupReceipt, nativeRunActivityLabel, nativeRunEventsToTranscript } from "./native-run-events";
import { piStopReturnedCommentIds } from "./run-log-only-events";
import { readTranscriptRequest } from "./read-transcript-request";
import { allowHistoryReads, historyReadTurn, historyRetryDelay, holdHistoryReads, pageInBackground } from "./history-read-queue";

const EVENT_PAGE_SIZE = 1_000;
const EVENT_POLL_INTERVAL_MS = 2_000;
// Once the live line has been lost, or the page has slept, a history read older than this may hang on a connection that died with
// it, and starts again. A line that is only getting ready, however late, says nothing against a read under way.
const YOUNG_READ_MS = 5_000;
// A running reply that cannot be read is asked for again at least this often.
const LIVE_RETRY_MS = 15_000;
// How often a live line that is ready again may hurry the finished runs that wait after a failure.
const HURRY_INTERVAL_MS = 60_000;

interface SavedNativeHistory {
  events: HeartbeatRunEvent[];
  cursor: number;
}

const historyKey = (companyId: string, run: NativeRunTranscriptSource) =>
  ["native-run-transcript", companyId, run.id, Boolean(run.conversationOnly), run.status] as const;

export interface NativeRunTranscriptSource {
  id: string;
  status: string;
  conversationOnly?: boolean;
  runtimeMode?: "legacy" | "native";
  createdAt?: string | Date | null;
}

export interface NativeRunTranscriptError {
  message: string;
  failedAt: string;
}

const startedAt = (run: NativeRunTranscriptSource) => run.createdAt ? new Date(run.createdAt).getTime() || 0 : 0;

function isLive(status: string): boolean {
  return status === "queued" || status === "running";
}

// In full mode, confirm only the contiguous prefix held for this page.
// A null receipt covers a sequence that has no transcript body to paint.
function advanceLiveCoverage(cursor: TranscriptSequence, pending: Map<number, HeartbeatRunEvent | null>, ready: HeartbeatRunEvent[]) {
  let through = cursor.persisted;
  while (pending.has(through + 1)) {
    const row = pending.get(++through);
    pending.delete(through);
    if (row) ready.push(row);
  }
  cursor.confirm(through);
}

export function useNativeRunTranscripts(runs: readonly NativeRunTranscriptSource[], options: { companyId?: string | null; enabled?: boolean } = {}) {
  const queryClient = useContext(QueryClientContext);
  const nativeRunsKey = runs
    .filter((run) => run.runtimeMode === "native")
    .map((run) => `${run.id}:${run.status}:${Boolean(run.conversationOnly)}`)
    .sort()
    .join(",");
  const nativeRuns = useMemo(
    () => runs.filter((run) => run.runtimeMode === "native").map((run) => ({ ...run })),
    // The key carries every field this hook consumes.
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [nativeRunsKey],
  );
  const savedHistory = useMemo(() => {
    const saved = new Map<string, SavedNativeHistory>();
    if (queryClient && options.companyId && options.enabled !== false) {
      for (const run of nativeRuns) {
        if (isLive(run.status)) continue;
        const history = queryClient.getQueryData<SavedNativeHistory>(historyKey(options.companyId, run));
        if (history) saved.set(run.id, history);
      }
    }
    return saved;
  }, [queryClient, options.companyId, options.enabled, nativeRuns]);
  const [eventsByRun, setEventsByRun] = useState<Map<string, HeartbeatRunEvent[]>>(new Map());
  // Null means a full-mode read skipped socket-covered rows; this view can
  // settle locally but can no longer supply canonical history to a remount.
  const persistedEventsByRunRef = useRef(new Map<string, HeartbeatRunEvent[] | null>());
  // Keep deltas beyond a gap off the painted transcript until the prefix is filled.
  const pendingEventsByRunRef = useRef(new Map<string, Map<number, HeartbeatRunEvent | null>>());
  const [errorsByRun, setErrorsByRun] = useState<Map<string, NativeRunTranscriptError>>(new Map());
  const [hydratedRunIds, setHydratedRunIds] = useState<ReadonlySet<string>>(new Set());
  const [hydratedStatusByRun, setHydratedStatusByRun] = useState(new Map<string, { status: string; full: boolean }>());
  const [retryGeneration, setRetryGeneration] = useState(0);
  // Failed reads in a row, per run. A new reader of the same run goes on from it.
  const failuresRef = useRef(new Map<string, number>());
  // Finished runs that wait to be read again after a failure.
  const waitingToRetryRef = useRef(new Set<string>());
  const hurriedAtRef = useRef(-Infinity);
  // Failed runs that a person asked for again by hand.
  const askedByHandRef = useRef(new Set<string>());
  const retry = useCallback(() => {
    failuresRef.current.clear();
    allowHistoryReads();
    setRetryGeneration((value) => value + 1);
  }, []);
  const projectionCacheRef = useRef(new Map<string, { events: HeartbeatRunEvent[]; transcript: TranscriptEntry[]; activityLabel?: string; stopReturned?: string[]; environment?: "reused" | "fresh" }>());
  const cursorByRunRef = useRef(new Map<string, number>());
  const conversationOnlyByRunRef = useRef(new Map<string, boolean>());

  const sequencesRef = useRef(new Map<string, TranscriptSequence>());
  const sequence = (id: string) => {
    let value = sequencesRef.current.get(id);
    if (!value) { value = new TranscriptSequence(); sequencesRef.current.set(id, value); }
    return value;
  };
  const gapPendingRef = useRef(new Set<string>());
  const [catchingUpRunIds, setCatchingUpRunIds] = useState<ReadonlySet<string>>(new Set());
  // An environment receipt seen on the live stream, in any history mode: compact history never stores it, and a
  // full read may land after the startup step it answers. Either source tells the page the computer was reused.
  const [liveEnvironmentByRun, setLiveEnvironmentByRun] = useState<ReadonlyMap<string, "reused" | "fresh">>(new Map());
  const historyReadsRef = useRef(new Map<string, AbortSignal>());
  const readStartedAtRef = useRef(new WeakMap<AbortSignal, number>());
  // A reader outlives a change of the live line's state, so it asks for the state as it is now.
  const streamHealthyRef = useRef(false);
  const streamWasReadyRef = useRef(false);
  const wakesRef = useRef(0);
  const interruptedReadsRef = useRef(new Set<string>());
  // Runs whose terminal status the socket delivered before the run list caught up.
  const endedRunsRef = useRef(new Set<string>());
  // Live runs whose socket dropped, resynced or woke since their last full read: rows sent in
  // the meantime may never arrive, so the next catch-up reads through to a short page.
  const readThroughRef = useRef(new Set<string>());
  const refreshByRunRef = useRef(new Map<string, (force?: boolean) => void>());
  const previousCompanyRef = useRef(options.companyId);
  const refreshContextRef = useRef<readonly unknown[]>([]);
  const readLifetimesRef = useRef(new Map<string, {
    status: string; conversationOnly: boolean; dispose: () => void;
  }>());
  useEffect(() => () => {
    for (const lifetime of readLifetimesRef.current.values()) lifetime.dispose();
    readLifetimesRef.current.clear();
  }, []);
  useEffect(() => {
    if (previousCompanyRef.current === options.companyId) return;
    previousCompanyRef.current = options.companyId;
    setEventsByRun(new Map()); setErrorsByRun(new Map()); setHydratedRunIds(new Set()); setHydratedStatusByRun(new Map());
    projectionCacheRef.current.clear(); cursorByRunRef.current.clear(); conversationOnlyByRunRef.current.clear();
    persistedEventsByRunRef.current.clear(); pendingEventsByRunRef.current.clear();
    setLiveEnvironmentByRun(new Map());
    streamWasReadyRef.current = false; failuresRef.current.clear();
    sequencesRef.current.clear(); gapPendingRef.current.clear(); setCatchingUpRunIds(new Set()); interruptedReadsRef.current.clear(); endedRunsRef.current.clear(); readThroughRef.current.clear();
  }, [options.companyId]);
  const stream = useTranscriptLiveStream(nativeRuns.filter(run => isLive(run.status)).map(run => run.id), options, event => {
    const runId = event.payload.runId;
    if (typeof runId !== "string" || !runId) return;
    const run = nativeRuns.find(run => run.id === runId);
    if (!run) return;
    if (event.type === "heartbeat.run.status" && typeof event.payload.status === "string" && isLive(event.payload.status)) endedRunsRef.current.delete(runId);
    if (event.type === "heartbeat.run.status" && typeof event.payload.status === "string" && !isLive(event.payload.status)) {
      endedRunsRef.current.add(runId);
      refreshByRunRef.current.get(runId)?.(true); return;
    }
    const row = liveRunEvent(event);
    if (!row) return;
    const environment = nativeEnvironmentStartupReceipt(row);
    if (environment) setLiveEnvironmentByRun(previous => previous.get(runId) === environment ? previous : new Map(previous).set(runId, environment));
    const cursor = sequence(runId);
    const envelope = row.payload?.prpEvent;
    const runnerConnection = row.eventType === "native.runner_connection";
    const hasTranscriptBody = runnerConnection
      ? typeof row.payload?.state === "string"
      : envelope !== null && typeof envelope === "object" && !Array.isArray(envelope);
    // Only the publisher can distinguish a stored lifecycle row from a
    // canonical row whose body was stripped. Unknown/older publishers retain
    // the history requirement; every row still participates in gap detection.
    const hasNoTranscriptBody = !runnerConnection && event.payload.transcriptBody === false;
    if (!hasTranscriptBody && !hasNoTranscriptBody) cursor.requireHistory(row.seq);
    cursor.observe(row.seq);
    const ready: HeartbeatRunEvent[] = [];
    const eligible = run.conversationOnly ? hasTranscriptBody : row.seq > cursor.persisted && (hasTranscriptBody || hasNoTranscriptBody);
    if (eligible) {
      if (run.conversationOnly && !cursor.needsCatchup) {
        ready.push(row);
      } else {
        let pending = pendingEventsByRunRef.current.get(runId);
        if (!pending) pendingEventsByRunRef.current.set(runId, pending = new Map());
        // A stored lifecycle row still carries its payload (a run's preparing label, for example).
        pending.set(row.seq, hasTranscriptBody ? row : pending.get(row.seq) ?? row);
        if (!run.conversationOnly) advanceLiveCoverage(cursor, pending, ready);
      }
    }
    if (cursor.needsCatchup) {
      if (!gapPendingRef.current.has(runId)) {
        gapPendingRef.current.add(runId);
        // A stream watermark ahead of persistence requests catch-up, not an
        // error. Only a failed read or a completed run's missing history fails.
        setCatchingUpRunIds(new Set(gapPendingRef.current));
      }
      // A new row is fresh evidence: if a short read has finished, retry now
      // rather than waiting for its fallback timer. In-flight reads coalesce.
      refreshByRunRef.current.get(runId)?.();
    } else if (!run.conversationOnly && gapPendingRef.current.delete(runId)) {
      setCatchingUpRunIds(new Set(gapPendingRef.current));
    }
    if (ready.length) setEventsByRun(previous => new Map(previous).set(runId, mergeRunEvents(previous.get(runId) ?? [], ready)));
  });


  useEffect(() => {
    streamHealthyRef.current = stream.healthy;
    const woke = stream.wakes !== wakesRef.current;
    wakesRef.current = stream.wakes;
    const context = [stream.healthy, stream.epoch, retryGeneration, options.enabled, options.companyId, queryClient];
    const changed = context.map((value, index) => value !== refreshContextRef.current[index]);
    const streamChanged = changed[0] || changed[1];
    // The epoch moves when the line opens, closes or resyncs. Before the line was ever ready here, that is still the first opening.
    const lineLost = woke || (changed[1]! && streamWasReadyRef.current);
    if (stream.healthy) streamWasReadyRef.current = true;
    if (streamChanged) for (const run of nativeRuns) if (isLive(run.status)) readThroughRef.current.add(run.id);
    const refreshExisting = changed.slice(2).some(Boolean);
    refreshContextRef.current = context;
    if (changed[2] && retryGeneration) askedByHandRef.current = new Set(errorsByRun.keys());
    const runsById = new Map(nativeRuns.map(run => [run.id, run]));
    // Started again from the first row, a read under way would only fetch the same history twice.
    const readingNow = (id: string) => {
      const read = historyReadsRef.current.get(id);
      return read !== undefined && (!lineLost || Date.now() - (readStartedAtRef.current.get(read) ?? 0) < YOUNG_READ_MS);
    };
    // Reconcile each run's reader, not the whole effect's shared lifetime.
    // Adding/removing a sibling or changing its status must not abort this run.
    for (const [id, lifetime] of readLifetimesRef.current) {
      const run = runsById.get(id);
      const keep = options.enabled !== false && !refreshExisting && run !== undefined
        && lifetime.status === run.status && lifetime.conversationOnly === Boolean(run.conversationOnly);
      // The line carries nothing new about a finished run: its reader goes on, or waits its time after a failure. Only a page
      // that slept starts an old read again, because its connection may have died.
      if (keep && (!streamChanged || (!isLive(run.status) && !(woke && historyReadsRef.current.has(id))))) continue;
      if (keep && readingNow(id)) {
        // A running reply may have stored rows the line did not carry: read on from the last row once this read is in.
        if (isLive(run.status)) refreshByRunRef.current.get(id)?.(true);
        continue;
      }
      lifetime.dispose();
      readLifetimesRef.current.delete(id);
    }
    if (options.enabled === false) return;
    const changedModes = new Set<string>();
    for (const run of nativeRuns) {
      const mode = Boolean(run.conversationOnly);
      if (conversationOnlyByRunRef.current.get(run.id) !== mode) {
        changedModes.add(run.id); cursorByRunRef.current.delete(run.id); sequencesRef.current.delete(run.id);
        const pending = pendingEventsByRunRef.current.get(run.id);
        for (const [seq, row] of pending ?? []) {
          if (row) sequence(run.id).requireHistory(seq);
          else pending?.delete(seq);
        }
      }
      if (changedModes.has(run.id) || !persistedEventsByRunRef.current.has(run.id)) {
        persistedEventsByRunRef.current.set(run.id, savedHistory.get(run.id)?.events ?? []);
      }
      conversationOnlyByRunRef.current.set(run.id, mode);
    }
    const retainedIds = new Set(nativeRuns.map((run) => run.id));
    for (const id of interruptedReadsRef.current) if (!retainedIds.has(id)) interruptedReadsRef.current.delete(id);
    for (const id of endedRunsRef.current) if (!retainedIds.has(id)) endedRunsRef.current.delete(id);
    for (const id of readThroughRef.current) if (!retainedIds.has(id)) readThroughRef.current.delete(id);
    const retainMap = <T,>(previous: Map<string, T>) => {
      const next = new Map([...previous].filter(([id]) => retainedIds.has(id)));
      return next.size === previous.size ? previous : next;
    };
    setEventsByRun(previous => {
      let next = retainMap(previous);
      for (const [id, saved] of savedHistory) {
        if (!next.has(id) || changedModes.has(id)) {
          if (next === previous) next = new Map(next);
          next.set(id, mergeRunEvents(saved.events, next.get(id) ?? []));
        }
      }
      return next;
    });
    setErrorsByRun(retainMap);
    setHydratedStatusByRun(retainMap);
    setHydratedRunIds((previous) => {
      const next = new Set([...previous].filter((id) => retainedIds.has(id)));
      return next.size === previous.size ? previous : next;
    });
    for (const map of [cursorByRunRef.current, sequencesRef.current, conversationOnlyByRunRef.current,
      persistedEventsByRunRef.current, pendingEventsByRunRef.current, failuresRef.current]) {
      for (const id of map.keys()) if (!retainedIds.has(id)) map.delete(id);
    }
    for (const id of gapPendingRef.current) if (!retainedIds.has(id)) gapPendingRef.current.delete(id);
    setCatchingUpRunIds(previous => previous.size === gapPendingRef.current.size ? previous : new Set(gapPendingRef.current));

    // The line is back, so the server may be too. Not at every return: a line that comes and goes must not start them all.
    if (changed[0] && stream.healthy && performance.now() - hurriedAtRef.current > HURRY_INTERVAL_MS) {
      hurriedAtRef.current = performance.now();
      for (const id of [...waitingToRetryRef.current]) refreshByRunRef.current.get(id)?.();
    }
    for (const run of [...nativeRuns].sort((a, b) => startedAt(b) - startedAt(a))) {
      if (readLifetimesRef.current.has(run.id)) continue;
      let cancelled = false;
      let queued = false;
      const controller = new AbortController();
      let timer: number | undefined;
      let pendingRefresh = false;
      const refreshRun = async () => {
        if (cancelled) return;
        // A row that arrives while a read is in flight may be newer than that
        // read: re-read right after it instead of waiting for the poll timer.
        if (historyReadsRef.current.has(run.id)) { pendingRefresh = true; return; }
        if (queued) return;
        window.clearTimeout(timer);
        timer = undefined;
        waitingToRetryRef.current.delete(run.id);
        // Finished runs take turns. The running reply does not wait for them.
        let release: (() => void) | null = null;
        if (!isLive(run.status)) {
          queued = true;
          release = await historyReadTurn(startedAt(run), controller.signal, askedByHandRef.current.delete(run.id));
          queued = false;
          if (!release) return;
          // Ended in the moment its turn came: it must not stand as a read under way, or the run's next reader waits for it.
          if (cancelled) { release(); return; }
        }
        pendingRefresh = false;
        historyReadsRef.current.set(run.id, controller.signal);
        readStartedAtRef.current.set(controller.signal, Date.now());
        let failed = false;
        let retryAfterMs: number | null = null;
        try {
          const saved = savedHistory.get(run.id);
          let cursor = cursorByRunRef.current.get(run.id) ?? saved?.cursor ?? 0;
          const tracked = sequence(run.id);
          const observedBeforeRead = tracked.observed;
          const incoming: HeartbeatRunEvent[] = [];
          // Rows covered for this read only; the shared coverage moves when the read commits.
          let covered = 0;
          for (;;) {
            covered = Math.max(covered, tracked.persisted);
            const afterSeq = run.conversationOnly ? cursor : Math.max(cursor, covered);
            if (afterSeq > cursor) persistedEventsByRunRef.current.set(run.id, null);
            // Rows the socket delivered after a gap are already held: read only up to the
            // last missing row below them, in one request even when several gaps remain.
            const held = run.conversationOnly ? undefined : pendingEventsByRunRef.current.get(run.id);
            let limit = EVENT_PAGE_SIZE;
            const top = held?.size ? Math.max(...held.keys()) : 0;
            if (held && top > afterSeq + 1) {
              let end = top - 1;
              while (end > afterSeq && held.has(end)) end -= 1;
              if (end > afterSeq) limit = Math.min(limit, end - afterSeq);
            }
            const page = await readTranscriptRequest(
              (signal) => (run.conversationOnly ? heartbeatsApi.conversationEvents : heartbeatsApi.events)(run.id, afterSeq, limit, { signal }),
              controller.signal,
            );
            if (cancelled) return;
            const last = page.at(-1);
            const nextCursor = last && last.seq > afterSeq ? last.seq : cursor;
            incoming.push(...page.filter((event) => event.seq > afterSeq));
            if (held && limit < EVENT_PAGE_SIZE && page.length === limit && nextCursor > cursor) {
              // The gap is filled: skip the held rows after it and fill the next gap at once.
              // A finished run (or one whose terminal status the socket already sent) also
              // reads on past its last held row; a live run stops there for the socket.
              cursor = nextCursor;
              covered = cursor;
              while (held.has(covered + 1)) covered += 1;
              if (!isLive(run.status) || endedRunsRef.current.has(run.id) || readThroughRef.current.has(run.id)
                || [...held.keys()].some(seq => seq > covered)) continue;
              break;
            }
            if (page.length < limit || nextCursor === cursor || limit < EVENT_PAGE_SIZE) {
              cursor = nextCursor;
              break;
            }
            cursor = nextCursor;
          }
          // Commit this run's cursor with its rows. A slow sibling must neither
          // hold its readiness hostage nor stall live polling for this run.
          if (!pendingRefresh) readThroughRef.current.delete(run.id);
          const historyCursor = run.conversationOnly ? Math.max(cursor, observedBeforeRead) : cursor;
          cursorByRunRef.current.set(run.id, historyCursor);
          tracked.confirm(historyCursor);
          const pending = pendingEventsByRunRef.current.get(run.id);
          const ready: HeartbeatRunEvent[] = [];
          if (pending) {
            const releaseThrough = run.conversationOnly && !tracked.needsCatchup ? Infinity : historyCursor;
            for (const [seq, row] of pending) {
              if (seq > releaseThrough) continue;
              pending.delete(seq);
              if (row) ready.push(row);
            }
            if (!run.conversationOnly) advanceLiveCoverage(tracked, pending, ready);
          }
          failed = tracked.needsCatchup;
          if (!failed || isLive(run.status)) failuresRef.current.delete(run.id);
          else failuresRef.current.set(run.id, (failuresRef.current.get(run.id) ?? 0) + 1);
          if (!failed && gapPendingRef.current.delete(run.id)) setCatchingUpRunIds(new Set(gapPendingRef.current));
          if (incoming.length > 0 || ready.length > 0) setEventsByRun((previous) => {
            const next = new Map(previous);
            next.set(run.id, mergeRunEvents(previous.get(run.id) ?? saved?.events ?? [], [...ready, ...incoming]));
            return next;
          });
          const previousEvents = persistedEventsByRunRef.current.get(run.id);
          if (previousEvents) {
            const persistedEvents = incoming.length ? mergeRunEvents(previousEvents, incoming) : previousEvents;
            persistedEventsByRunRef.current.set(run.id, persistedEvents);
            if (!failed && (run.conversationOnly || tracked.persisted === historyCursor) && !isLive(run.status) && queryClient && options.companyId) {
              queryClient.setQueryData<SavedNativeHistory>(historyKey(options.companyId, run), {
                events: persistedEvents,
                cursor: historyCursor,
              });
            }
          }
          setErrorsByRun((previous) => {
            if (failed && !isLive(run.status)) return previous.has(run.id) ? previous : new Map(previous).set(run.id, {
              message: "Native run history is incomplete", failedAt: new Date().toISOString(),
            });
            if (!previous.has(run.id)) return previous;
            const next = new Map(previous);
            next.delete(run.id);
            return next;
          });
          interruptedReadsRef.current.delete(run.id);
          const full = !failed && !run.conversationOnly;
          setHydratedStatusByRun((previous) => {
            const hydrated = previous.get(run.id);
            if (hydrated?.status === run.status && hydrated.full === full) return previous;
            return new Map(previous).set(run.id, { status: run.status, full });
          });
        } catch (error) {
          if (cancelled) return;
          // Missing stored activity is not a transport failure. Leave Retry to the reader.
          failed = !errorCodes(error).includes("native_run_activity_missing");
          retryAfterMs = errorRetryAfterMs(error);
          if (retryAfterMs !== null) holdHistoryReads(retryAfterMs);
          if (failed) failuresRef.current.set(run.id, (failuresRef.current.get(run.id) ?? 0) + 1);
          setErrorsByRun((previous) => {
            if (previous.has(run.id)) return previous;
            const next = new Map(previous);
            next.set(run.id, {
              message: error instanceof Error ? error.message : "Native run activity could not be loaded",
              failedAt: new Date().toISOString(),
            });
            return next;
          });
        } finally {
          release?.();
        }
        if (historyReadsRef.current.get(run.id) === controller.signal) historyReadsRef.current.delete(run.id);
        if (cancelled) return;
        setHydratedRunIds((previous) => previous.has(run.id) ? previous : new Set([...previous, run.id]));
        if (pendingRefresh) {
          void refreshRun();
        } else if ((isLive(run.status) && !streamHealthyRef.current) || failed) {
          const failures = failuresRef.current.get(run.id) ?? 0;
          if (!isLive(run.status)) waitingToRetryRef.current.add(run.id);
          timer = window.setTimeout(() => {
            timer = undefined;
            // Coming back to the page reads a running reply again.
            if (isLive(run.status) && pageInBackground()) return;
            void refreshRun();
          }, failures ? historyRetryDelay(failures, retryAfterMs, isLive(run.status) ? LIVE_RETRY_MS : undefined) : EVENT_POLL_INTERVAL_MS);
        }
      };
      refreshByRunRef.current.set(run.id, (force = false) => {
        if (force) pendingRefresh = true;
        void refreshRun();
      });
      readLifetimesRef.current.set(run.id, {
        status: run.status, conversationOnly: Boolean(run.conversationOnly),
        dispose: () => {
          cancelled = true;
          refreshByRunRef.current.delete(run.id);
          waitingToRetryRef.current.delete(run.id);
          if (queued) interruptedReadsRef.current.add(run.id);
          controller.abort();
          if (historyReadsRef.current.get(run.id) === controller.signal) {
            interruptedReadsRef.current.add(run.id);
            historyReadsRef.current.delete(run.id);
          }
          window.clearTimeout(timer);
        },
      });
      if (refreshExisting || changedModes.has(run.id) || interruptedReadsRef.current.has(run.id) || isLive(run.status)
        || hydratedStatusByRun.get(run.id)?.status !== run.status || errorsByRun.has(run.id) || sequence(run.id).needsCatchup) void refreshRun();
    }
  }, [nativeRuns, retryGeneration, options.enabled, options.companyId, stream.healthy, stream.epoch, stream.wakes, queryClient, savedHistory]);

  const { transcriptByRun, activityLabelByRun, stopReturnedByRun, environmentStartupByRun } = useMemo(() => {
    const transcripts = new Map<string, TranscriptEntry[]>();
    const labels = new Map<string, string>();
    // What each run's startup receipt says of its computer (reused or fresh), from its history or the live stream.
    const environments = new Map<string, "reused" | "fresh">();
    // Pi's Stop receipt (the comments it handed back) is not drawn, but it is on
    // the page as soon as it is recorded, long before the stopped run ends.
    const stopReturned = new Map<string, string[]>();
    for (const run of nativeRuns) {
      const events = eventsByRun.get(run.id) ?? savedHistory.get(run.id)?.events;
      if (!events) continue;
      let cached = projectionCacheRef.current.get(run.id);
      if (!cached || cached.events !== events) {
        const returned = events.flatMap(event => {
          const envelope = event.payload?.prpEvent;
          const payload = envelope && typeof envelope === "object" && !Array.isArray(envelope)
            ? (envelope as Record<string, unknown>).payload : undefined;
          return payload && typeof payload === "object" && !Array.isArray(payload)
            ? piStopReturnedCommentIds(event.eventType, payload as Record<string, unknown>) ?? [] : [];
        });
        // Fork: the compact read brings each turn's start for the status line (native-turn.fork.ts). As an entry it would pass for content.
        cached = { events, transcript: nativeRunEventsToTranscript(run.conversationOnly ? events.filter(event => event.eventType !== "turn.started") : events), activityLabel: nativeRunActivityLabel(events),
          stopReturned: returned.length ? [...new Set(returned)] : undefined, environment: nativeEnvironmentStartup(events) };
        projectionCacheRef.current.set(run.id, cached);
      }
      transcripts.set(run.id, cached.transcript);
      if (cached.activityLabel) labels.set(run.id, cached.activityLabel);
      if (cached.stopReturned) stopReturned.set(run.id, cached.stopReturned);
      if (cached.environment) environments.set(run.id, cached.environment);
    }
    for (const id of projectionCacheRef.current.keys()) {
      if (!transcripts.has(id)) projectionCacheRef.current.delete(id);
    }
    for (const run of nativeRuns) {
      const live = liveEnvironmentByRun.get(run.id);
      if (live && environments.get(run.id) !== "reused") environments.set(run.id, live);
    }
    return { transcriptByRun: transcripts, activityLabelByRun: labels, stopReturnedByRun: stopReturned, environmentStartupByRun: environments as ReadonlyMap<string, "reused" | "fresh"> };
  }, [eventsByRun, nativeRuns, savedHistory, liveEnvironmentByRun]);

  const terminalHydratedRunIds = useMemo(() => new Set(nativeRuns
    .filter((run) => !isLive(run.status) && hydratedStatusByRun.get(run.id)?.status === run.status)
    .map((run) => run.id)), [nativeRuns, hydratedStatusByRun]);

  const availableRunIds = useMemo(() => new Set([...savedHistory.keys(), ...hydratedRunIds]), [savedHistory, hydratedRunIds]);
  const availableTerminalRunIds = useMemo(() => new Set([...savedHistory.keys(), ...terminalHydratedRunIds]), [savedHistory, terminalHydratedRunIds]);
  // Rendering may temporarily retain old paint across a mode transition. Only
  // a completed read/cache hit for the current full mode replaces compact work.
  const terminalFullRunIds = useMemo(() => new Set(nativeRuns.filter(run =>
    !isLive(run.status) && !run.conversationOnly &&
    (savedHistory.has(run.id) || (hydratedStatusByRun.get(run.id)?.full && hydratedStatusByRun.get(run.id)?.status === run.status)),
  ).map(run => run.id)), [nativeRuns, savedHistory, hydratedStatusByRun]);
  return {
    terminalFullRunIds, eventsByRun,
    transcriptByRun, activityLabelByRun, stopReturnedByRun, environmentStartupByRun, errorsByRun, catchingUpRunIds, hydratedRunIds: availableRunIds, terminalHydratedRunIds: availableTerminalRunIds, retry,
    isInitialHydrating: nativeRuns.some((run) => !availableRunIds.has(run.id)),
  };
}
