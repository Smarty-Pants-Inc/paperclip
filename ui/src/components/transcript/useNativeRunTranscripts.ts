import { TranscriptSequence } from "../../lib/transcript-sequence";
import { useTranscriptLiveStream } from "../../context/LiveUpdatesProvider";
import { liveRunEvent, mergeRunEvents } from "../../lib/live-run-event";
import { useCallback, useContext, useEffect, useMemo, useRef, useState } from "react";
import { QueryClientContext } from "@tanstack/react-query";
import type { HeartbeatRunEvent } from "@paperclipai/shared";
import type { TranscriptEntry } from "@/adapters";
import { errorCodes } from "@/api/errors";
import { heartbeatsApi } from "@/api/heartbeats";
import { nativeRunActivityLabel, nativeRunEventsToTranscript } from "./native-run-events";
import { readTranscriptRequest } from "./read-transcript-request";

const EVENT_PAGE_SIZE = 1_000;
const EVENT_POLL_INTERVAL_MS = 2_000;
const p22135 = (what: string, data: Record<string, unknown>) => {
  try { (globalThis as unknown as { __p22135?: (line: string) => void }).__p22135?.("[p22135] " + JSON.stringify({ what, t: Math.round(performance.now()), ...data })); } catch { /* probe only */ }
};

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
}

export interface NativeRunTranscriptError {
  message: string;
  failedAt: string;
}

function isLive(status: string): boolean {
  return status === "queued" || status === "running";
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
  const persistedEventsByRunRef = useRef(new Map<string, HeartbeatRunEvent[]>());
  // Deltas beyond a transport gap are not a contiguous answer yet. Keep them
  // off the painted transcript until history has supplied the missing prefix.
  const pendingEventsByRunRef = useRef(new Map<string, HeartbeatRunEvent[]>());
  const [errorsByRun, setErrorsByRun] = useState<Map<string, NativeRunTranscriptError>>(new Map());
  const [hydratedRunIds, setHydratedRunIds] = useState<ReadonlySet<string>>(new Set());
  const [hydratedStatusByRun, setHydratedStatusByRun] = useState(new Map<string, { status: string; full: boolean }>());
  const [retryGeneration, setRetryGeneration] = useState(0);
  const retry = useCallback(() => setRetryGeneration((value) => value + 1), []);
  const projectionCacheRef = useRef(new Map<string, { events: HeartbeatRunEvent[]; transcript: TranscriptEntry[]; activityLabel?: string }>());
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
  const historyReadsRef = useRef(new Map<string, AbortSignal>());
  const interruptedReadsRef = useRef(new Set<string>());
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
    sequencesRef.current.clear(); gapPendingRef.current.clear(); setCatchingUpRunIds(new Set()); interruptedReadsRef.current.clear();
  }, [options.companyId]);
  const stream = useTranscriptLiveStream(nativeRuns.filter(run => isLive(run.status)).map(run => run.id), options, event => {
    const runId = typeof event.payload.runId === "string" ? event.payload.runId : null;
    if (!runId || !nativeRuns.some(run => run.id === runId)) return;
    if (event.type === "heartbeat.run.status" && typeof event.payload.status === "string" && !isLive(event.payload.status)) {
      refreshByRunRef.current.get(runId)?.(true); return;
    }
    const row = liveRunEvent(event);
    if (!row) return;
    const cursor = sequence(runId);
    const envelope = row.payload?.prpEvent;
    const hasTranscriptBody = envelope !== null && typeof envelope === "object" && !Array.isArray(envelope);
    // Only the publisher can distinguish a stored lifecycle row from a
    // canonical row whose body was stripped. Unknown/older publishers retain
    // the history requirement; every row still participates in gap detection.
    if (!hasTranscriptBody && event.payload.transcriptBody !== false) cursor.requireHistory(row.seq);
    if (cursor.observe(row.seq)) {
      if (!gapPendingRef.current.has(runId)) {
        gapPendingRef.current.add(runId);
        // A stream watermark ahead of persistence requests catch-up, not an
        // error. Only a failed read or a completed run's missing history fails.
        setCatchingUpRunIds(new Set(gapPendingRef.current));
      }
      // A new row is fresh evidence: if a short read has finished, retry now
      // rather than waiting for its fallback timer. In-flight reads coalesce.
      p22135("gap-refresh", { run: runId.slice(0, 8), seq: row.seq, persisted: cursor.persisted, missing: cursor.missingThrough, reader: refreshByRunRef.current.has(runId) });
      refreshByRunRef.current.get(runId)?.();
    }
    if (!hasTranscriptBody) return;
    if (cursor.needsCatchup) {
      pendingEventsByRunRef.current.set(runId, mergeRunEvents(pendingEventsByRunRef.current.get(runId) ?? [], [row]));
      return;
    }
    setEventsByRun(previous => new Map(previous).set(runId, mergeRunEvents(previous.get(runId) ?? [], [row])));
  });


  useEffect(() => {
    const context = [stream.healthy, stream.epoch, retryGeneration, options.enabled, options.companyId, queryClient];
    const changed = context.map((value, index) => value !== refreshContextRef.current[index]);
    const streamChanged = changed[0] || changed[1];
    const refreshExisting = changed.slice(2).some(Boolean);
    refreshContextRef.current = context;
    const runsById = new Map(nativeRuns.map(run => [run.id, run]));
    // A stream transition has nothing to add to an already-hydrated terminal
    // run. Every other run is disposed here and re-read below, as on Retry.
    const settled = (run: NativeRunTranscriptSource) => !isLive(run.status) && hydratedStatusByRun.get(run.id)?.status === run.status
      && !errorsByRun.has(run.id) && !historyReadsRef.current.has(run.id) && !sequence(run.id).needsCatchup;
    // Reconcile each run's reader, not the whole effect's shared lifetime.
    // Adding/removing a sibling or changing its status must not abort this run.
    for (const [id, lifetime] of readLifetimesRef.current) {
      const run = runsById.get(id);
      if (options.enabled === false || refreshExisting || !run || (streamChanged && !settled(run))
        || lifetime.status !== run.status || lifetime.conversationOnly !== Boolean(run.conversationOnly)) {
        p22135("dispose", { run: id.slice(0, 8), enabled: options.enabled, refreshExisting, gone: !run, streamChanged,
          settled: run ? settled(run) : null, status: [lifetime.status, run?.status ?? null],
          mode: [lifetime.conversationOnly, run ? Boolean(run.conversationOnly) : null], healthy: stream.healthy, epoch: stream.epoch });
        lifetime.dispose();
        readLifetimesRef.current.delete(id);
      }
    }
    if (options.enabled === false) return;
    const changedModes = new Set<string>();
    for (const run of nativeRuns) {
      const mode = Boolean(run.conversationOnly);
      if (conversationOnlyByRunRef.current.get(run.id) !== mode) {
        changedModes.add(run.id); cursorByRunRef.current.delete(run.id); sequencesRef.current.delete(run.id);
        for (const row of pendingEventsByRunRef.current.get(run.id) ?? []) sequence(run.id).requireHistory(row.seq);
      }
      if (changedModes.has(run.id) || !persistedEventsByRunRef.current.has(run.id)) {
        persistedEventsByRunRef.current.set(run.id, savedHistory.get(run.id)?.events ?? []);
      }
      conversationOnlyByRunRef.current.set(run.id, mode);
    }
    const retainedIds = new Set(nativeRuns.map((run) => run.id));
    for (const id of interruptedReadsRef.current) if (!retainedIds.has(id)) interruptedReadsRef.current.delete(id);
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
    for (const id of cursorByRunRef.current.keys()) {
      if (!retainedIds.has(id)) {
        cursorByRunRef.current.delete(id); sequencesRef.current.delete(id); gapPendingRef.current.delete(id);
      }
    }
    for (const map of [persistedEventsByRunRef.current, pendingEventsByRunRef.current]) {
      for (const id of map.keys()) if (!retainedIds.has(id)) map.delete(id);
    }
    for (const id of gapPendingRef.current) if (!retainedIds.has(id)) gapPendingRef.current.delete(id);
    setCatchingUpRunIds(previous => previous.size === gapPendingRef.current.size ? previous : new Set(gapPendingRef.current));

    for (const run of nativeRuns) {
      if (readLifetimesRef.current.has(run.id)) continue;
      let cancelled = false;
      const controller = new AbortController();
      let timer: number | undefined;
      let pendingRefresh = false;
      const refreshRun = async () => {
        if (cancelled) return;
        // A row that arrives while a read is in flight may be newer than that
        // read: re-read right after it instead of waiting for the poll timer.
        if (historyReadsRef.current.has(run.id)) { pendingRefresh = true; return; }
        pendingRefresh = false;
        window.clearTimeout(timer);
        timer = undefined;
        historyReadsRef.current.set(run.id, controller.signal);
        p22135("read-start", { run: run.id.slice(0, 8), status: run.status, cursor: cursorByRunRef.current.get(run.id) ?? null,
          persisted: sequence(run.id).persisted, observed: sequence(run.id).observed, missing: sequence(run.id).missingThrough, healthy: stream.healthy, epoch: stream.epoch });
        let failed = false;
        try {
          const saved = savedHistory.get(run.id);
          let cursor = cursorByRunRef.current.get(run.id) ?? saved?.cursor ?? 0;
          const observedBeforeRead = sequence(run.id).observed;
          const incoming: HeartbeatRunEvent[] = [];
          for (;;) {
            const page = await readTranscriptRequest(
              (signal) => (run.conversationOnly ? heartbeatsApi.conversationEvents : heartbeatsApi.events)(run.id, cursor, EVENT_PAGE_SIZE, { signal }),
              controller.signal,
            );
            if (cancelled) { p22135("read-discarded", { run: run.id.slice(0, 8), rows: page.length, last: page.at(-1)?.seq ?? null }); return; }
            const last = page.at(-1);
            const nextCursor = last ? Math.max(cursor, last.seq) : cursor;
            incoming.push(...page.filter((event) => event.seq > cursor));
            if (page.length < EVENT_PAGE_SIZE || nextCursor === cursor) {
              cursor = nextCursor;
              break;
            }
            cursor = nextCursor;
          }
          // Commit this run's cursor with its rows. A slow sibling must neither
          // hold its readiness hostage nor stall live polling for this run.
          const coveredCursor = run.conversationOnly ? Math.max(cursor, observedBeforeRead) : cursor;
          cursorByRunRef.current.set(run.id, coveredCursor);
          sequence(run.id).confirm(coveredCursor);
          p22135("commit", { run: run.id.slice(0, 8), cursor: coveredCursor, persisted: sequence(run.id).persisted, missing: sequence(run.id).missingThrough, rows: incoming.length });
          failed = sequence(run.id).needsCatchup;
          if (!failed && gapPendingRef.current.delete(run.id)) setCatchingUpRunIds(new Set(gapPendingRef.current));
          const pending = pendingEventsByRunRef.current.get(run.id) ?? [];
          const ready = pending.filter(row => !failed || row.seq <= coveredCursor);
          pendingEventsByRunRef.current.set(run.id, pending.filter(row => failed && row.seq > coveredCursor));
          if (incoming.length > 0 || ready.length > 0) setEventsByRun((previous) => {
            const next = new Map(previous);
            next.set(run.id, mergeRunEvents(previous.get(run.id) ?? saved?.events ?? [], [...ready, ...incoming]));
            return next;
          });
          const previousEvents = persistedEventsByRunRef.current.get(run.id) ?? [];
          const persistedEvents = incoming.length ? mergeRunEvents(previousEvents, incoming) : previousEvents;
          persistedEventsByRunRef.current.set(run.id, persistedEvents);
          if (!failed && !isLive(run.status) && queryClient && options.companyId) {
            const key = historyKey(options.companyId, run);
            queryClient.setQueryData<SavedNativeHistory>(key, {
              events: persistedEvents,
              cursor: coveredCursor,
            });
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
          p22135("read-error", { run: run.id.slice(0, 8), cancelled, message: error instanceof Error ? error.message.slice(0, 120) : String(error).slice(0, 120) });
          if (cancelled) return;
          // Missing stored activity is not a transport failure. Leave Retry to the reader.
          failed = !errorCodes(error).includes("native_run_activity_missing");
          setErrorsByRun((previous) => {
            if (previous.has(run.id)) return previous;
            const next = new Map(previous);
            next.set(run.id, {
              message: error instanceof Error ? error.message : "Native run activity could not be loaded",
              failedAt: new Date().toISOString(),
            });
            return next;
          });
        }
        if (historyReadsRef.current.get(run.id) === controller.signal) historyReadsRef.current.delete(run.id);
        if (cancelled) return;
        setHydratedRunIds((previous) => previous.has(run.id) ? previous : new Set([...previous, run.id]));
        p22135("read-next", { run: run.id.slice(0, 8), pendingRefresh, failed, live: isLive(run.status), healthy: stream.healthy });
        if (pendingRefresh) {
          void refreshRun();
        } else if ((isLive(run.status) && !stream.healthy) || failed) {
          timer = window.setTimeout(() => {
            timer = undefined;
            void refreshRun();
          }, EVENT_POLL_INTERVAL_MS);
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
  }, [nativeRuns, retryGeneration, options.enabled, options.companyId, stream.healthy, stream.epoch, queryClient, savedHistory]);

  const { transcriptByRun, activityLabelByRun } = useMemo(() => {
    const transcripts = new Map<string, TranscriptEntry[]>();
    const labels = new Map<string, string>();
    for (const run of nativeRuns) {
      const events = eventsByRun.get(run.id) ?? savedHistory.get(run.id)?.events;
      if (!events) continue;
      let cached = projectionCacheRef.current.get(run.id);
      if (!cached || cached.events !== events) {
        cached = { events, transcript: nativeRunEventsToTranscript(events), activityLabel: nativeRunActivityLabel(events) };
        projectionCacheRef.current.set(run.id, cached);
      }
      transcripts.set(run.id, cached.transcript);
      if (cached.activityLabel) labels.set(run.id, cached.activityLabel);
    }
    for (const id of projectionCacheRef.current.keys()) {
      if (!transcripts.has(id)) projectionCacheRef.current.delete(id);
    }
    return { transcriptByRun: transcripts, activityLabelByRun: labels };
  }, [eventsByRun, nativeRuns, savedHistory]);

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
    terminalFullRunIds,
    transcriptByRun, activityLabelByRun, errorsByRun, catchingUpRunIds, hydratedRunIds: availableRunIds, terminalHydratedRunIds: availableTerminalRunIds, retry,
    isInitialHydrating: nativeRuns.some((run) => !availableRunIds.has(run.id)),
  };
}
