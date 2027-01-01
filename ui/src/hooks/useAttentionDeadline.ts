import { useEffect } from "react";
import { useQueryClient, type Query, type QueryClient } from "@tanstack/react-query";
import type { AttentionSummary } from "@paperclipai/shared";
import { queryKeys } from "@/lib/queryKeys";
import { noteServerTime, serverNow } from "@/lib/server-clock";

const MAX_TRACKED_DEADLINES = 64;
/** The pause after each of the first reads for one deadline, then after every further one. They grow with the time gone by. */
const PAUSES_MS = [1_000, 2_000, 4_000, 5_000, 5_000, 5_000, 10_000, 10_000, 15_000, 15_000];
const LATER_PAUSE_MS = 30_000;
/** Shorten the wait on a stale answer only during the first few attempts. */
const EARLY_READS = 6;
/** The sixth read comes 17 seconds after the first. It alone replaces one that still has no answer. Every other read
 * joins it, so a slow answer arrives, and the page never holds more connections than without a deadline. */
const REPLACING_READ = 6;
/** Look at the clock again this often: a timer stands still while the computer sleeps. */
const MAX_TIMER_MS = 5_000;

/** The reads this page started because one deadline passed. `notBefore` is a time on the page's stopwatch. */
interface DeadlineReads { started: number; notBefore: number; answeredAt: number }
const readsByClient = new WeakMap<QueryClient, Map<string, DeadlineReads>>();

/** Shared by every navigation on the page and kept across remounts, so together they read once. */
function deadlineReads(queryClient: QueryClient, deadlineKey: string): DeadlineReads {
  let byDeadline = readsByClient.get(queryClient);
  if (!byDeadline) readsByClient.set(queryClient, byDeadline = new Map());
  let reads = byDeadline.get(deadlineKey);
  if (!reads) {
    if (byDeadline.size >= MAX_TRACKED_DEADLINES) byDeadline.delete(byDeadline.keys().next().value!);
    byDeadline.set(deadlineKey, reads = { started: 0, notBefore: 0, answeredAt: 0 });
  }
  return reads;
}

/** The cards and their number. The histories lie under the same key, but no deadline waits for them. */
const showsCards = ({ queryKey }: Query) => queryKey[2] !== "history" && queryKey.at(-1) !== "run-history";

/** Read for the next time since a deadline passed. Only the first read takes the histories along. A later one could drop
 * the older rows that a person has just asked for. */
function readForDeadline(queryClient: QueryClient, companyId: string, reads: DeadlineReads) {
  const queryKey = queryKeys.attention(companyId);
  reads.started += 1;
  void queryClient.invalidateQueries(reads.started === 1 ? { queryKey } : { queryKey, predicate: showsCards },
    { cancelRefetch: reads.started === REPLACING_READ });
}

/** The badge and each visible list follow their own answer. A new count
 * cannot retire a deadline that the open list still reports. */
export function useAttentionDeadline(
  companyId: string | null | undefined,
  userId: string | null,
  snapshot: Pick<AttentionSummary, "generatedAt" | "nextSnoozeAt"> | undefined,
  answeredAt: number,
) {
  const queryClient = useQueryClient();
  const { nextSnoozeAt, generatedAt } = snapshot ?? {};
  useEffect(() => {
    if (!userId || !companyId || !nextSnoozeAt) return;
    // One deadline per viewer: the end of a snooze, or of a refused task's first hour.
    const due = Date.parse(nextSnoozeAt);
    if (!Number.isFinite(due)) return;
    noteServerTime(generatedAt);
    const reads = deadlineReads(queryClient, `${companyId}:${userId}:${nextSnoozeAt}`);
    // This answer came after the deadline and still names it. The first few times, don't sit out a long pause.
    if (reads.started > 0 && reads.started < EARLY_READS && answeredAt > reads.answeredAt) {
      reads.notBefore = Math.min(reads.notBefore, performance.now() + PAUSES_MS[0]);
    }
    reads.answeredAt = Math.max(reads.answeredAt, answeredAt);
    let timer: number;
    // The server set the deadline, so its clock says when to read, not this computer's. Then read until an answer no
    // longer names the deadline, which ends this effect. One read isn't enough: it can fail, join a read that began
    // before the deadline, or get an answer that was saved before it.
    const readWhenDue = () => {
      if (serverNow() >= due && performance.now() >= reads.notBefore) {
        reads.notBefore = performance.now() + (PAUSES_MS[reads.started] ?? LATER_PAUSE_MS);
        void readForDeadline(queryClient, companyId, reads);
      }
      const wait = Math.max(due - serverNow(), reads.notBefore - performance.now(), 0);
      timer = window.setTimeout(readWhenDue, Math.min(wait, MAX_TIMER_MS));
    };
    readWhenDue();
    return () => window.clearTimeout(timer);
  }, [companyId, userId, nextSnoozeAt, generatedAt, answeredAt, queryClient]);
}
