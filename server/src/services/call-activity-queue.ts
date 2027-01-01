import { randomUUID } from "node:crypto";
import { callActivityConnection, type Db } from "@paperclipai/db";
import { logger } from "../middleware/logger.js";
import { callsThatJoined, saveCallActivities, type CallJoining, type CallTimeLimits, type LogActivityInput } from "./activity-log.js";
import { beginIdleTrackedWork } from "./task-admission.js";
import { postgresErrorCode } from "./transient-lock-contention.js";

type Call = {
  id: string;
  row: LogActivityInput;
  joining?: CallJoining;
  finish: () => void;
  failingSince?: number;
  /** It can't be saved yet, for a reason of its own. So it doesn't wait with its company. */
  apart?: boolean;
};
/** What a group's writes need. It keeps this until its rows are saved, whatever the others need. */
type Pace = { failures: number; until: number; atOnce: number; workMs: number };

const BATCH = 100;
/** How long a write waits for a lock. Doubled each time the same company fails. */
const LOCK_MS = { first: 250, longest: 5_000 };
/** How long a statement may take beyond that. Doubled when one takes longer. */
const WORK_MS = { first: 1_000, longest: 30_000 };
const RETRY_MS = 1_000;
/** Pause between batches that fail entirely. With the table unavailable across many
 * companies this kept the writer to about a tenth of one core in testing. */
const REST = 10;
const GIVE_UP_MS = 10 * 60_000;
const DRAIN_MS = 5_000;
const DRAIN_LOCK_MS = { first: 50, longest: 1_000 };
const DRAIN_WORK_MS = { first: 1_000, longest: 2_000 };
/** Before the server stops, it can't wait long for one write. But the database finishes it without us. */
const DRAIN_STATEMENT_MS = 10_000;
const DRAIN_RETRY_MS = 100;
const DRAIN_UNFINISHED_MS = 3_500;
/** The database ends a statement at its limit. If we hear nothing for this much longer, the connection counts as dead. */
const ANSWER_MS = 500;
const CHECK_MS = 100;
/** The row itself is bad: its data, a constraint or its size. */
const ROW_REFUSED = /^(22|23|44|54)/;
/** This connection is of no use: it broke, or it leads to a database that takes no writes now. */
const CONNECTION_FAILED = /^($|08|25|28|3D|53|57|58|P0F|EPIPE)/;
const JOINING = "joining";
const APART = "apart:";

/**
 * Saves rows about calls after their responses, so nobody waits for them.
 * There is one writer with one connection, which nobody else uses. It saves
 * the waiting rows of one company at a time. A write waits only a short time
 * for a lock, and a connection must not go silent. So past a locked company or
 * a dead connection, the others get their turn. A slow database or a slow way
 * to it gets the time it needs.
 */
export function callActivityQueue(db: Db) {
  // Each company has its own retries and its own group for proven failures.
  // Membership checks wait separately until we know the destination.
  const waiting = new Map<string, { fresh: Call[]; retries: Call[] }>();
  const paces = new Map<string, Pace>();
  /** What the last write needed, with room to spare. The start for a group without a pace of its own. */
  let usualMs = WORK_MS.first;
  let restUntil = 0;
  const unfinished = new Set<() => void>();
  let unsaved = 0;
  let writing = false;
  let draining = false;
  let closed = false;
  let stopsAt = Infinity;
  let wake: (() => void) | undefined;
  let drained: (() => void) | undefined;

  function wait(call: Call) {
    const company = call.joining ? JOINING : call.row.companyId;
    const group = call.apart ? APART + company : company;
    let queue = waiting.get(group);
    if (!queue) waiting.set(group, queue = { fresh: [], retries: [] });
    (call.failingSince === undefined ? queue.fresh : queue.retries).push(call);
    return group;
  }

  function paceOf(group: string) {
    let pace = paces.get(group);
    if (!pace) paces.set(group, pace = { failures: 0, until: 0, atOnce: BATCH, workMs: 0 });
    return pace;
  }

  function take(group: string, atOnce: number) {
    const queue = waiting.get(group)!;
    const batch = queue.fresh.splice(0, atOnce);
    batch.push(...queue.retries.splice(0, atOnce - batch.length));
    // Behind the other companies, so that they get their turn.
    waiting.delete(group);
    if (queue.fresh.length || queue.retries.length) waiting.set(group, queue);
    return batch;
  }

  async function attempt(run: (connection: Db) => Promise<void>, patienceMs: number): Promise<"done" | "failed" | "locked" | "slow" | "unanswered"> {
    const connection = callActivityConnection(db);
    const startedDraining = draining;
    let received = connection.received();
    let heardAt = Date.now();
    let timer: NodeJS.Timeout | undefined;
    try {
      await Promise.race([
        run(connection.db),
        new Promise<never>((_, reject) => {
          timer = setInterval(() => {
            if (connection.received() !== received) {
              received = connection.received();
              heardAt = Date.now();
            }
            // Once the server is stopping, a limit from before that is too long to wait for. And
            // half of the time that is left then has to be enough for another connection.
            const quiet = draining === startedDraining ? patienceMs : Math.min(patienceMs, DRAIN_WORK_MS.first);
            if (Date.now() - heardAt >= Math.min(quiet + ANSWER_MS, (stopsAt - heardAt) / 2)) reject(new Error("The database doesn't answer"));
          }, CHECK_MS);
        }),
      ]);
      return "done";
    } catch (error) {
      const code = postgresErrorCode(error) ?? "";
      if (/^(40|55P03)/.test(code)) return "locked";
      if (code === "57014") return "slow";
      if (CONNECTION_FAILED.test(code)) {
        // The database goes on with a write that it has begun.
        connection.drop();
        return "unanswered";
      }
      return "failed";
    } finally {
      clearInterval(timer);
    }
  }

  /** The group whose turn it is. Waits if all of them were stuck a moment ago. */
  async function next() {
    for (;;) {
      if (closed || !waiting.size) return;
      const groups = [...waiting.keys()];
      const until = (group: string) => Math.max(paces.get(group)?.until ?? 0, restUntil);
      // Before the server stops, a stuck group must not cost the others their time.
      const ready = draining && groups.find(group => !until(group)) || groups.find(group => until(group) <= Date.now());
      if (ready) return ready;
      const pause = Math.max(0, Math.min(...groups.map(until)) - Date.now());
      await new Promise<void>(resolve => {
        const timer = setTimeout(resolve, pause).unref();
        wake = () => { clearTimeout(timer); resolve(); };
      });
    }
  }

  function end({ row, finish }: Call, saved: boolean) {
    if (!saved) logger.warn({ keyId: row.entityId, method: row.details?.method, route: row.details?.route }, "Failed to record board key call");
    unsaved--;
    finish();
  }

  function patience(pace: Pace, { first, longest }: typeof LOCK_MS) {
    return Math.min(longest, first * 2 ** pace.failures);
  }

  function retry(call: Call, startedAt: number, apart = call.apart) {
    call.failingSince ??= startedAt;
    if (Date.now() - call.failingSince >= GIVE_UP_MS) return end(call, false);
    const moved = apart && !call.apart;
    call.apart = apart;
    // A new group of rows that failed on their own waits before its first retry too.
    const group = wait(call);
    if (moved) paceOf(group).until ||= Date.now() + (draining ? DRAIN_RETRY_MS : RETRY_MS);
  }

  async function write() {
    if (writing) return;
    writing = true;
    for (let group = await next(); group; group = await next()) {
      const pace = paceOf(group);
      const calls = take(group, pace.atOnce);
      const undecided = Boolean(calls[0]!.joining);
      const startedDraining = draining;
      const [lock, work] = draining ? [DRAIN_LOCK_MS, DRAIN_WORK_MS] : [LOCK_MS, WORK_MS];
      const lockMs = patience(pace, lock);
      const workMs = Math.min(work.longest, Math.max(usualMs, pace.workMs));
      // A part started at the end of the block's budget still needs time to finish.
      // Neither PostgreSQL nor the silence check should cancel the earlier parts.
      const budgetMs = undecided || calls.length === 1 ? 0 : workMs;
      const patienceMs = lockMs + workMs + budgetMs;
      // Each extra lock wait also costs a statement. Give other companies a turn first at shutdown.
      const lockWaits = draining && pace.failures === 0 ? 0 : 10;
      const limits = { lockMs, lockWaits, budgetMs, statementMs: draining ? DRAIN_STATEMENT_MS : patienceMs };
      const startedAt = Date.now();
      let joined: (boolean | undefined)[] = [];
      let rows: (string | null)[] = [];
      let locked = false;
      const outcome = await attempt(async connection => {
        if (undecided) {
          joined = await callsThatJoined(connection, calls.map(({ row, joining }) => ({ actorId: row.actorId, joining: joining! })), limits);
        } else {
          ({ rows, locked } = await saveCallActivities(connection, calls, limits));
        }
      }, patienceMs);
      const tookMs = Date.now() - startedAt;
      // Only use a timely answer. A disconnected write may still commit, so a retry keeps its ID.
      const saved = outcome === "done" && rows.includes("saved");
      // A lock may have used up the block's time too. Don't mistake a short
      // stop at the lock-count limit for a slow statement.
      const timedOut = outcome === "done" && !saved && rows.includes(null) && tookMs >= budgetMs;
      const retryBatch = !saved && rows.some(code => code === null || !ROW_REFUSED.test(code));
      if (outcome !== "done" || retryBatch) {
        if (timedOut || outcome === "slow" || outcome === "unanswered" && tookMs >= workMs) {
          usualMs = pace.workMs = Math.min(WORK_MS.longest, workMs * 2);
        }
        if (outcome === "slow" && startedDraining === draining) pace.atOnce = Math.ceil(calls.length / 2);
        const pause = locked || outcome === "locked" || outcome === "slow" || outcome === "unanswered"
          ? Math.max(RETRY_MS, patience(pace, LOCK_MS)) : RETRY_MS;
        pace.until = Date.now() + (draining ? DRAIN_RETRY_MS : pause);
        if (++pace.failures === 3) logger.warn({ unsaved }, "Recording board key calls is slow");
        if (!draining && !locked && outcome !== "locked" && outcome !== "slow") {
          restUntil = Date.now() + Math.min(RETRY_MS, REST * tookMs);
        }
      } else {
        usualMs = Math.min(WORK_MS.longest, Math.max(WORK_MS.first, 3 * tookMs));
        // An expired wait puts a partial batch behind untouched companies without delaying it.
        const until = draining && rows.includes(null) ? Date.now() : 0;
        Object.assign(pace, { failures: 0, until, workMs: usualMs });
        if (tookMs < WORK_MS.first / 2) pace.atOnce = Math.min(BATCH, pace.atOnce * 2);
      }

      // Put unfinished parts before rows we actually tried on their own.
      const failed: Call[] = [];
      calls.forEach((call, index) => {
        if (outcome !== "done") return retry(call, startedAt);
        if (undecided) {
          if (joined[index] === undefined) return retry(call, startedAt, true);
          if (joined[index]) call.row.companyId = call.joining!.companyId;
          call.joining = undefined;
          call.apart = undefined;
          if (call.row.companyId) wait(call);
          else end(call, false);
          return;
        }
        const code = rows[index];
        if (code === "saved") end(call, true);
        else if (code && ROW_REFUSED.test(code)) end(call, false);
        else if (code) failed.push(call);
        else retry(call, startedAt);
      });
      // Only a failure on its own alongside a success singles out this row.
      for (const call of failed) retry(call, startedAt, call.apart || saved);
      if (group === APART + JOINING && joined.includes(undefined)) {
        pace.until = Date.now() + (draining ? DRAIN_RETRY_MS : RETRY_MS);
      }
      if (!waiting.has(group)) paces.delete(group);
    }
    writing = false;
    settle();
  }

  function settle() {
    if (!unsaved && !unfinished.size) drained?.();
  }

  return {
    add(row: LogActivityInput, joining?: CallJoining) {
      unsaved++;
      wait({ id: randomUUID(), row, joining, finish: beginIdleTrackedWork() });
      wake?.();
      void write();
    },

    /** Call the returned function when the call has ended. If the server stops first, the call is recorded then. */
    begin(record: () => void) {
      const ended = () => {
        if (!unfinished.delete(ended)) return;
        record();
        settle();
      };
      unfinished.add(ended);
      return ended;
    },

    /** Call after the last response, right before the database closes. */
    async drain() {
      draining = true;
      stopsAt = Date.now() + DRAIN_MS;
      // A group that was stuck until now comes after the others.
      for (const pace of paces.values()) Object.assign(pace, { failures: 0, until: pace.until && 1, atOnce: BATCH });
      restUntil = 0;
      wake?.();
      const timers = [
        // A handler or an import may be about to save a membership, which decides
        // the company. Give it time, then record what the database knows.
        setTimeout(() => { for (const ended of unfinished) ended(); }, DRAIN_UNFINISHED_MS),
      ];
      await Promise.race([
        new Promise<void>(resolve => { drained = resolve; settle(); }),
        new Promise<void>(resolve => { timers.push(setTimeout(resolve, DRAIN_MS)); }),
      ]);
      for (const timer of timers) clearTimeout(timer);
      closed = true;
      wake?.();
      if (unsaved) logger.warn({ unsaved }, "Stopping before all board key calls were recorded");
    },
  };
}
