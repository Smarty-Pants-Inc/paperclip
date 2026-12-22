import { and, count, eq, isNotNull, isNull, ne, or, sql } from "drizzle-orm";
import { agentTaskSessions, controllerInstances, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS } from "@paperclipai/adapter-utils";
import { publishDatabaseWorkSettled } from "@paperclipai/db/work-signals";
import { currentControllerBootId } from "../controller-process-identity.js";
import { crossProcessWorkEnabled } from "../cross-process-work.js";
import { processMayOwnRuns } from "../server-process-role.js";
import { DELIVERY_QUEUES } from "../delivery-work-notifications.js";
import { deriveTaskKey } from "./run-preparation.js";
import { memberOwnAgentSql, readReservedRunIds } from "./run-slot-admission.js";
import { shouldResetTaskSessionForWake } from "./run-state.js";
import { logger } from "../../middleware/logger.js";

// The prior run can publish success before its workspace and lease settle. Its executor retries this
// agent's queue after cleanup; let that pass claim the follow-up without waiting on an owner hand-over.
export const WARM_RUN_DISPATCH_AFFINITY_MS = 12_000;
const FULL_OWNER_GRACE_MS = 5_000;
const MAX_PENDING_DISPATCH_SCOPES = 4_096;

type DispatchScope = { id: string; companyId: string; agentId: string };
type Run = typeof heartbeatRuns.$inferSelect;

function maxOwnedRunningRuns(): number | null {
  const raw = process.env.PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS;
  if (raw === undefined) return null;
  const max = Number(raw);
  if (!/^[1-9]\d*$/.test(raw) || !Number.isSafeInteger(max) || max > 2_147_483_647) {
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS must be a positive integer or be left unset");
  }
  // A run refused for capacity waits for the queued-run dispatch worker, which only the scheduler registers.
  if (process.env.HEARTBEAT_SCHEDULER_ENABLED === "false" && processMayOwnRuns())
    throw new Error("PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS requires the heartbeat scheduler; enable it or unset the limit.");
  return max;
}

const START_RAMP_ENV = "PAPERCLIP_SERVER_START_RAMP";
let startRampWarningLogged = false;

// Fork: optional start ramp for a fresh controller's owned-run claims,
// '<start>/<step>/<everySeconds>'; unset keeps the owned cap as the only limit.
function startRamp(): { start: number; step: number; everyMs: number } | null {
  const raw = process.env[START_RAMP_ENV];
  if (raw === undefined) return null;
  const match = /^([0-9]+)\/([1-9]\d*)\/([1-9]\d*)$/.exec(raw);
  const start = match ? Number(match[1]) : NaN, step = match ? Number(match[2]) : NaN, everySeconds = match ? Number(match[3]) : NaN;
  if (!match || !Number.isSafeInteger(start) || !Number.isSafeInteger(step) || !Number.isSafeInteger(everySeconds)
      || step > 2_147_483_647 || everySeconds > 2_147_483_647) {
    // Fork: an invalid setting never stops service construction; warn once with
    // the setting's name only and run with the ramp off.
    if (!startRampWarningLogged) {
      startRampWarningLogged = true;
      logger.warn(`${START_RAMP_ENV} is invalid; starting with the ramp off`);
    }
    return null;
  }
  return { start, step, everyMs: everySeconds * 1_000 };
}

const dispatchers = new WeakMap<Db, ReturnType<typeof createProcessRunDispatch>>();

export function processRunDispatch(db: Db) {
  if (!crossProcessWorkEnabled()) return undefined;
  let dispatcher = dispatchers.get(db);
  if (!dispatcher) {
    dispatcher = createProcessRunDispatch(db);
    dispatchers.set(db, dispatcher);
  }
  return dispatcher;
}

function createProcessRunDispatch(db: Db) {
  const cap = maxOwnedRunningRuns();
  // Fork: parse the ramp even without an owned cap so an invalid setting warns once.
  const configuredRamp = startRamp();
  // Fork: the start ramp shapes the owned cap; no owned cap means nothing to ramp.
  const ramp = cap === null ? null : configuredRamp;
  // Fork: secondsSinceBoot counts from this controller dispatcher's boot.
  const bootAt = Date.now();
  const bootId = currentControllerBootId();
  const capacityRefusals = new Set<string>();
  // Fork: ramp refusals stay pending across settlements because a finished run
  // does not free a start in the current step.
  const rampRefusals = new Set<string>();
  let rampOverflow = false;
  const memberOwnDeadlines = new Map<string, number>();
  const affinityDeadlines = new Map<string, { at: number; hint: string }>();
  const deadlineListeners = new Set<() => void>();
  let claims: Promise<unknown> = Promise.resolve();
  let settlements = 0;
  let capacityOverflow = false;
  let rampTimer: ReturnType<typeof setTimeout> | undefined;
  // Fork: count starts since boot, not running rows, so a run that finishes
  // early cannot free another start in the same step.
  let startsSinceBoot = 0;

  function wakeScope(hint: string) {
    publishDatabaseWorkSettled(db, DELIVERY_QUEUES.queuedRunDispatch, hint);
  }

  function rampStep(now = Date.now()) {
    return Math.max(0, Math.floor((now - bootAt) / ramp!.everyMs));
  }

  function rampEffectiveLimit(step = rampStep()) {
    return Math.min(cap!, ramp!.start + ramp!.step * step);
  }

  // Fork: while the ramp is below the cap, all owned runs (a member's own
  // agent's included) count toward the ramp. Once it reaches the cap, the
  // ordinary cap applies with its member-own exclusion, as before.
  function rampBinding(now = Date.now()) {
    return ramp !== null && rampEffectiveLimit(rampStep(now)) < cap!;
  }

  function rampStepEndsAt(now = Date.now()) {
    return bootAt + (rampStep(now) + 1) * ramp!.everyMs;
  }

  function addRampRefusal(hint: string) {
    if (rampRefusals.has(hint)) return;
    if (rampRefusals.size < MAX_PENDING_DISPATCH_SCOPES) rampRefusals.add(hint);
    else rampOverflow = true;
  }

  function armRampWake(now = Date.now()) {
    if (!rampBinding(now) || (rampRefusals.size === 0 && !rampOverflow) || rampTimer !== undefined) return;
    const at = rampStepEndsAt(now);
    rampTimer = setTimeout(() => {
      rampTimer = undefined;
      const scopes = rampOverflow ? ["*"] : [...rampRefusals];
      rampOverflow = false;
      rampRefusals.clear();
      for (const hint of scopes) wakeScope(hint);
    }, Math.max(0, at - now));
    rampTimer.unref?.();
  }

  async function atCapacity(limit: number, controllerBootId = bootId) {
    const [row] = await db.select({ owned: count() }).from(heartbeatRuns)
      .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
        eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(heartbeatRuns.runtimeMode, "native")))
      // A member's own agent's runs do not count toward the limit (memberOwnAgentSql).
      .where(and(sql`${heartbeatRuns.status} = 'running'`,
        sql`not ${memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId)}`, or(
        and(eq(heartbeatRuns.runtimeMode, "legacy"), eq(heartbeatRuns.controllerBootId, controllerBootId)),
        and(eq(heartbeatRuns.runtimeMode, "native"), sql`coalesce(${nativeRunFinalizations.controllerBootId},
          ${heartbeatRuns.controllerProcess}->>'bootId') = ${controllerBootId}`),
      )));
    return row.owned >= limit;
  }

  return {
    /** True when PAPERCLIP_SERVER_MAX_OWNED_RUNNING_RUNS limits this process's running runs. */
    capped: cap !== null,
    async claim<T>(scope: DispatchScope, canClaim: () => boolean, attempt: () => Promise<T>) {
      if (cap === null) return { full: false as const, result: canClaim() ? await attempt() : null };
      const reserved = (await readReservedRunIds(db, [scope.id])).has(scope.id);
      const memberOwnKey = `${scope.companyId}:${scope.id}`; // Fork: the deadline below belongs to one run of one company.
      // Fork: a member-own-agent run rides the active start ramp too; other
      // reserved runs still pass, and a member-own run passes the cap once the
      // ramp has reached it.
      const memberOwn = reserved && ramp !== null && rampBinding()
        && (await db.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
          .where(and(eq(heartbeatRuns.id, scope.id), memberOwnAgentSql(heartbeatRuns.companyId, heartbeatRuns.agentId))).limit(1)).length > 0;
      // A reserved run (reservedRunSql) passes whether or not there is room, so it does not wait behind other claims.
      if (reserved && !memberOwn) {
        memberOwnDeadlines.delete(memberOwnKey);
        const result = canClaim() ? await attempt() : null;
        // Fork: every start since boot counts, including a reserved run that passes.
        if (ramp !== null && result !== null && result !== undefined) startsSinceBoot++;
        return { full: false as const, result };
      }
      const next = claims.then(async () => {
        if (!canClaim()) return { full: false as const, result: null };
        const hint = JSON.stringify({ companyId: scope.companyId, agentId: scope.agentId });
        const now = Date.now();
        const binding = rampBinding(now);
        if (memberOwn) {
          if (!binding) {
            // Fork: once the ramp reaches the owned cap, member-own runs pass as reserved.
            memberOwnDeadlines.delete(memberOwnKey);
            const result = canClaim() ? await attempt() : null;
            if (result !== null && result !== undefined) startsSinceBoot++;
            return { full: false as const, result };
          }
          const deadline = memberOwnDeadlines.get(memberOwnKey);
          if (deadline !== undefined && now >= deadline) {
            // Fork: a member-own run the ramp refused is admitted at its next
            // step deadline whatever the start count.
            const result = canClaim() ? await attempt() : null;
            if (result !== null && result !== undefined) {
              memberOwnDeadlines.delete(memberOwnKey);
              startsSinceBoot++;
            }
            return { full: false as const, result };
          }
          if (deadline !== undefined) {
            addRampRefusal(hint);
            armRampWake(now);
            return { full: true as const, result: null };
          }
        }
        const generation = settlements;
        const step = binding ? rampStep(now) : null;
        // Fork: the ramp bounds starts since boot against start + step*k, not
        // running rows, so a run that finishes early cannot free another start
        // in the same step.
        const rampFull = binding && startsSinceBoot >= rampEffectiveLimit(step!);
        // Fork: the ramp never widens the owned cap. Runs this boot took over fill it without a start of
        // their own; a member-own run passes the cap, as it does without a ramp.
        if (rampFull || (!memberOwn && await atCapacity(cap))) {
          if (settlements !== generation) wakeScope(hint);
          else if (rampFull) {
            // Fork: a step that passes while this check is in flight must wake
            // now, not wait for the next step.
            if (rampStep() > step!) wakeScope(hint);
            else {
              if (memberOwn) {
                // Fork: a member-own run the ramp refuses gets the next step
                // boundary as its deadline.
                memberOwnDeadlines.set(memberOwnKey, rampStepEndsAt(now));
              }
              addRampRefusal(hint);
              armRampWake(now);
            }
          } else if (capacityRefusals.size < MAX_PENDING_DISPATCH_SCOPES) capacityRefusals.add(hint);
          else if (!capacityRefusals.has(hint)) capacityOverflow = true;
          return { full: true as const, result: null };
        }
        capacityRefusals.delete(hint);
        const result = canClaim() ? await attempt() : null;
        if (result !== null && result !== undefined) {
          startsSinceBoot++;
          memberOwnDeadlines.delete(memberOwnKey);
        }
        return { full: false as const, result };
      });
      claims = next.then(() => undefined, () => undefined);
      return next;
    },
    settled() {
      if (cap === null) return;
      settlements++;
      const scopes = capacityOverflow ? ["*"] : [...capacityRefusals];
      capacityOverflow = false;
      capacityRefusals.clear();
      for (const hint of scopes) wakeScope(hint);
    },
    async deferToWarmOwner(run: Run, adapterType: string) {
      if (deadlineListeners.size === 0 || run.startedAt ||
        shouldResetTaskSessionForWake(run.contextSnapshot)) return false;
      const taskKey = deriveTaskKey(run.contextSnapshot, null);
      if (!taskKey) return false;
      const [prior] = await db.select({ finishedAt: heartbeatRuns.finishedAt, owner: controllerInstances.bootId,
        dispatchUntil: controllerInstances.dispatchLeaseExpiresAt,
        idleMs: sql<unknown>`${heartbeatRuns.runnerProfileJson} #> '{nativeExecutionInput,session,lifecyclePolicy,idleTimeoutMs}'` })
        .from(agentTaskSessions)
        .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, agentTaskSessions.lastRunId),
          eq(heartbeatRuns.companyId, run.companyId), eq(heartbeatRuns.agentId, run.agentId)))
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, run.companyId)))
        .innerJoin(controllerInstances, eq(controllerInstances.bootId, nativeRunFinalizations.controllerBootId))
        .where(and(eq(agentTaskSessions.companyId, run.companyId), eq(agentTaskSessions.agentId, run.agentId),
          eq(agentTaskSessions.adapterType, adapterType), eq(agentTaskSessions.taskKey, taskKey),
          ne(heartbeatRuns.id, run.id), eq(heartbeatRuns.runtimeMode, "native"), isNotNull(heartbeatRuns.finishedAt),
          sql`${heartbeatRuns.nativeSessionId}::text = ${agentTaskSessions.sessionParamsJson}->>'sessionId'`,
          sql`${heartbeatRuns.runnerProfileJson} #>> '{nativeExecutionInput,session,lifecyclePolicy,mode}' = 'warm'`,
          sql`${nativeRunFinalizations.failureDetail} #>> '{warmSessionClosed,controllerBootId}' is distinct from ${controllerInstances.bootId}`,
          ne(controllerInstances.bootId, bootId), isNotNull(controllerInstances.dispatchingAt),
          sql`${controllerInstances.dispatchLeaseExpiresAt} > clock_timestamp()`,
          isNull(controllerInstances.stoppedAt), isNull(controllerInstances.fencedAt), isNull(controllerInstances.fencedByEpoch)))
        .limit(1);
      if (!prior?.finishedAt || !prior.dispatchUntil) return false;
      const finished = prior.finishedAt.getTime();
      const since = Math.max(run.createdAt.getTime(), finished);
      let at = Math.min(since + WARM_RUN_DISPATCH_AFFINITY_MS,
        finished + (typeof prior.idleMs === "number" ? prior.idleMs : PAPERCLIP_RUNNER_IDLE_TIMEOUT_MAX_MS),
        prior.dispatchUntil.getTime());
      if (at <= Date.now()) return false;
      // Peers share the configured owned-run limit. This is a placement hint only: the owner still checks
      // its own slots when it claims. A member's agent or personal chat can claim even on a full peer.
      if (cap !== null && await atCapacity(cap, prior.owner) && !(await readReservedRunIds(db, [run.id])).has(run.id)) {
        // A different run can fill the freed slot before environment release. Preserve the original grace:
        // the peer cannot see the owner's in-process settling guard.
        at = Math.min(at, since + FULL_OWNER_GRACE_MS);
      }
      if (deadlineListeners.size === 0 || at <= Date.now()) return false;
      if ((affinityDeadlines.get(run.id)?.at ?? Infinity) > at) {
        affinityDeadlines.set(run.id, { at, hint: JSON.stringify({ companyId: run.companyId, runId: run.id }) });
        for (const listener of deadlineListeners) listener();
      }
      return true;
    },
    subscribeAffinityDeadlines(listener: () => void) {
      deadlineListeners.add(listener);
      return () => {
        deadlineListeners.delete(listener);
        if (deadlineListeners.size === 0) affinityDeadlines.clear();
      };
    },
    takeDueAffinityHints() {
      const now = Date.now();
      const hints: string[] = [];
      for (const [runId, { at, hint }] of affinityDeadlines) {
        if (at > now) continue;
        affinityDeadlines.delete(runId);
        hints.push(hint);
      }
      return hints;
    },
    nextAffinityAt() {
      let next = Infinity;
      for (const { at } of affinityDeadlines.values()) next = Math.min(at, next);
      return Number.isFinite(next) ? next : null;
    },
  };
}
