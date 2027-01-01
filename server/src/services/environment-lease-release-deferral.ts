import { personStoppedStart } from "./native-runtime/stopped-start.fork.js";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import { DELIVERY_QUEUES, notifyDeliveryWork } from "./delivery-work-notifications.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { wakeStoppingAgentLifecycleInTransaction } from "../modules/agent-lifecycle/index.js";
import type { ProviderResourceDisposition } from "./environment-runtime.js";
import { executionStartedEventPredicate } from "./pre-dispatch-execution-evidence.js";

export const LEASE_RELEASE_DEFERRAL_KEY = "releaseDeferral";
const LEASE_RELEASE_RETRY_BASE_MS = 30_000;
const LEASE_RELEASE_RETRY_MAX_MS = 15 * 60_000;
export const LEASE_RELEASE_FAST_ATTEMPTS = 6;
export const LEASE_RELEASE_SLOW_RETRY_MS = 60 * 60_000;
/** Fork: the `retryAt` by which one server makes another one's release due: past on every server's clock. */
export const LEASE_RELEASE_DUE_NOW = new Date(0).toISOString();

export type LeaseReleaseDeferral = {
  reason: string;
  attempts: number;
  retryAt: string;
  failingSince: string;
  triggers?: string[];
  attemptedByBootIds?: string[];
  providerResourceDisposition: ProviderResourceDisposition | null;
};

const LEASE_RELEASE_TRIGGER_LIMIT = 20;

const LEASE_RELEASE_BOOT_LIMIT = 10;

export function leaseReleaseAttemptedByThisBoot(deferral: LeaseReleaseDeferral | null) {
  return Boolean(deferral?.attemptedByBootIds?.includes(currentControllerBootId()));
}

export function leaseReleaseRetryDueAt(deferral: LeaseReleaseDeferral, now = Date.now()) {
  if (!leaseReleaseAttemptedByThisBoot(deferral)) return now;
  const retryAt = Date.parse(deferral.retryAt);
  return Number.isFinite(retryAt) ? retryAt : now;
}

export function nextLeaseReleaseBootIds(previous: LeaseReleaseDeferral | null) {
  const current = currentControllerBootId();
  const bootIds = (previous?.attemptedByBootIds ?? []).filter(bootId => bootId !== current);
  return [...bootIds, current].slice(-LEASE_RELEASE_BOOT_LIMIT);
}

export function nextLeaseReleaseRetryAt(previous: LeaseReleaseDeferral | null, attempts: number, now = Date.now()) {
  const scheduled = now + leaseReleaseRetryDelayMs(attempts);
  const saved = previous ? Date.parse(previous.retryAt) : Number.NaN;
  return new Date(Number.isFinite(saved) && saved > scheduled ? saved : scheduled).toISOString();
}

export function nextLeaseReleaseTriggers(previous: LeaseReleaseDeferral | null, trigger: string | undefined) {
  const triggers = [...(previous?.triggers ?? [])];
  if (trigger && !triggers.includes(trigger)) triggers.push(trigger);
  return triggers.slice(-LEASE_RELEASE_TRIGGER_LIMIT);
}

export function readLeaseReleaseDeferral(metadata: Record<string, unknown> | null | undefined): LeaseReleaseDeferral | null {
  const value = metadata?.[LEASE_RELEASE_DEFERRAL_KEY];
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const deferral = value as Record<string, unknown>;
  if (typeof deferral.reason !== "string" || typeof deferral.retryAt !== "string" || typeof deferral.attempts !== "number") return null;
  return deferral as LeaseReleaseDeferral;
}

export function leaseReleaseRetryDelayMs(attempts: number) {
  if (attempts > LEASE_RELEASE_FAST_ATTEMPTS) return LEASE_RELEASE_SLOW_RETRY_MS;
  return Math.min(LEASE_RELEASE_RETRY_MAX_MS, LEASE_RELEASE_RETRY_BASE_MS * 2 ** Math.max(0, attempts - 1));
}

export function wakeStoppingAgentLifecycle(tx: Db, agentId: string) {
  return wakeStoppingAgentLifecycleInTransaction(tx, agentId, () => notifyDeliveryWork(tx, DELIVERY_QUEUES.agentLifecycle));
}

export async function settleUnchangedNativeWorkspace(db: Db, runId: string, companyId: string): Promise<boolean> {
  const settled = await db.update(heartbeatRuns).set({
    runnerProfileJson: sql`(${heartbeatRuns.runnerProfileJson} - 'nativeWorkspaceSync')
      || jsonb_build_object('nativeWorkspaceSyncReleasedUnchanged', ${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync')`,
  }).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "cancelled"),
    sql`${heartbeatRuns.runnerProfileJson}->'nativeWorkspaceSync'->>'state' = 'prepared'`,
    sql`coalesce(${heartbeatRuns.runnerProfileJson}->'remoteWorkspace', 'null'::jsonb) = 'null'::jsonb`,
    sql`not exists (select 1 from ${environmentLeases} where ${environmentLeases.companyId} = ${companyId}
      and ${environmentLeases.heartbeatRunId} = ${runId} and (${environmentLeases.status} in ('active', 'pending_cleanup', 'retained')
        or coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? 'sandboxStopAndRetainReceipt'))`))
    .returning({ id: heartbeatRuns.id });
  return settled.length > 0;
}

/** Fork: this run left nothing of a conversation in its sandbox: it launched no Runner, or a person's Stop ended its start before there was
 * a session and its Runner put its state in order. Then the runs before it decide whether the sandbox still holds an unsaved turn. */
export async function runLeftNoTurnInSandbox(db: Db, runId: string, companyId: string): Promise<boolean> {
  if (await nativeRunNeverLaunchedRunner(db, runId, companyId)) return true;
  const [run] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, status: heartbeatRuns.status, nativeIssueId: heartbeatRuns.nativeIssueId,
    resultJson: heartbeatRuns.resultJson }).from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  return run !== undefined && personStoppedStart(run) && run.resultJson?.providerStartEndedByStop === true;
}

export async function nativeRunNeverLaunchedRunner(db: Db, runId: string, companyId: string): Promise<boolean> {
  const [run] = await db.select({ processPid: heartbeatRuns.processPid, processGroupId: heartbeatRuns.processGroupId })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.id, runId), eq(heartbeatRuns.companyId, companyId)));
  if (!run || run.processPid || run.processGroupId) return false;
  const [started] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId), executionStartedEventPredicate(),
  )).limit(1);
  return !started;
}
