import { randomUUID } from "node:crypto";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, executionWorkspaces, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type EnvironmentLease } from "@paperclipai/shared";
import type { StorageService } from "../storage/types.js";
import { logger } from "../middleware/logger.js";
import type { EnvironmentRuntimeService } from "./environment-runtime.js";
import { assertEnvironmentCompanyBinding, environmentService } from "./environments.js";
import { RetainedSandboxAbsentError } from "./retained-sandbox-absent-error.js";
import { assertPendingFolderCheck, unpinFolderCheck, type FolderCheck } from "./remote-workspace-folder-check.js";
import { requireRemoteWorkspaceTarget, waitForRemoteWorkspaceDisk, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import {
  confirmSandboxRecoveryRestart, prepareStoppedSandboxForRecovery, prepareUnconfirmedSourceSandboxStop,
  restoreSandboxStopAfterFailedRestart, settleStopOnlyCleanup,
} from "./sandbox-stop-and-retain.js";

type Lease = typeof environmentLeases.$inferSelect;
type Workspace = Pick<typeof executionWorkspaces.$inferSelect, "id" | "companyId" | "metadata" | "sourceIssueId" | "projectId" | "projectWorkspaceId">;
const CHECK_MS = 120_000;
const DAY = 86_400_000;
export const INCOMPLETE_FOLDER = "remote_workspace_folder_incomplete";

// Arm the normal durable stop-only cleanup BEFORE asking the provider to wake
// the box. Even a lost controller leaves an expiring claim, not a running orphan.
async function claimStop(db: Db, lease: EnvironmentLease) {
  const attemptId = randomUUID();
  return db.transaction(async tx => {
    const [fresh] = await tx.select().from(environmentLeases).where(and(
      eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.id, lease.id),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!), eq(environmentLeases.status, lease.status),
      eq(environmentLeases.heartbeatRunId, lease.heartbeatRunId!))).for("update");
    const [busy] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.provider, lease.provider!),
      eq(environmentLeases.providerLeaseId, lease.providerLeaseId!), ne(environmentLeases.id, lease.id),
      inArray(environmentLeases.status, ["active", "retained", "pending_cleanup"]))).limit(1);
    if (!fresh || busy || fresh.metadata?.pendingCleanupInFlight === true || fresh.metadata?.remoteCwd !== lease.metadata?.remoteCwd)
      throw new Error("remote_workspace_folder_source_busy");
    const pending = await prepareStoppedSandboxForRecovery(tx as unknown as Db, fresh)
      ?? await prepareUnconfirmedSourceSandboxStop(tx as unknown as Db, fresh);
    if (!pending) throw new Error("remote_workspace_folder_stop_not_armed");
    const [claimed] = await tx.update(environmentLeases).set({ metadata: sql`(${environmentLeases.metadata} - 'pendingCleanupController')
      || ${JSON.stringify({ pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true,
        pendingCleanupLeaseExpiresAtMs: Date.now() + 5 * 60_000 })}::jsonb` })
      .where(eq(environmentLeases.id, fresh.id)).returning();
    return { lease: claimed!, attemptId };
  });
}

async function stopAgain(db: Db, runtime: EnvironmentRuntimeService, claim: Awaited<ReturnType<typeof claimStop>>) {
  const { lease, attemptId } = claim;
  const receipt = await runtime.retryPendingSandboxTeardown({ environment: null, lease: lease as EnvironmentLease })
    .catch(error => {
      logger.warn({ leaseId: lease.id, errorKind: error instanceof Error ? error.name : "unknown" },
        "The stop-only worker will retry stopping the folder source");
      return undefined;
    });
  await settleStopOnlyCleanup(db, lease, { attemptId, receipt });
}

/** Count files, not Git's changing object layout. A partially returned disk
 * is not a deliberate deletion. Never publish it over the good snapshot. */
export function assertCompleteFolder(before: Array<{ path: string; type: string }>, after: typeof before) {
  const files = (entries: typeof before) => entries.filter(entry => entry.type !== "directory"
    && (!/(^|\/)\.git\//u.test(entry.path) || /(^|\/)\.git\/HEAD$/u.test(entry.path))).map(entry => entry.path);
  const saved = files(before), found = new Set(files(after));
  const missing = saved.filter(path => !found.has(path)).length;
  if (missing > 10 || (missing > 0 && missing * 2 >= saved.length)) throw new Error(INCOMPLETE_FOLDER);
}

type Source = { target: RemoteWorkspaceTarget; lease: EnvironmentLease };
type CheckInput = {
  db: Db; workspace: Workspace; runId: string; storage?: StorageService; owed: FolderCheck;
  runtime?: EnvironmentRuntimeService; source: () => Promise<Source>; assertOwned?: () => Promise<void>;
  /** A cleanup owner already has the stop armed and stops the disk itself. */
  beforeStop?: boolean;
};

/** A cross-disk check has a fixed budget. The abort signal is checked again
 * under publication locks, including when a provider answers after timeout. */
export async function captureRetainedFolder(input: CheckInput) {
  const { db, runtime, owed, workspace } = input;
  const signal = AbortSignal.timeout(CHECK_MS);
  const assertOwned = async () => {
    signal.throwIfAborted();
    await input.assertOwned?.();
    signal.throwIfAborted();
  };
  let stop: Promise<void> | undefined;
  const check = async () => {
    const { lease, target } = await input.source();
    await assertOwned();
    const environment = runtime && lease.environmentId ? await environmentService(db).getById(lease.environmentId) : null;
    if (runtime && !environment) throw new Error("remote_workspace_folder_environment_missing");
    if (environment) await assertEnvironmentCompanyBinding(db, environment.id, workspace.companyId);
    const inspect = async () => {
      if (!runtime || !environment || target.transport !== "sandbox") return;
      const seen = await runtime.inspectRunLeaseAllocation({ environment, lease }).catch(() => undefined);
      if (seen?.providerLeaseId === lease.providerLeaseId && seen?.state === "destroyed") throw new RetainedSandboxAbsentError();
      if ((seen as { files?: string } | undefined)?.files === "missing") throw new Error(INCOMPLETE_FOLDER);
    };
    let claim: Awaited<ReturnType<typeof claimStop>> | undefined;
    const stopOnce = () => {
      if (runtime && claim && !stop) {
        stop = stopAgain(db, runtime, claim).catch(() => {
          logger.warn({ leaseId: lease.id }, "Stop receipt pending; the durable stop-only claim remains");
        });
      }
      return stop;
    };
    try {
      if (runtime && environment && target.transport === "sandbox" && !input.beforeStop && lease.status !== "active") {
        await assertOwned();
        claim = await claimStop(db, lease);
        try {
          await assertOwned();
          const opened = await runtime.resumeRunLease({ environment, lease: claim.lease as EnvironmentLease,
            requestedCwd: owed.location.remoteCwd, timeoutMs: 45_000 });
          if (opened?.providerLeaseId !== lease.providerLeaseId || opened?.metadata?.remoteCwd !== owed.location.remoteCwd)
            throw new Error("remote_workspace_folder_resume_mismatch");
        } catch (error) {
          // Only proven absence rules out a late wake. On a lost reply, try
          // to stop the exact allocation and leave the durable retry armed.
          if (error instanceof RetainedSandboxAbsentError
            && await restoreSandboxStopAfterFailedRestart(db, claim.lease, { attemptId: claim.attemptId })) claim = undefined;
          throw error;
        }
        const resumed = await confirmSandboxRecoveryRestart(db, claim.lease, { attemptId: claim.attemptId });
        if (!resumed) throw new Error("remote_workspace_folder_stop_ownership_changed");
        claim.lease = resumed;
        signal.addEventListener("abort", stopOnce, { once: true });
      }
      await assertOwned();
      await inspect();
      if (runtime) await waitForRemoteWorkspaceDisk(target, owed.location.remoteCwd);
      await assertOwned();
      const { saveRemoteWorkspace } = await import("./remote-workspaces.js");
      await saveRemoteWorkspace({ db, workspace, runId: input.runId, lease, target, storage: input.storage,
        handoff: owed, assertOwned, handoffSignal: signal, inspectFolder: inspect });
    } finally {
      signal.removeEventListener("abort", stopOnce);
      await stopOnce();
    }
  };
  try {
    await Promise.race([check(), new Promise<never>((_, reject) => {
      signal.addEventListener("abort", () => reject(signal.reason), { once: true });
    })]);
    return "saved" as const;
  } catch (error) {
    const gone = error instanceof RetainedSandboxAbsentError;
    logger.warn({ workspaceId: workspace.id, leaseId: owed.location.leaseId, gone, timedOut: signal.aborted,
      incomplete: error instanceof Error && error.message === INCOMPLETE_FOLDER },
      "The retained folder could not be captured; keeping the last save");
    if (gone) await unpinFolderCheck(db, owed);
    return gone ? "gone" as const : "unavailable" as const;
  }
}

/** Use the existing stop claim. No new worker, polling loop, or provider proxy. */
export async function checkBeforeFolderStop(db: Db, runtime: EnvironmentRuntimeService, lease: Lease, reopen = false) {
  const owed = lease.metadata?.remoteFolderCheck as FolderCheck | undefined;
  if (!owed || !lease.environmentId || owed.companyId !== lease.companyId || owed.location?.leaseId !== lease.id
    || owed.location.providerLeaseId !== lease.providerLeaseId || owed.location.environmentId !== lease.environmentId
    || owed.runId !== lease.heartbeatRunId || owed.location.remoteCwd !== lease.metadata?.remoteCwd) return;
  // A start can end after it claimed the folder and before it had a box. It
  // wrote nothing, but it is still named as the writer, one epoch further on.
  // Take it out as the next start would, or no save is let through here. Name
  // no run of our own: a writer that is still at work keeps the look away.
  const workspace = await db.transaction(async tx => {
    const [row] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, lease.companyId),
      eq(executionWorkspaces.id, owed.workspaceId))).for("update");
    const current = readRemoteWorkspaceAuthority(row?.metadata);
    if (!row || !current || current.dirty || owed.epoch > current.epoch) return null;
    if (!current.writerRunId) return row;
    const { readRemoteWorkspaceWriterHold } = await import("./remote-workspace-writer-hold.js");
    const hold = await readRemoteWorkspaceWriterHold(tx as unknown as Db, { companyId: lease.companyId, authority: current });
    if (hold.kind !== "free") return null;
    const [freed] = await tx.update(executionWorkspaces).set({ metadata: { ...row.metadata, remoteWorkspace: { ...current, writerRunId: null } } })
      .where(eq(executionWorkspaces.id, row.id)).returning();
    return freed ?? null;
  });
  const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
  if (!workspace || !authority) return;
  assertPendingFolderCheck(workspace, authority, owed);
  await captureRetainedFolder({ db, runtime, workspace, runId: owed.runId, owed, beforeStop: !reopen, source: async () => {
    const environment = await environmentService(db).getById(lease.environmentId!);
    if (!environment) throw new Error("remote_workspace_folder_environment_missing");
    await assertEnvironmentCompanyBinding(db, environment.id, lease.companyId);
    const { resolveEnvironmentExecutionTarget } = await import("./environment-execution-target.js");
    const target = requireRemoteWorkspaceTarget(await resolveEnvironmentExecutionTarget({ db, companyId: lease.companyId,
      adapterType: "paperclip_runner", environment, lease: lease as EnvironmentLease, leaseMetadata: lease.metadata,
      leaseId: lease.id, environmentRuntime: runtime }));
    if (target.remoteCwd !== owed.location.remoteCwd) throw new Error("remote_workspace_folder_binding_changed");
    return { lease: lease as EnvironmentLease, target };
  } });
}

// Reserve the scan window before the first await, even on an empty pass.
// This limits the released-lease scan per server; the lease's atomic daily
// claim below also fences concurrent servers.
const nextFolderScan = new WeakMap<Db, number>();

export async function checkOldRetainedFolders(db: Db, runtime: EnvironmentRuntimeService) {
  const now = Date.now();
  if ((nextFolderScan.get(db) ?? 0) > now) return;
  nextFolderScan.set(db, now + 60 * 60_000);
  const due = and(eq(environmentLeases.status, "released"),
    sql`${environmentLeases.metadata}#>>'{remoteFolderCheck,since}' <= ${new Date(now - 10 * DAY).toISOString()}`,
    sql`coalesce(${environmentLeases.metadata}#>>'{remoteFolderCheck,lastAttempt}', '') <= ${new Date(now - DAY).toISOString()}`);
  const [row] = await db.select({ id: environmentLeases.id, companyId: environmentLeases.companyId })
    .from(environmentLeases).where(due).limit(1);
  if (!row) return;
  const [claimed] = await db.update(environmentLeases).set({
    metadata: sql`jsonb_set(${environmentLeases.metadata}, '{remoteFolderCheck,lastAttempt}', to_jsonb(${new Date(now).toISOString()}::text))`,
  }).where(and(eq(environmentLeases.companyId, row.companyId), eq(environmentLeases.id, row.id), due)).returning();
  if (claimed) await checkBeforeFolderStop(db, runtime, claimed, true);
}
