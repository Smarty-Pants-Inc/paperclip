// Fork: the one question that every removal of a sandbox passes, right before the provider is asked to remove it.
//
// A saved conversation can stand on the store's word alone: the store named the right SHA-256, and nobody has fetched the save.
// While the sandbox is there, that is enough. Before the sandbox goes, every such save of a conversation that ran in it is
// fetched once and opened. If that fails, the sandbox stays. A save that was fetched when it was made has nothing to answer here.
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, nativeHarnessBackups, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../../middleware/logger.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { errorWord } from "./native-harness-backup-store-check.fork.js";
import { fail } from "./native-harness-object.js";

/** Failure reason of a lease whose sandbox stays because of this. The cleanup tries again, and asks again. */
export const SAVED_CONVERSATION_NOT_OPENED = "saved_conversation_not_opened";
/** A save that another server makes meanwhile is read as well, but not for ever. */
const ROUNDS = 5;

type Sandbox = Pick<EnvironmentLease, "id" | "companyId" | "heartbeatRunId" | "provider" | "providerLeaseId" | "status" | "metadata">;

/**
 * The current saves of every conversation that ran in this sandbox, under whichever lease, that nobody has opened yet. First the
 * few leases of the sandbox, once, then the saves: the other way round each save of the company is held against each lease.
 */
export const unopenedSavesOfSandboxQuery = (lease: Pick<Sandbox, "companyId" | "provider" | "providerLeaseId">, alsoOpened = false) => sql`
    with held as materialized (select heartbeat_run_id, metadata->'nativeHarnessBackup'->>'sessionScopeSha256' as scope from ${environmentLeases}
      where company_id = ${lease.companyId} and provider_lease_id = ${lease.providerLeaseId} and provider is not distinct from ${lease.provider})
    select id as "backupId", scope_digest as "scopeDigest", manifest_sha256 as "manifestSha256" from ${nativeHarnessBackups}
    where company_id = ${lease.companyId} and status = 'current' and reference ? 'storeCheck' and (${alsoOpened}::boolean or not reference ? 'fullRead')
      and (run_id in (select heartbeat_run_id from held) or scope_digest in (select scope from held))`;

export async function unopenedSavesOfSandbox(db: Db, lease: Pick<Sandbox, "companyId" | "provider" | "providerLeaseId">, alsoOpened = false) {
  return lease.providerLeaseId ? db.execute<{ backupId: string; scopeDigest: string; manifestSha256: string }>(unopenedSavesOfSandboxQuery(lease, alsoOpened)) : [];
}

/** Whether the lease is still the one that the caller decided about, and nobody else has begun to use its sandbox. */
async function unchanged(db: Db, lease: Sandbox): Promise<boolean> {
  const attempt = lease.metadata?.pendingCleanupAttemptId;
  const [row] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.id, lease.id),
    eq(environmentLeases.companyId, lease.companyId), eq(environmentLeases.status, lease.status),
    sql`${environmentLeases.heartbeatRunId} is not distinct from ${lease.heartbeatRunId}`,
    sql`${environmentLeases.metadata}->>'pendingCleanupAttemptId' is not distinct from ${typeof attempt === "string" ? attempt : null}`,
    sql`not exists (select 1 from ${environmentLeases} other where other.id <> ${lease.id} and other.status = 'active'
      and other.provider = ${lease.provider} and other.provider_lease_id = ${lease.providerLeaseId})`));
  return Boolean(row);
}

/**
 * `go`: nothing in the sandbox is the only copy that was ever opened. `keep`: a save could not be fetched or opened; the log names it.
 * `changed`: while a save was read, which takes seconds or minutes, the lease changed hands. The caller's decision is no longer true.
 */
export async function savesOpenedBeforeRemoval(db: Db, lease: Sandbox, removal: string): Promise<"go" | "keep" | "changed"> {
  let saves: Awaited<ReturnType<typeof unopenedSavesOfSandbox>> = [];
  try {
    for (let round = 0; ; round += 1) {
      // First also those that were opened before: one short question shows that the store still holds that version.
      saves = await unopenedSavesOfSandbox(db, lease, round === 0);
      if (!saves.length) return round === 0 || await unchanged(db, lease) ? "go" : "changed";
      if (round === ROUNDS) fail("saves_keep_changing");
      const storage = durableNativeHarnessStorage();
      if (!storage) fail("durable_storage_required");
      for (const save of saves) await verifyDurableNativeHarnessBackup({ db, storage: storage!, companyId: lease.companyId, ...save,
        beforeRemoval: true, downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS });
    }
  } catch (error) {
    const { message } = (error ?? {}) as { message?: unknown };
    // Only our own words: a store's message can name an address or a key.
    const reason = typeof message === "string" && /^native_harness_storage_[a-z_]+$/.test(message) ? message : errorWord(error);
    logger.error({ leaseId: lease.id, providerLeaseId: lease.providerLeaseId, runId: lease.heartbeatRunId, companyId: lease.companyId,
      backupIds: saves.map(save => save.backupId), removal, reason },
    "native_harness_storage_save_not_opened: a saved conversation could not be fetched and opened, so its sandbox is kept");
    return "keep";
  }
}

/** For a caller that has no other answer than an error. */
export async function requireSavesOpenedBeforeRemoval(db: Db, lease: Sandbox, removal: string): Promise<void> {
  const answer = await savesOpenedBeforeRemoval(db, lease, removal);
  if (answer !== "go") throw new Error(answer === "keep" ? "A saved conversation of this sandbox could not be opened. The sandbox is kept."
    : "The sandbox changed hands while its saved conversation was read. It is not removed now.");
}
