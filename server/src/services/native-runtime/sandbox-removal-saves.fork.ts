// Fork: the one question that every removal of a sandbox passes, right before the provider is asked to remove it.
//
// A saved conversation can stand on the store's word alone: the store named the right SHA-256, and nobody has fetched the save.
// While the sandbox is there, that is enough. Before the sandbox goes, every such save of a conversation that ran in it is
// fetched once and opened. If that fails, the sandbox stays. A save that was fetched when it was made has nothing to answer here.
// Reading takes seconds or minutes, and a save that comes in meanwhile can leave a part of the agent's home out. So whether the
// sandbox alone has such a part (home-left-out.fork.ts) is asked last.
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, nativeHarnessBackups, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import { logger } from "../../middleware/logger.js";
import { hasStopOnlyCleanup, prepareOwedWarmSandboxStop } from "../sandbox-stop-and-retain.js";
import { homeLeftOutHeld } from "../home-left-out.fork.js";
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

/**
 * Whether a conversation that worked in this sandbox was given up because its save is gone or damaged (unread-saved-conversation.fork.ts).
 * Then the sandbox has the last copy of it, also when a new conversation went on in there and is saved. A start that only failed to read
 * that save left nothing in a sandbox.
 */
export async function hasLostConversation(db: Pick<Db, "execute">, lease: Pick<Sandbox, "companyId" | "provider" | "providerLeaseId">): Promise<boolean> {
  if (!lease.providerLeaseId) return false;
  const unread = (run: string) => sql`(select end_of.failure_detail->>'savedConversationUnread' from ${nativeRunFinalizations} end_of
    where end_of.company_id = ${lease.companyId} and end_of.run_id = ${sql.raw(run)}.id)`;
  return (await db.execute(sql`select 1 from ${environmentLeases} had join ${heartbeatRuns} worked on worked.company_id = had.company_id and worked.id = had.heartbeat_run_id
    join ${heartbeatRuns} given_up on given_up.company_id = had.company_id and given_up.native_session_id = worked.native_session_id
    where had.company_id = ${lease.companyId} and had.provider_lease_id = ${lease.providerLeaseId} and had.provider is not distinct from ${lease.provider}
      and ${unread("worked")} is null and ${unread("given_up")} = 'lost' limit 1`)).length > 0;
}

/** On the lease of a sandbox that a removal left there for this reason. Only for whoever lists what is kept: no decision reads it. */
export const LAST_COPY_OF_LOST_CONVERSATION_KEY = "lastCopyOfLostConversation";

/** Such a sandbox is only stopped. That stop is owed and tried again like any other; once it is confirmed, nothing asks for the sandbox any more. */
async function stopInstead(db: Db, lease: Sandbox, removal: string): Promise<void> {
  const [row] = await db.update(environmentLeases).set({ metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [LAST_COPY_OF_LOST_CONVERSATION_KEY]: true })}::jsonb` })
    .where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId))).returning();
  const stopping = row && await prepareOwedWarmSandboxStop(db, row, { claimAttemptId: lease.metadata?.pendingCleanupAttemptId });
  logger.warn({ leaseId: lease.id, providerLeaseId: lease.providerLeaseId, runId: lease.heartbeatRunId, companyId: lease.companyId, removal, stopping: Boolean(stopping) },
    "a sandbox is kept: it has the last copy of a conversation whose save is gone");
}

/** This removal had put off a stop that the sandbox owes. Refused, it hands the sandbox back to that stop. */
async function returnToStop(db: Db, lease: Sandbox): Promise<void> {
  if (!hasStopOnlyCleanup(lease)) return;
  const [row] = await db.select().from(environmentLeases).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId)));
  if (row) await prepareOwedWarmSandboxStop(db, row, { claimAttemptId: lease.metadata?.pendingCleanupAttemptId });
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
 * `go`: nothing in the sandbox is the only copy that was ever opened. `keep`: it has the last copy of a lost conversation, or a save
 * could not be fetched or opened; the log names it.
 * `changed`: while a save was read, which takes seconds or minutes, the lease changed hands. The caller's decision is no longer true.
 * `home`: every save opens, and one of them left folders out that only this sandbox has: it is to be stopped (keepSandboxForHomeLeftOut).
 */
export async function savesOpenedBeforeRemoval(db: Db, lease: Sandbox, removal: string, /** Somebody gave the sandbox up, or it is gone. */ givenUp = false): Promise<"go" | "keep" | "changed" | "home"> {
  let saves: Awaited<ReturnType<typeof unopenedSavesOfSandbox>> = [];
  try {
    if (!givenUp && await hasLostConversation(db, lease)) {
      await stopInstead(db, lease, removal);
      return "keep";
    }
    for (let round = 0; ; round += 1) {
      // First also those that were opened before: one short question shows that the store still holds that version.
      saves = await unopenedSavesOfSandbox(db, lease, round === 0);
      if (!saves.length) return round > 0 && !await unchanged(db, lease) ? "changed" : await homeLeftOutHeld(db, lease) ? "home" : "go";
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
    await returnToStop(db, lease);
    return "keep";
  }
}

/** For a caller that has no other answer than an error. */
export async function requireSavesOpenedBeforeRemoval(db: Db, lease: Sandbox, removal: string): Promise<void> {
  const answer = await savesOpenedBeforeRemoval(db, lease, removal);
  // The cleanup comes back to this lease, and stops the sandbox.
  if (answer === "home") throw new Error("Folders of the agent's home are only in this sandbox; it is stopped, not destroyed.");
  if (answer !== "go") throw new Error(answer === "keep" ? "A saved conversation of this sandbox could not be opened. The sandbox is kept."
    : "The sandbox changed hands while its saved conversation was read. It is not removed now.");
}
