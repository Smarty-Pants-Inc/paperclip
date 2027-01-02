// Fork: a way out for a sandbox whose provider key was removed from Paperclip.
//
// The cleanup of such a sandbox can never sign in again, and until it has ended the environment refuses every change of
// its settings. When an instance admin saves another key in the environment, the provider is asked for each of these
// sandboxes with that key. Only a key that opens this very sandbox takes the removed one's place on the lease. From
// there on it is an ordinary cleanup: the provider stops the sandbox and its receipt closes the lease.
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { companySecrets, environmentLeases, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import type { PluginEnvironmentLeaseObservation } from "@paperclipai/plugin-sdk";
import { logActivityAfterCommit } from "./activity-log.js";
import { pendingCleanupMetadataObjectSql } from "./environment-cleanup-state.js";
import { writeEnvironmentCleanup } from "./environment-cleanup-notifications.js";
import { resolveSandboxProviderSecretRefPaths } from "./environment-config.js";
import { isUuidSecretRef, parseSecretRefBindingObject, readConfigValueAtPath, writeConfigValueAtPath } from "./json-schema-secret-refs.js";

/** On a lease: the keys its cleanup signs in with, in place of removed ones. What the lease recorded stays as it was. */
export const REPLACED_CLEANUP_KEY = "pendingCleanupReplacedKey";

type CleanupLease = Pick<EnvironmentLease, "provider" | "metadata">;

function replacedKeys(lease: Pick<EnvironmentLease, "metadata">): Record<string, string> {
  const keys = (lease.metadata?.[REPLACED_CLEANUP_KEY] as { keys?: unknown } | null | undefined)?.keys;
  return keys && typeof keys === "object" ? keys as Record<string, string> : {};
}

export function cleanupKeyReplaced(lease: Pick<EnvironmentLease, "metadata">): boolean {
  return Object.keys(replacedKeys(lease)).length > 0;
}

/** The recorded settings of a sandbox, with the keys that its cleanup signs in with now. */
export function withReplacedCleanupKeys<T extends Record<string, unknown>>(lease: Pick<EnvironmentLease, "metadata">, config: T): T {
  return Object.entries(replacedKeys(lease)).reduce((current, [path, key]) => writeConfigValueAtPath(current, path, key) as T, config);
}

const secretIdAt = (config: Record<string, unknown>, path: string): string | null => {
  const raw = readConfigValueAtPath(config, path);
  const id = parseSecretRefBindingObject(raw)?.secretId ?? (typeof raw === "string" ? raw.trim() : "");
  return isUuidSecretRef(id) ? id : null;
};

/** The places in a sandbox's settings that name a key which is no longer saved. A disabled key is not removed. */
export async function removedCleanupKeyPaths(db: Db, lease: CleanupLease): Promise<string[]> {
  if (!lease.provider || !lease.metadata) return [];
  const config = withReplacedCleanupKeys(lease, lease.metadata);
  const named = [...await resolveSandboxProviderSecretRefPaths(db, lease.provider)]
    .flatMap(path => { const id = secretIdAt(config, path); return id ? [{ path, id }] : []; });
  if (!named.length) return [];
  const saved = new Set((await db.select({ id: companySecrets.id }).from(companySecrets)
    .where(and(inArray(companySecrets.id, named.map(ref => ref.id)), ne(companySecrets.status, "deleted")))).map(row => row.id));
  return named.filter(ref => !saved.has(ref.id)).map(ref => ref.path);
}

/** A provider that finds the sandbox has proven the key. One that doesn't has proven nothing by itself: another account's
 * key finds nothing either. So "gone" counts only if the provider says that it checked the account. */
function opensThisSandbox(lease: EnvironmentLease, seen: PluginEnvironmentLeaseObservation | undefined): boolean {
  if (!seen || seen.providerLeaseId !== lease.providerLeaseId) return false;
  return seen.state === "active" || seen.state === "stopped" || (seen.state === "destroyed" && seen.accountVerified === true);
}

export interface RemovedKeyCleanup {
  /** Sandboxes whose recorded key is gone and that the new key did not open. */
  locked: number;
  /** Sandboxes that the new key opened just now. */
  opened: number;
}

/** A provider that doesn't answer may not hold up the save for longer. The next save looks at the rest. */
const LOOK_FOR_MS = 45_000;

/** Look at every sandbox of this environment that waits for a removed key, with the keys of the settings to be saved. */
export async function openRemovedKeyCleanups(db: Db, input: {
  leases: EnvironmentLease[];
  config: Record<string, unknown>;
  actorId: string;
  inspect: (lease: EnvironmentLease) => Promise<PluginEnvironmentLeaseObservation | undefined>;
}): Promise<RemovedKeyCleanup> {
  const result: RemovedKeyCleanup = { locked: 0, opened: 0 };
  const until = Date.now() + LOOK_FOR_MS;
  // One after another: a provider add-on answers only a few looks at the same time.
  for (const lease of input.leases) {
    if (Date.now() >= until) break;
    const paths = await removedCleanupKeyPaths(db, lease);
    if (!paths.length) continue;
    const keys = { ...replacedKeys(lease), ...Object.fromEntries(paths.map(path => [path, secretIdAt(input.config, path)])) };
    const mark = { at: new Date().toISOString(), by: input.actorId, keys };
    const tried = { ...lease, metadata: { ...lease.metadata, [REPLACED_CLEANUP_KEY]: mark } };
    if (input.config.provider !== lease.provider || Object.values(keys).includes(null) || (await removedCleanupKeyPaths(db, tried)).length) {
      result.locked += 1;
      continue;
    }
    // An error can carry the key. That it isn't proven is all that counts.
    const seen = await input.inspect(tried).catch(() => undefined);
    if (!opensThisSandbox(lease, seen)) { result.locked += 1; continue; }
    const written = await writeEnvironmentCleanup(db, async tx => {
      const rows = await tx.update(environmentLeases).set({
        // The tries with the removed key don't count against this one, and the warning is due again if it fails, too.
        metadata: sql`${pendingCleanupMetadataObjectSql()} || ${JSON.stringify({ [REPLACED_CLEANUP_KEY]: { ...mark, seen: seen!.state },
          pendingCleanupRetryAttempts: 0, pendingCleanupRetryCapWarned: false })}::jsonb`,
        updatedAt: new Date(),
      }).where(and(eq(environmentLeases.id, lease.id), eq(environmentLeases.companyId, lease.companyId),
        eq(environmentLeases.status, "pending_cleanup"), eq(environmentLeases.providerLeaseId, lease.providerLeaseId!),
      )).returning({ id: environmentLeases.id });
      if (rows.length) await logActivityAfterCommit(tx, {
        companyId: lease.companyId, actorType: "user", actorId: input.actorId, runId: lease.heartbeatRunId ?? undefined,
        action: "environment_lease.cleanup_key_replaced", entityType: "environment_lease", entityId: lease.id,
        details: { seen: seen!.state, keys },
      });
      return rows;
    }, { companyId: lease.companyId, leaseId: lease.id });
    // No row: somebody else has ended this cleanup meanwhile.
    if (written.length) result.opened += 1;
  }
  return result;
}
