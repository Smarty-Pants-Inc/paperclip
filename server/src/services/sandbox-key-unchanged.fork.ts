// Fork: whether the provider is asked for a sandbox with the very key and settings with which it last gave that sandbox out. Then the key belongs
// to the right account, and the provider's word that the sandbox no longer exists needs no other sandbox beside it (lost-sandbox.fork.ts).
import { and, eq, inArray } from "drizzle-orm";
import { companySecrets, companySecretVersions, environments, type Db } from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import { collectEnvironmentSecretRefs } from "./environment-config.js";

/** A start reads the key before it asks the provider, and writes down the sandbox after the answer. What changed in between counts as changed since. */
const START_TAKES_AT_MOST_MS = 15 * 60_000;

/** False also when this server can't tell: the key is not in the settings, or it is kept in another vault, where it changes without a word. */
export async function sameKeyGaveOutSandbox(db: Db, { environment, lease }: { environment: Environment; lease: EnvironmentLease }): Promise<boolean> {
  const askedAt = lease.acquiredAt.getTime() - START_TAKES_AT_MOST_MS;
  const [settings] = await db.select().from(environments).where(eq(environments.id, environment.id));
  if (!settings || settings.updatedAt.getTime() > askedAt) return false;
  const refs = await collectEnvironmentSecretRefs({ db, environment });
  if (!refs.length) return false;
  const secrets = await db.select().from(companySecrets).where(and(eq(companySecrets.companyId, lease.companyId), inArray(companySecrets.id, refs.map(ref => ref.secretId))));
  const versions = await db.select({ secretId: companySecretVersions.secretId, version: companySecretVersions.version, createdAt: companySecretVersions.createdAt })
    .from(companySecretVersions).where(inArray(companySecretVersions.secretId, refs.map(ref => ref.secretId)));
  return refs.every(({ secretId, versionSelector }) => {
    const secret = secrets.find(({ id }) => id === secretId);
    if (!secret || secret.managedMode !== "paperclip_managed" || secret.deletedAt || secret.status !== "active") return false;
    const used = versions.find(row => row.secretId === secretId && row.version === (typeof versionSelector === "number" ? versionSelector : secret.latestVersion));
    return used !== undefined && used.createdAt.getTime() <= askedAt;
  });
}
