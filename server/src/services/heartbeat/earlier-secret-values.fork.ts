import { createHash } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import { companySecrets, companySecretVersions, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";

/**
 * Fork: the values other versions of this run's secrets had in earlier runs of its task. The conversation, and the files it
 * works on, can still hold them, and the run's own output mask knows only the values it resolved itself.
 * `registered` holds every value registered for the task's runs, already read and decrypted for the provider's input.
 */
export async function earlierSecretValues(db: Db, input: {
  companyId: string; secretManifest: unknown; registered: readonly string[]; known: readonly string[];
}): Promise<string[]> {
  const known = new Set(input.known);
  const unknown = input.registered.filter(value => !known.has(value));
  const secretIds = [...new Set((Array.isArray(input.secretManifest) ? input.secretManifest : []).flatMap(entry => {
    const { secretId } = parseObject(entry);
    return typeof secretId === "string" && secretId ? [secretId] : [];
  }))];
  if (!unknown.length || !secretIds.length) return [];
  const versions = await db.select({ valueSha256: companySecretVersions.valueSha256, managedMode: companySecrets.managedMode })
    .from(companySecretVersions).innerJoin(companySecrets, eq(companySecrets.id, companySecretVersions.secretId))
    .where(and(eq(companySecrets.companyId, input.companyId), inArray(companySecrets.id, secretIds)));
  // A linked external secret records a hash of its reference, not of its value, so its earlier values cannot be told apart.
  if (versions.some(version => version.managedMode === "external_reference")) return unknown;
  const hashes = new Set(versions.map(version => version.valueSha256));
  return unknown.filter(value => hashes.has(createHash("sha256").update(value).digest("hex")));
}
