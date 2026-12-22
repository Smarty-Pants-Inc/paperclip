import { createHash } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import { companySecrets, companySecretVersions, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

/**
 * Fork: the values that the company's secrets had in earlier runs of this task: another version, a secret that is no longer
 * in the settings, or another person's own. The conversation, and the files it works on, can still hold them, and the run's
 * own output mask knows only the values it resolved itself.
 * `registered` holds every value registered for the task's runs, already read and decrypted for the provider's input. Each
 * run's own tokens are among them; they are left out, or every run would register those of all runs before it again.
 */
export async function earlierSecretValues(db: Db, input: {
  companyId: string; secretManifest: unknown; registered: readonly string[]; known: readonly string[];
}): Promise<string[]> {
  const known = new Set(input.known);
  const unknown = input.registered.filter(value => !known.has(value));
  if (!unknown.length) return [];
  // A linked external secret records a hash of its reference, not of its value, so its earlier values cannot be told apart.
  const secretIds = [...new Set((Array.isArray(input.secretManifest) ? input.secretManifest : []).flatMap(entry => {
    const { secretId } = parseObject(entry);
    return typeof secretId === "string" && secretId ? [secretId] : [];
  }))];
  const [linked] = secretIds.length ? await db.select({ id: companySecrets.id }).from(companySecrets).where(and(
    eq(companySecrets.companyId, input.companyId), inArray(companySecrets.id, secretIds), eq(companySecrets.managedMode, "external_reference"))).limit(1) : [];
  if (linked) return unknown;
  const byHash = new Map(unknown.map(value => [sha256(value), value]));
  const versions = await db.selectDistinct({ valueSha256: companySecretVersions.valueSha256 })
    .from(companySecretVersions).innerJoin(companySecrets, eq(companySecrets.id, companySecretVersions.secretId))
    .where(and(eq(companySecrets.companyId, input.companyId), inArray(companySecretVersions.valueSha256, [...byHash.keys()])));
  return versions.flatMap(({ valueSha256 }) => byHash.get(valueSha256) ?? []);
}
