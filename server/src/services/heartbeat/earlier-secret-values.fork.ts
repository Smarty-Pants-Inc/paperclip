import { createHash } from "node:crypto";
import { and, eq, inArray, or, sql } from "drizzle-orm";
import { companySecrets, companySecretVersions, heartbeatRuns, type Db } from "@paperclipai/db";
import { parseObject } from "../../adapters/utils.js";

const sha256 = (value: string) => createHash("sha256").update(value).digest("hex");

const secretIdsIn = (manifest: unknown) => (Array.isArray(manifest) ? manifest : []).flatMap(entry => {
  const { secretId } = parseObject(entry);
  return typeof secretId === "string" && secretId ? [secretId] : [];
});

/**
 * Fork: the values that secrets had in earlier runs of this task: another version, a secret that was taken out of the
 * settings, exchanged or deleted since, or another person's own. The conversation, and the files it works on, can still
 * hold them, and the run's own output mask knows only the values it resolved itself.
 * `registered` holds every value registered for the task's runs, already read and decrypted for the provider's input. Each
 * run's own tokens are among them; they are left out where the secrets can be told apart from them, or every run would
 * register those of all runs before it again. Where one cannot be told apart, all are masked: too much, never too little.
 */
export async function earlierSecretValues(db: Db, input: {
  companyId: string; issueId: string | null; secretManifest: unknown; registered: readonly string[]; known: readonly string[];
}): Promise<string[]> {
  const known = new Set(input.known);
  const unknown = input.registered.filter(value => !known.has(value));
  if (!unknown.length) return [];
  // Every secret that a run of this task ever had, not only those in the present settings.
  const runs = input.issueId ? await db.selectDistinct({ manifest: sql<unknown>`${heartbeatRuns.contextSnapshot} #> '{paperclipSecrets,manifest}'` })
    .from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
      or(eq(heartbeatRuns.issueId, input.issueId), eq(heartbeatRuns.nativeIssueId, input.issueId),
        sql`${heartbeatRuns.contextSnapshot} ->> 'issueId' = ${input.issueId}`, sql`${heartbeatRuns.contextSnapshot} ->> 'taskId' = ${input.issueId}`),
      sql`jsonb_typeof(${heartbeatRuns.contextSnapshot} #> '{paperclipSecrets,manifest}') = 'array'`)) : [];
  const secretIds = [...new Set([input.secretManifest, ...runs.map(run => run.manifest)].flatMap(secretIdsIn))];
  const secrets = secretIds.length ? await db.select({ managedMode: companySecrets.managedMode }).from(companySecrets)
    .where(and(eq(companySecrets.companyId, input.companyId), inArray(companySecrets.id, secretIds))) : [];
  // A deleted secret leaves no hash. A linked external one records a hash of its reference, not of its value.
  if (secrets.length < secretIds.length || secrets.some(secret => secret.managedMode === "external_reference")) return unknown;
  const byHash = new Map(unknown.map(value => [sha256(value), value]));
  const versions = await db.selectDistinct({ valueSha256: companySecretVersions.valueSha256 })
    .from(companySecretVersions).innerJoin(companySecrets, eq(companySecrets.id, companySecretVersions.secretId))
    .where(and(eq(companySecrets.companyId, input.companyId), inArray(companySecretVersions.valueSha256, [...byHash.keys()])));
  return versions.flatMap(({ valueSha256 }) => byHash.get(valueSha256) ?? []);
}
