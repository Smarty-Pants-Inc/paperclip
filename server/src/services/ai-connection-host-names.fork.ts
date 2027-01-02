import { createHash } from "node:crypto";
import { and, eq, inArray } from "drizzle-orm";
import { companySecrets, companySecretVersions, type Db } from "@paperclipai/db";
import { secretEnvironmentValues, type createAgentIdentityRedactor } from "./agent-identity-redaction.js";

/**
 * Fork: a run gets the address of its AI connection in its environment, so the address is registered with the run's
 * secret values and is masked in text as they are. Its host name is made of ordinary words, though, and a card's author
 * can choose one of them as the id of a question or a choice. Such an id is the author's own word: it tells nobody the
 * address, so the host name alone is no reason to refuse it. The rest of the address (its port and path) still is.
 *
 * That holds only for a value that is an address and no secret. What a value looks like does not tell, so the run says it
 * where it registers the value (run-secret-redaction.ts, entriesToAdd), and one registration as a secret outweighs it.
 */

/** The settings in which a run is given its connection's address by itself (managedProviderRouting). */
const ADDRESS_KEYS = ["ANTHROPIC_BASE_URL", "OPENAI_BASE_URL", "PAPERCLIP_AI_PROVIDER_URL"];

/** Adds what a run's settings hold under `secretKeys` to its redactor: the connection's own saved address as an address,
 * and every other value as a secret. If another of these settings holds the same value, it is a secret. */
export function addManagedAiValues(redactor: ReturnType<typeof createAgentIdentityRedactor>, env: unknown, secretKeys: Iterable<string>,
  address: string | undefined) {
  const given = address ? ADDRESS_KEYS.filter(key => secretEnvironmentValues(env, [key])[0] === address) : [];
  redactor.addSecretValues(secretEnvironmentValues(env, [...secretKeys].filter(key => !given.includes(key))));
  if (given.length) redactor.addAiAddress(address!);
}

/** An address of a host name with, at most, a port and a path. A user name, a password, a query or a fragment can carry a
 * credential, so an address with one of them stays an ordinary secret value. */
const PLAIN_ADDRESS = /^https?:\/\/([^/?#@:[\]\\\s]+)((?::\d+)?(?:\/[^?#]*)?)$/i;

/** Per set of registered values, as it was read: the values that are only an AI connection's address, each with its host
 * name and what follows it. It lives as long as the set. For a set that is not in here, no host name is known. */
const hostNames = new WeakMap<readonly string[], Map<string, { name: string; rest: string }>>();

/**
 * Notes the host names of `addresses`: those of the registered values that every run of the task which has them registered
 * only as an address. An address that is also saved as a secret of the company, in whatever version, is left out, even if no run
 * of this task had that secret. The values are not changed. Without such an address, nothing is read.
 */
export async function noteAiConnectionHostNames(db: Db, companyId: string, values: readonly string[], addresses: readonly string[]) {
  const byHash = new Map(addresses.flatMap(value => {
    const parts = PLAIN_ADDRESS.exec(value);
    return parts ? [[createHash("sha256").update(value).digest("hex"), [value, { name: parts[1]!, rest: parts[2]! }]] as const] : [];
  }));
  if (!byHash.size) return;
  const secrets = await db.selectDistinct({ hash: companySecretVersions.valueSha256 }).from(companySecretVersions)
    .innerJoin(companySecrets, eq(companySecrets.id, companySecretVersions.secretId))
    .where(and(eq(companySecrets.companyId, companyId), inArray(companySecretVersions.valueSha256, [...byHash.keys()])));
  for (const { hash } of secrets) byHash.delete(hash);
  hostNames.set(values, new Map(byHash.values()));
}

/** The values to check an id against: an AI connection's address whose host name holds the whole id counts only with what
 * follows the host name. Every other value, and every other address, counts whole. */
export function valuesBesideHostNames(id: string, values: string[]) {
  const known = hostNames.get(values);
  if (!known?.size) return values;
  return values.map(value => {
    const host = known.get(value);
    return host?.name.includes(id) ? host.rest : value;
  });
}
