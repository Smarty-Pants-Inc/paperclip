import { createHash } from "node:crypto";
import { and, eq, inArray, sql } from "drizzle-orm";
import { companySecrets, companySecretVersions, toolConnections, type Db } from "@paperclipai/db";
import { aiConnectionMetadataSchema, aiRoutingBaseUrl } from "@paperclipai/shared";

/**
 * Fork: a run gets the address of its AI connection in its environment, so the address is registered with the run's
 * secret values and is masked in text as they are. Its host name is made of ordinary words, though, and a card's author
 * can choose one of them as the id of a question or a choice. Such an id is the author's own word: it tells nobody the
 * address, so the host name alone is no reason to refuse it. The rest of the address (its port and path) still is.
 */

/** An address of a host name with, at most, a port and a path. A user name, a password, a query or a fragment can carry a
 * credential, so an address with one of them stays an ordinary secret value. */
const PLAIN_ADDRESS = /^https?:\/\/([^/?#@:[\]\\\s]+)((?::\d+)?(?:\/[^?#]*)?)$/i;

/** Per set of registered values, as it was read: the values that are an AI connection's address, each with its host name
 * and what follows it. It lives as long as the set. For a set that is not in here, no host name is known. */
const hostNames = new WeakMap<readonly string[], Map<string, { name: string; rest: string }>>();

/**
 * Finds which of these registered values are the address of one of the company's AI connections. The values are not
 * changed. A connection counts whatever its state: an earlier run can have registered the address of one that is switched
 * off now. With no web address among the values, nothing is read.
 *
 * What the runs registered does not say where a value came from. So an address that is also saved as a secret of the
 * company, in whatever version, gets no exception: a run can have registered it as that secret.
 */
export async function noteAiConnectionHostNames(db: Db, companyId: string, values: readonly string[]) {
  const addresses = values.flatMap(value => {
    const parts = PLAIN_ADDRESS.exec(value);
    return parts ? [[value, { name: parts[1]!, rest: parts[2]! }] as const] : [];
  });
  if (!addresses.length) return;
  const connections = await db.select({ ai: sql<unknown>`${toolConnections.config} -> 'ai'` }).from(toolConnections)
    .where(and(eq(toolConnections.companyId, companyId), eq(toolConnections.connectionPurpose, "ai")));
  // The address as a run gets it. Two providers have a shorter one for Claude than for every other harness.
  const own = new Set(connections.flatMap(({ ai }) => {
    const routing = aiConnectionMetadataSchema.safeParse(ai).data?.routing;
    return routing ? ["claude_local", "pi_rpc"].map(harness => aiRoutingBaseUrl(routing, harness)) : [];
  }));
  const byHash = new Map(addresses.filter(([value]) => own.has(value))
    .map(entry => [createHash("sha256").update(entry[0]).digest("hex"), entry] as const));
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
