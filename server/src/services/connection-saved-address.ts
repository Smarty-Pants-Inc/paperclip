// Fork: the address of some connections is itself a saved value, beside the key that goes there.
import { createHash } from "node:crypto";
import { and, eq, inArray, or, sql, type AnyColumn } from "drizzle-orm";
import { companySecretVersions, connectionGrants, toolConnections, type Db } from "@paperclipai/db";
import type { ToolCredentialSecretRef } from "@paperclipai/shared";
import { conflict } from "../errors.js";
import { CREDENTIAL_DESTINATION_CHANGED } from "./connection-credential-destination.js";

type Reader = Pick<Db, "select" | "selectDistinct">;
type Refs = ToolCredentialSecretRef[];

/** By command template: where a connection keeps its address, and the key it sends there. */
const SAVED_ADDRESSES: Record<string, { address: string; key: string }> = {
  "paperclip.cognee-cloud": { address: "env.COGNEE_BASE_URL", key: "env.COGNEE_API_KEY" },
};

const pathsOf = (config: Record<string, unknown>) =>
  typeof config.templateId === "string" ? SAVED_ADDRESSES[config.templateId] : undefined;

function keyStays() {
  return conflict("The saved key belongs to this app's current address. Enter the key again together with the new address.", {
    code: CREDENTIAL_DESTINATION_CHANGED,
  });
}

/** The fingerprint of the value each secret has now. */
async function currentValues(db: Reader, secretIds: string[]): Promise<Map<string, string>> {
  const rows = secretIds.length === 0 ? [] : await db.select({ id: companySecretVersions.secretId, value: companySecretVersions.valueSha256 })
    .from(companySecretVersions).where(and(inArray(companySecretVersions.secretId, [...new Set(secretIds)]), eq(companySecretVersions.status, "current")));
  return new Map(rows.map((row) => [row.id, row.value]));
}

/**
 * Refuses a list that names a saved key beside another address than the one it
 * was saved with. A list counts that names the key now, on any connection of
 * the company or on one of its grants, ended ones too. One that names the key
 * and no address counts with every address its connection names. Another secret
 * with the same address in it is the same address.
 */
export async function assertKeyKeepsSavedAddress(db: Reader, companyId: string, config: Record<string, unknown>, refs: Refs): Promise<void> {
  const paths = pathsOf(config);
  if (!paths) return;
  const at = (list: Refs, path: string) => list.filter((ref) => ref.configPath === path).map((ref) => ref.secretId);
  const [key] = at(refs, paths.key), [address] = at(refs, paths.address);
  if (!key || !address) return;
  const names = (column: AnyColumn) => sql`${column} @> ${JSON.stringify([{ secretId: key }])}::jsonb`;
  const holders = (await db.selectDistinct({ id: toolConnections.id, own: toolConnections.credentialSecretRefs }).from(toolConnections)
    .leftJoin(connectionGrants, and(eq(connectionGrants.connectionId, toolConnections.id), eq(connectionGrants.companyId, companyId)))
    .where(and(eq(toolConnections.companyId, companyId), or(names(toolConnections.credentialSecretRefs), names(connectionGrants.credentialSecretRefs)))));
  if (holders.length === 0) return;
  const grants = await db.select({ connectionId: connectionGrants.connectionId, refs: connectionGrants.credentialSecretRefs }).from(connectionGrants)
    .where(and(eq(connectionGrants.companyId, companyId), inArray(connectionGrants.connectionId, holders.map((holder) => holder.id))));
  const savedWith = holders.flatMap((holder) => {
    const lists = [holder.own, ...grants.filter((grant) => grant.connectionId === holder.id).map((grant) => grant.refs)];
    return lists.filter((list) => at(list, paths.key).includes(key)).flatMap((list) => {
      const own = at(list, paths.address);
      return own.length > 0 ? own : lists.flatMap((other) => at(other, paths.address));
    });
  }).filter((saved) => saved !== address);
  if (savedWith.length === 0) return;
  const values = await currentValues(db, [address, ...savedWith]);
  if (savedWith.some((saved) => !values.has(address) || values.get(saved) !== values.get(address))) throw keyStays();
}

/** The same for a write that replaces values: a new address needs the key with it. */
export async function assertNewAddressComesWithKey(
  db: Reader, config: Record<string, unknown>, current: Refs, entered: ReadonlyMap<string, string>,
): Promise<void> {
  const paths = pathsOf(config);
  const next = paths && entered.get(paths.address);
  if (!paths || next === undefined || entered.has(paths.key)) return;
  const saved = current.find((ref) => ref.configPath === paths.address);
  if (!saved || !current.some((ref) => ref.configPath === paths.key)) return;
  const value = createHash("sha256").update(next).digest("hex");
  if ((await currentValues(db, [saved.secretId])).get(saved.secretId) !== value) throw keyStays();
}
