import { and, eq, inArray, isNull, ne, sql, type SQL } from "drizzle-orm";
import {
  companySecretBindings,
  companySecrets,
  connectionGrants,
  toolConnections,
  userSecretDeclarations,
  type Db,
} from "@paperclipai/db";
import { connectionSecretsUsedByOtherConsumers } from "./connection-credentials.js";
import { findConnectionOAuthTokenSecretIdsIn } from "./secrets.js";

export type SecretConsumerScope = {
  companyId: string;
  connectionId: string;
  secretIds: readonly string[];
  excludeGrantIds?: readonly string[];
  removingConnection: boolean;
  liveOnly: boolean;
};

type ConsumerDb = Db | Parameters<Parameters<Db["transaction"]>[0]>[0];

export async function findSecretConsumers(db: Pick<ConsumerDb, "select">, scope: SecretConsumerScope): Promise<Set<string>> {
  const wanted = [...new Set(scope.secretIds.filter((id) => typeof id === "string" && id.length > 0))];
  if (wanted.length === 0) return new Set();
  const wantedSet = new Set(wanted);
  const held = await connectionSecretsUsedByOtherConsumers(db, scope.companyId, wanted);
  const excludedGrants = new Set(scope.excludeGrantIds ?? []);

  const grantFilters: SQL[] = [eq(connectionGrants.companyId, scope.companyId)];
  if (scope.liveOnly) grantFilters.push(ne(connectionGrants.status, "revoked"));
  if (scope.removingConnection) grantFilters.push(ne(connectionGrants.connectionId, scope.connectionId));
  const grants = await db.select({ id: connectionGrants.id, refs: connectionGrants.credentialSecretRefs })
    .from(connectionGrants).where(and(...grantFilters));
  for (const row of grants) {
    if (excludedGrants.has(row.id)) continue;
    for (const ref of row.refs ?? []) if (wantedSet.has(ref.secretId)) held.add(ref.secretId);
  }

  const connectionFilters: SQL[] = [eq(toolConnections.companyId, scope.companyId)];
  if (scope.liveOnly) connectionFilters.push(ne(toolConnections.status, "archived"));
  if (scope.removingConnection) connectionFilters.push(ne(toolConnections.id, scope.connectionId));
  const connections = await db.select({ refs: toolConnections.credentialRefs, secretRefs: toolConnections.credentialSecretRefs })
    .from(toolConnections).where(and(...connectionFilters));
  for (const row of connections) {
    for (const ref of [...(row.refs ?? []), ...(row.secretRefs ?? [])]) if (wantedSet.has(ref.secretId)) held.add(ref.secretId);
  }

  const bindings = await db.select({ secretId: companySecretBindings.secretId }).from(companySecretBindings)
    .where(and(
      eq(companySecretBindings.companyId, scope.companyId),
      inArray(companySecretBindings.secretId, wanted),
      sql`not (${companySecretBindings.targetType} = 'tool_connection' and ${companySecretBindings.targetId} = ${scope.connectionId})`,
    ));
  for (const row of bindings) held.add(row.secretId);

  const definitions = await db.select({ id: companySecrets.id, definitionId: companySecrets.userSecretDefinitionId })
    .from(companySecrets)
    .where(and(eq(companySecrets.companyId, scope.companyId), inArray(companySecrets.id, wanted)));
  const definitionIds = [...new Set(definitions.flatMap((row) => row.definitionId ? [row.definitionId] : []))];
  if (definitionIds.length > 0) {
    const declared = await db.select({ definitionId: userSecretDeclarations.userSecretDefinitionId }).from(userSecretDeclarations)
      .where(and(
        eq(userSecretDeclarations.companyId, scope.companyId),
        inArray(userSecretDeclarations.userSecretDefinitionId, definitionIds),
        sql`not (${userSecretDeclarations.targetType} = 'tool_connection' and ${userSecretDeclarations.targetId} = ${scope.connectionId})`,
      ));
    const shared = new Set(declared.map((row) => row.definitionId));
    for (const row of definitions) if (row.definitionId && shared.has(row.definitionId)) held.add(row.id);
  }
  return held;
}

/**
 * A company secret that a connection or a grant names at a sign-in token path
 * (`oauth.access_token`, `oauth.refresh_token`) can be neither bound nor read
 * without a binding while that ref exists (`findConnectionOAuthTokenSecretIds`
 * in secrets.ts). A sign-in now writes its tokens with the `connection_oauth`
 * system purpose, which the bind and read checks refuse with no ref needed; a
 * token an older sign-in wrote has no purpose, so its protection still lives
 * on its refs.
 *
 * Call this after a write that may take such refs away, in its transaction
 * where it has one, with the secrets it may have taken off a token path. Each one that
 * is a company secret with no system purpose, that no connection or grant of
 * the company names at a token path any more, and that nothing outside this
 * connection holds, gets the `connection_oauth` purpose, so it stays as
 * restricted as its ref kept it. A secret something outside the connection
 * holds is left as it is, so its holder can still read it. This limits use
 * only: whether removal may delete a secret is still decided by the mark.
 */
export async function restrictConnectionTokensLeftWithoutRef(
  db: Pick<ConsumerDb, "select" | "update">,
  scope: { companyId: string; connectionId: string; secretIds: readonly string[] },
): Promise<string[]> {
  const wanted = [...new Set(scope.secretIds.filter((id) => typeof id === "string" && id.length > 0))];
  if (wanted.length === 0) return [];
  const unrestricted = (await db.select({ id: companySecrets.id }).from(companySecrets).where(and(
    eq(companySecrets.companyId, scope.companyId),
    eq(companySecrets.scope, "company"),
    isNull(companySecrets.systemPurpose),
    inArray(companySecrets.id, wanted),
  ))).map((row) => row.id);
  if (unrestricted.length === 0) return [];
  const stillNamed = await findConnectionOAuthTokenSecretIdsIn(db, scope.companyId, unrestricted);
  const leftWithoutRef = unrestricted.filter((secretId) => !stillNamed.has(secretId));
  if (leftWithoutRef.length === 0) return [];
  const heldElsewhere = await findSecretConsumers(db, {
    companyId: scope.companyId, connectionId: scope.connectionId, secretIds: leftWithoutRef,
    removingConnection: true, liveOnly: false,
  });
  const restricted = leftWithoutRef.filter((secretId) => !heldElsewhere.has(secretId));
  if (restricted.length === 0) return [];
  await db.update(companySecrets)
    .set({ systemPurpose: "connection_oauth", updatedAt: new Date() })
    .where(and(
      eq(companySecrets.companyId, scope.companyId),
      eq(companySecrets.scope, "company"),
      isNull(companySecrets.systemPurpose),
      inArray(companySecrets.id, restricted),
    ));
  return restricted;
}
