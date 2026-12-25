import { randomUUID } from "node:crypto";
import { and, eq, inArray, isNull, ne, or, sql, type AnyColumn } from "drizzle-orm";
import { companySecrets, companySecretVersions, companySecretProposals, connectionGrants, managedAgentProfiles, routineTriggers, toolConnections, userSecretDefinitions, type Db } from "@paperclipai/db";
import type { ToolCredentialSecretRef } from "@paperclipai/shared";
import { connectionCredentialConfigPath } from "@paperclipai/shared";
import { unprocessable } from "../errors.js";
import { assertCredentialDestination, CONNECTION_SECRET_KEY_PREFIX } from "./connection-credential-destination.js";
import { CONNECTION_OAUTH_TOKEN_CONFIG_PATHS, secretService } from "./secrets.js";

export { connectionCredentialConfigPath } from "@paperclipai/shared";

/** The config paths at which a connection keeps its sign-in tokens. */
export function isConnectionOAuthTokenPath(configPath: string) {
  return (CONNECTION_OAUTH_TOKEN_CONFIG_PATHS as readonly string[]).includes(configPath);
}

/**
 * The sign-in tokens among `secretIds`: each a secret that a connection of the
 * company, or a grant of one, names at a sign-in token path with the
 * `madeByConnection` mark, which only that connection's own sign-in, setup or
 * reconnect writes when it makes the secret. Each is mapped to the
 * connections that hold it so and the path each names it at. It goes by the
 * mark alone, never by a key or a name.
 */
export async function findMarkedSignInTokens(
  db: Pick<Db, "select">,
  companyId: string,
  secretIds: string[],
): Promise<Map<string, Array<{ connectionId: string; configPath: string }>>> {
  const ids = [...new Set(secretIds)];
  const found = new Map<string, Array<{ connectionId: string; configPath: string }>>();
  if (ids.length === 0) return found;
  const marked = (refs: AnyColumn) => sql`exists (select 1 from jsonb_array_elements(${refs}) as ref
    where ref->>'secretId' in (${sql.join(ids.map((id) => sql`${id}`), sql`, `)})
    and ref->>'madeByConnection' = 'true'
    and ref->>'configPath' in (${sql.join(CONNECTION_OAUTH_TOKEN_CONFIG_PATHS.map((path) => sql`${path}`), sql`, `)}))`;
  const rows = [
    ...await db.select({ connectionId: toolConnections.id, refs: toolConnections.credentialSecretRefs }).from(toolConnections)
      .where(and(eq(toolConnections.companyId, companyId), marked(toolConnections.credentialSecretRefs))),
    ...await db.select({ connectionId: connectionGrants.connectionId, refs: connectionGrants.credentialSecretRefs }).from(connectionGrants)
      .where(and(eq(connectionGrants.companyId, companyId), marked(connectionGrants.credentialSecretRefs))),
  ];
  for (const row of rows) {
    for (const ref of row.refs ?? []) {
      if (ref.madeByConnection !== true || !isConnectionOAuthTokenPath(ref.configPath) || !ids.includes(ref.secretId)) continue;
      found.set(ref.secretId, [...(found.get(ref.secretId) ?? []), { connectionId: row.connectionId, configPath: ref.configPath }]);
    }
  }
  return found;
}

/**
 * A condition, for a query over company secrets, that the secret in
 * `secretId` is no sign-in token of a connection of `companyId`: that no
 * connection or grant of the company names it at a sign-in token path with
 * the `madeByConnection` mark (as `findMarkedSignInTokens` reads it).
 */
export function isNoMarkedSignInToken(secretId: AnyColumn, companyId: string) {
  const tokenPaths = sql.join(CONNECTION_OAUTH_TOKEN_CONFIG_PATHS.map((path) => sql`${path}`), sql`, `);
  const markedIn = (refs: AnyColumn) => sql`ref->>'secretId' = ${secretId}::text
    and ref->>'madeByConnection' = 'true' and ref->>'configPath' in (${tokenPaths})`;
  return sql`not exists (select 1 from ${toolConnections}, jsonb_array_elements(${toolConnections.credentialSecretRefs}) as ref
      where ${toolConnections.companyId} = ${companyId} and ${markedIn(toolConnections.credentialSecretRefs)})
    and not exists (select 1 from ${connectionGrants}, jsonb_array_elements(${connectionGrants.credentialSecretRefs}) as ref
      where ${connectionGrants.companyId} = ${companyId} and ${markedIn(connectionGrants.credentialSecretRefs)})`;
}

type CredentialDb = Parameters<typeof secretService>[0];
type SecretActor = Parameters<ReturnType<typeof secretService>["create"]>[2];
type ConsumerContext = NonNullable<Parameters<ReturnType<typeof secretService>["resolveUserSecretValue"]>[2]>;

/**
 * These consumers reference secrets directly, without connection bindings.
 * Only this company's rows count: a row of another company that names one of
 * these ids is not a holder of this company's secret.
 */
export async function connectionSecretsUsedByOtherConsumers(db: Pick<CredentialDb, "select">, companyId: string, secretIds: string[]) {
  if (!secretIds.length) return new Set<string>();
  const profiles = await db.select({ secretId: managedAgentProfiles.apiKeySecretId }).from(managedAgentProfiles)
    .where(and(eq(managedAgentProfiles.companyId, companyId), inArray(managedAgentProfiles.apiKeySecretId, secretIds)));
  const triggers = await db.select({ secretId: routineTriggers.secretId }).from(routineTriggers)
    .where(and(eq(routineTriggers.companyId, companyId), inArray(routineTriggers.secretId, secretIds)));
  const proposals = await db.select({ secretId: companySecretProposals.secretId, createdSecretId: companySecretProposals.createdSecretId })
    .from(companySecretProposals).where(and(eq(companySecretProposals.companyId, companyId),
      or(inArray(companySecretProposals.secretId, secretIds), inArray(companySecretProposals.createdSecretId, secretIds))));
  return new Set([...profiles, ...triggers, ...proposals, ...proposals.map((row) => ({ secretId: row.createdSecretId }))]
    .flatMap((row) => row.secretId ? [row.secretId] : []));
}

export function connectionGrantCredentialRef(
  grant: Pick<typeof connectionGrants.$inferSelect, "credentialSecretRefs">,
  ref: { name: string },
): ToolCredentialSecretRef | undefined {
  return grant.credentialSecretRefs.find((candidate) =>
    candidate.configPath === ref.name || candidate.configPath === connectionCredentialConfigPath(ref),
  );
}

/**
 * Whether a company secret a connection's own setup, reconnect or sign-in just
 * wrote is the connection's own, the one test removal trusts: this write
 * created it, or it rotated in place a secret a ref already marked as the
 * connection's own. A secret an existing unmarked ref named stays unmarked.
 */
export function madeByConnectionWrite(
  created: boolean,
  existingRef: Pick<ToolCredentialSecretRef, "secretId" | "madeByConnection"> | null | undefined,
  secretId: string,
) {
  return created || (existingRef?.madeByConnection === true && existingRef.secretId === secretId);
}

/** Create/replace invocation credentials in the selected identity's vault. */
export async function writeConnectionCredential(
  db: CredentialDb,
  input: {
    companyId: string;
    connectionName: string;
    configPath: string;
    label: string;
    value: string;
    ownerUserId?: string | null;
    existingRef?: ToolCredentialSecretRef;
    /** OAuth shares one definition per connection/path, with one value per owner. */
    definitionKey?: string;
    actor?: SecretActor;
    /** Only the OAuth refresh owner may retain the existing credential identity. */
    preserveOAuthIdentity?: boolean;
  },
) {
  const vault = secretService(db);
  if (input.existingRef) {
    const [existing] = await db.select().from(companySecrets).where(and(
      eq(companySecrets.id, input.existingRef.secretId),
      eq(companySecrets.companyId, input.companyId),
    )).limit(1);
    if (existing?.scope === "user" && existing.ownerUserId !== input.ownerUserId) {
      throw unprocessable("Reconnect this connection as its credential owner.", { code: "grant_credential_invalid" });
    }
    if (existing?.status === "active" && (input.ownerUserId
      ? existing.scope === "user" && Boolean(existing.userSecretDefinitionId)
      : existing.scope === "company")) {
      const secret = input.ownerUserId
        ? await vault.rotateCurrentUserSecretValue(input.companyId, input.ownerUserId, existing.id,
          { value: input.value, preserveAiSessionEpoch: input.preserveOAuthIdentity }, input.actor)
        : await vault.rotate(existing.id, { value: input.value, preserveAiSessionEpoch: input.preserveOAuthIdentity }, input.actor);
      if (!input.ownerUserId && !existing.systemPurpose && isConnectionOAuthTokenPath(input.configPath)) {
        // A release without the label may have created this token mid-deploy.
        await db.update(companySecrets).set({ systemPurpose: "connection_oauth" }).where(and(
          eq(companySecrets.id, existing.id), eq(companySecrets.companyId, input.companyId), isNull(companySecrets.systemPurpose),
        ));
        return { secret: { ...secret, systemPurpose: "connection_oauth" }, created: false, definitionId: null };
      }
      return { secret, created: false, definitionId: null };
    }
    // Re-entering a credential is fresh consent. Replace a legacy company
    // secret with a new owner value; never rotate or adopt the old shared row.
  }
  const metadata = {
    name: `${input.connectionName} ${input.label} ${randomUUID().slice(0, 8)}`,
    key: `${CONNECTION_SECRET_KEY_PREFIX}${randomUUID()}.${input.configPath.replace(/[^a-z0-9_:-]+/gi, "_")}`,
    provider: "local_encrypted" as const,
    description: `Credential for ${input.connectionName} (${input.configPath}).`,
  };
  if (!input.ownerUserId) {
    const secret = isConnectionOAuthTokenPath(input.configPath)
      ? await vault.createSystemSecret(input.companyId, { ...metadata, value: input.value }, "connection_oauth", input.actor ?? undefined)
      : await vault.create(input.companyId, { ...metadata, value: input.value }, input.actor);
    return { secret, created: true, definitionId: null };
  }
  let definition = input.definitionKey ? (await db.select().from(userSecretDefinitions).where(and(
    eq(userSecretDefinitions.companyId, input.companyId), eq(userSecretDefinitions.key, input.definitionKey),
    isNull(userSecretDefinitions.deletedAt),
  )).limit(1))[0] : undefined;
  let createdDefinitionId: string | null = null;
  if (!definition) {
    if (input.definitionKey) {
      [definition] = await db.insert(userSecretDefinitions).values({
        ...metadata, key: input.definitionKey, companyId: input.companyId,
        managedMode: "paperclip_managed", createdByUserId: input.actor?.userId, createdByAgentId: input.actor?.agentId,
      }).onConflictDoNothing().returning();
      if (definition) createdDefinitionId = definition.id;
      else [definition] = await db.select().from(userSecretDefinitions).where(and(
        eq(userSecretDefinitions.companyId, input.companyId), eq(userSecretDefinitions.key, input.definitionKey),
        isNull(userSecretDefinitions.deletedAt),
      )).limit(1);
    } else {
      definition = await vault.createUserSecretDefinition(input.companyId, metadata, input.actor);
      createdDefinitionId = definition.id;
    }
  }
  if (!definition) throw unprocessable("Reconnect this connection to restore its credential definition.", { code: "grant_credential_invalid" });
  const [ownerValue] = await db.select().from(companySecrets).where(and(
    eq(companySecrets.companyId, input.companyId), eq(companySecrets.scope, "user"),
    eq(companySecrets.ownerUserId, input.ownerUserId), eq(companySecrets.userSecretDefinitionId, definition.id),
    ne(companySecrets.status, "deleted"),
  )).limit(1);
  if (ownerValue) {
    if (ownerValue.status !== "active") await vault.updateCurrentUserSecretValue(input.companyId, input.ownerUserId, ownerValue.id,
      { status: "active" }, input.actor);
    return { secret: await vault.rotateCurrentUserSecretValue(input.companyId, input.ownerUserId, ownerValue.id,
      { value: input.value }, input.actor), created: false, definitionId: createdDefinitionId };
  }
  const secret = await vault.createCurrentUserSecretValue(input.companyId, input.ownerUserId,
    { definitionId: definition.id, value: input.value }, input.actor);
  return { secret, created: true, definitionId: createdDefinitionId };
}

const credentialSecretColumns = {
  id: companySecrets.id, companyId: companySecrets.companyId, scope: companySecrets.scope,
  ownerUserId: companySecrets.ownerUserId, userSecretDefinitionId: companySecrets.userSecretDefinitionId,
  status: companySecrets.status, deletedAt: companySecrets.deletedAt, latestVersion: companySecrets.latestVersion,
  updatedAt: companySecrets.updatedAt,
};
type CredentialConnection = Pick<typeof toolConnections.$inferSelect, "id" | "companyId">;
type CredentialGrantOwner = Pick<typeof connectionGrants.$inferSelect,
  "id" | "companyId" | "connectionId" | "kind" | "subjectUserId">;
type CredentialSecretOwner = Pick<typeof companySecrets.$inferSelect,
  "id" | "companyId" | "scope" | "ownerUserId" | "userSecretDefinitionId">;
function assertConnectionGrantSecretOwnership(connection: CredentialConnection, grant: CredentialGrantOwner,
  ref: ToolCredentialSecretRef, secret: CredentialSecretOwner | undefined) {
  const personal = grant.kind === "user";
  if (grant.companyId !== connection.companyId || grant.connectionId !== connection.id || !secret
    || secret.companyId !== connection.companyId || (personal
      ? !grant.subjectUserId || secret.scope !== "user" || secret.ownerUserId !== grant.subjectUserId || !secret.userSecretDefinitionId
      : secret.scope !== "company")) {
    throw unprocessable("This connection's credential does not belong to the selected identity. Its owner must reconnect it.", {
      code: "grant_credential_invalid", connectionId: connection.id, grantId: grant.id, credential: ref.configPath,
    });
  }
}
export async function validateConnectionGrantSecretOwnership(db: Pick<Db, "select">,
  connection: CredentialConnection, grant: CredentialGrantOwner, ref: ToolCredentialSecretRef) {
  const [secret] = await db.select(credentialSecretColumns).from(companySecrets).where(and(
    eq(companySecrets.id, ref.secretId), eq(companySecrets.companyId, connection.companyId),
  )).limit(1);
  assertConnectionGrantSecretOwnership(connection, grant, ref, secret);
  return secret!;
}

/** The same owner/declaration checks apply during setup, testing and execution. */
export async function resolveConnectionGrantSecret(
  db: CredentialDb,
  connection: typeof toolConnections.$inferSelect,
  grant: Pick<typeof connectionGrants.$inferSelect, "id" | "companyId" | "connectionId" | "kind" | "subjectUserId">,
  ref: ToolCredentialSecretRef,
  context: ConsumerContext,
  /** "provider": the caller sends the credential to a fixed provider address, never to the connection's own. */
  destination: "connection" | "provider" = "connection",
) {
  if (destination === "connection") await assertCredentialDestination(db, connection);
  const secret = await validateConnectionGrantSecretOwnership(db, connection, grant, ref);
  const personal = grant.kind === "user";
  const accessContext = { ...context, consumerType: "tool_connection" as const, consumerId: connection.id,
    configPath: ref.configPath, responsibleUserId: grant.subjectUserId };
  const vault = secretService(db);
  if (!personal) {
    return { value: await vault.resolveSecretValue(connection.companyId, ref.secretId, ref.versionSelector ?? "latest",
      { accessContext }), latestVersion: secret.latestVersion };
  }
  const resolved = await vault.resolveUserSecretValue(connection.companyId, {
    definitionId: secret.userSecretDefinitionId!, responsibleUserId: grant.subjectUserId!,
    version: ref.versionSelector ?? "latest", required: ref.required ?? true,
  }, accessContext);
  if (!resolved) throw unprocessable("Your credential is missing. Reconnect this connection.", {
    code: "user_secret_missing", connectionId: connection.id, grantId: grant.id, credential: ref.configPath,
  });
  return { value: resolved.value, latestVersion: secret.latestVersion };
}

type CredentialGrant = CredentialGrantOwner & Pick<typeof connectionGrants.$inferSelect, "credentialSecretRefs">;
export type ConnectionGrantCredentialInput = { connection: CredentialConnection; grant: CredentialGrant };
export async function readConnectionGrantCredentialStates(db: Pick<Db, "select">,
  inputs: ConnectionGrantCredentialInput[], checkBudget: () => void = () => {}): Promise<Map<string, unknown[]> | undefined> {
  if (inputs.length > 10_000) return;
  const states = new Map<string, unknown[]>();
  const requests: { input: ConnectionGrantCredentialInput; ref: ToolCredentialSecretRef }[] = [];
  for (const input of inputs) {
    checkBudget();
    if (states.has(input.grant.id)) return;
    states.set(input.grant.id, []);
    const paths = new Set<string>();
    for (const ref of input.grant.credentialSecretRefs) {
      checkBudget();
      if (!isConnectionOAuthTokenPath(ref.configPath)) continue;
      if (paths.has(ref.configPath)) return;
      paths.add(ref.configPath);
      requests.push({ input, ref });
    }
    if (!paths.has("oauth.access_token")) return;
  }
  if (requests.length > 20_000) return;
  for (let offset = 0; offset < requests.length; offset += 1000) {
    checkBudget();
    const chunk = requests.slice(offset, offset + 1000);
    const ids = [...new Set(chunk.map(request => request.ref.secretId))];
    const rows = await db.select({ secret: credentialSecretColumns, definition: {
      id: userSecretDefinitions.id, companyId: userSecretDefinitions.companyId, status: userSecretDefinitions.status,
      deletedAt: userSecretDefinitions.deletedAt, updatedAt: userSecretDefinitions.updatedAt,
    } }).from(companySecrets).leftJoin(userSecretDefinitions, eq(userSecretDefinitions.id, companySecrets.userSecretDefinitionId))
      .where(inArray(companySecrets.id, ids)).orderBy(companySecrets.id).limit(1001);
    if (rows.length > ids.length) return;
    const secrets = new Map(rows.map(row => [row.secret.id, row]));
    if (secrets.size !== rows.length) return;
    const selected = [];
    const pairs = new Map<string, { secretId: string; version: number }>();
    for (const request of chunk) {
      checkBudget();
      const row = secrets.get(request.ref.secretId);
      try { assertConnectionGrantSecretOwnership(request.input.connection, request.input.grant, request.ref, row?.secret); }
      catch (error) {
        if (error && typeof error === "object" && "status" in error && error.status === 422) return;
        throw error;
      }
      if (!row) return;
      const { secret, definition } = row;
      if (secret.status !== "active" || secret.deletedAt || !Number.isSafeInteger(secret.latestVersion) || secret.latestVersion <= 0) return;
      if (secret.scope === "user" && (!definition || definition.id !== secret.userSecretDefinitionId
        || definition.companyId !== request.input.connection.companyId || definition.status !== "active" || definition.deletedAt)) return;
      const version = request.ref.versionSelector === undefined || request.ref.versionSelector === "latest"
        ? secret.latestVersion : request.ref.versionSelector;
      if (typeof version !== "number" || !Number.isSafeInteger(version) || version <= 0) return;
      const key = JSON.stringify([secret.id, version]);
      pairs.set(key, { secretId: secret.id, version });
      selected.push({ request, secret, definition: secret.scope === "user" ? definition : undefined, key });
    }
    checkBudget();
    const versions = await db.select({ id: companySecretVersions.id, secretId: companySecretVersions.secretId,
      version: companySecretVersions.version, status: companySecretVersions.status, revokedAt: companySecretVersions.revokedAt })
      .from(companySecretVersions).where(or(...[...pairs.values()].map(pair => and(
        eq(companySecretVersions.secretId, pair.secretId), eq(companySecretVersions.version, pair.version)))))
      .orderBy(companySecretVersions.secretId, companySecretVersions.version).limit(1001);
    if (versions.length > pairs.size) return;
    const saved = new Map(versions.map(version => [JSON.stringify([version.secretId, version.version]), version]));
    if (saved.size !== versions.length || versions.some(version => !pairs.has(JSON.stringify([version.secretId, version.version])))) return;
    for (const { request, secret, definition, key } of selected) {
      checkBudget();
      const version = saved.get(key);
      if (!version || !["current", "previous"].includes(version.status) || version.revokedAt) return;
      states.get(request.input.grant.id)!.push([request.ref.configPath, secret.id, secret.scope, secret.ownerUserId,
        secret.latestVersion, secret.updatedAt, definition, version]);
    }
  }
  return states;
}
export async function readConnectionGrantCredentialState(db: Pick<Db, "select">,
  connection: CredentialConnection, grant: CredentialGrant): Promise<unknown[] | undefined> {
  return (await readConnectionGrantCredentialStates(db, [{ connection, grant }]))?.get(grant.id);
}
