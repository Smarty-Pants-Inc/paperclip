import { lockConnectionAddress, lockUnavailable } from "../../connection-credential-destination.js";
import type { ToolAccessMutationDb } from "../types.js";
import { and, eq, inArray } from "drizzle-orm";
import type { Db } from "@paperclipai/db";
import { companySecrets, connectionGrants, toolConnections } from "@paperclipai/db";
import { connectionCredentialConfigPath, type McpConnectionCredentialRef, type ToolCredentialSecretRef } from "@paperclipai/shared";
import { conflict, unprocessable } from "../../../errors.js";
import { keepsTakenOffRefs, TAKEN_OFF_REFS_GRANT } from "../../connection-taken-off-refs-grant.js";
import { findSignInTokens, isConnectionOAuthTokenPath } from "../../connection-credentials.js";
import { RAILWAY_SSH_SECRET_PATH } from "../../railway-ssh.js";
import { findSecretConsumers } from "../../connection-secret-consumers.js";
import { CLIENT_PRIVATE_KEY_NEXT_PATH, CLIENT_PRIVATE_KEY_PATH, CLIENT_SECRET_PATH } from "../oauth/client-credentials.js";
import { isRailwayConnection } from "../../railway.js";

async function companyScopedSecretIds(dbClient: Pick<Db, "select">, companyId: string, secretIds: string[]) {
  const ids = [...new Set(secretIds)];
  if (ids.length === 0) return new Set<string>();
  return new Set((await dbClient
    .select({ id: companySecrets.id })
    .from(companySecrets)
    .where(and(
      eq(companySecrets.companyId, companyId),
      eq(companySecrets.scope, "company"),
      inArray(companySecrets.id, ids),
    ))).map((row) => row.id));
}

/**
 * Refuses, before anything is written, any secret ref that is not a company
 * secret of this company. A shared or per_user_with_fallback connection's
 * default organization grant takes the connection's refs, and an organization
 * grant resolves only company secrets: a personal secret there would replace
 * a working company credential with one no agent call can use. The refusal
 * names the list and the entry's index, never a path the request sent.
 */
export async function assertCompanyScopedSecretRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  refs: Array<{ secretId: string; placement?: string }>,
  field: "credentialRefs" | "credentialSecretRefs",
) {
  // Of credentialRefs, the header and URL credentials are the ones the grant
  // must hold a secret ref for.
  const checked = refs.map((ref, index) => ({ ref, index }))
    .filter(({ ref }) => field === "credentialSecretRefs" || ref.placement === "header" || ref.placement === "url");
  const companyScoped = await companyScopedSecretIds(dbClient, companyId, checked.map(({ ref }) => ref.secretId));
  const other = checked.find(({ ref }) => !companyScoped.has(ref.secretId));
  if (other) {
    throw unprocessable("This connection's organization credentials can only use company secrets. Choose a company secret for this credential.", {
      code: "shared_connection_secret_not_company", field, index: other.index,
    });
  }
}

/** The readers' rule: a ref at `authorization` and one at `credentials.authorization` are at one path. */
function samePath(configPath: string) {
  return connectionCredentialConfigPath({ name: configPath });
}

const versionOf = (version: unknown) => String(version ?? "latest");

/**
 * The refs as the headers' readers look for them. A secret ref at a header or
 * URL credential's path counts in either spelling, `authorization` or
 * `credentials.authorization`, but a grant is asked for the full path, so it
 * takes the ref there.
 */
function atTheirHeadersPaths(refs: ToolCredentialSecretRef[], credentialRefs: McpConnectionCredentialRef[]): ToolCredentialSecretRef[] {
  const headers = new Set(credentialRefs.filter((ref) => ref.placement === "header" || ref.placement === "url").map(connectionCredentialConfigPath));
  return refs.map((ref) => headers.has(samePath(ref.configPath)) ? { ...ref, configPath: samePath(ref.configPath) } : ref);
}

/** What a binding takes from a secret ref besides its secret and version. */
function bindingFields(ref: ToolCredentialSecretRef) {
  return JSON.stringify([ref.label ?? null, ref.required ?? true, ref.projectionClass ?? null, ref.projectionAllowlistKey ?? null]);
}

/**
 * The config paths at which `next` names another secret or version than
 * `previous`, stores its ref under another spelling of the path, gives it
 * another label, `required`, or projection, or names none: each mapped to the
 * ref `next` holds there, or to null where `next` holds none. A grant ref left
 * at a bare name no reader matches against a header named by its full path,
 * so a change of spelling is a change too. The bindings take a path's label
 * and the rest from the grant's ref, so a change of those is one as well.
 */
export function changedCredentialPaths(
  previous: ToolCredentialSecretRef[],
  next: ToolCredentialSecretRef[],
): Map<string, ToolCredentialSecretRef | null> {
  const before = new Map(previous.map((ref) => [samePath(ref.configPath), ref]));
  const after = new Map(next.map((ref) => [samePath(ref.configPath), ref]));
  const changes = new Map<string, ToolCredentialSecretRef | null>();
  for (const path of new Set([...before.keys(), ...after.keys()])) {
    const left = before.get(path);
    const right = after.get(path);
    if (left && right && left.configPath === right.configPath && left.secretId === right.secretId
      && (left.versionSelector ?? "latest") === (right.versionSelector ?? "latest")
      && bindingFields(left) === bindingFields(right)) continue;
    changes.set(path, right ?? null);
  }
  return changes;
}

function activeDefaultOrganizationGrantWhere(connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId">) {
  return and(
    eq(connectionGrants.companyId, connection.companyId),
    eq(connectionGrants.connectionId, connection.id),
    eq(connectionGrants.kind, "organization"),
    eq(connectionGrants.isDefault, true),
    eq(connectionGrants.status, "active"),
  );
}

function grantFollowsConnection(connection: Pick<typeof toolConnections.$inferSelect, "credentialPolicy">) {
  // A per_user_with_fallback connection's agent calls without a personal
  // grant read the same default organization grant as a shared one's.
  return connection.credentialPolicy === "shared" || connection.credentialPolicy === "per_user_with_fallback";
}

/** `refs` with the ref at each changed path replaced, added or dropped; every other ref stays. */
function mergeGrantPaths(refs: ToolCredentialSecretRef[], changes: ReadonlyMap<string, ToolCredentialSecretRef | null>) {
  const placed = new Set<string>();
  const next: ToolCredentialSecretRef[] = [];
  for (const ref of refs) {
    const path = samePath(ref.configPath);
    if (!changes.has(path)) {
      next.push(ref);
      continue;
    }
    const replacement = changes.get(path);
    if (replacement && !placed.has(path)) next.push(replacement);
    placed.add(path);
  }
  for (const [path, replacement] of changes) if (replacement && !placed.has(path)) next.push(replacement);
  return next;
}

async function assertOrganizationGrantRefs(dbClient: Pick<Db, "select">, companyId: string, refs: ToolCredentialSecretRef[]) {
  const companyScoped = await companyScopedSecretIds(dbClient, companyId, refs.map((ref) => ref.secretId));
  if (refs.some((ref) => !companyScoped.has(ref.secretId))) {
    throw unprocessable("This connection's organization grant can only use company secrets. Reconnect or edit the credential that names another secret.", {
      code: "organization_grant_secret_not_company",
    });
  }
}

/**
 * Checks, before a write that changes the refs at `paths`, that the refs the
 * active default organization grant keeps at every other path are company
 * secrets of the connection's company, so that the write can be refused before
 * it changes anything.
 */
export async function assertDefaultOrganizationGrantKeeps(
  dbClient: ToolAccessMutationDb,
  connection: typeof toolConnections.$inferSelect,
  paths: string[],
) {
  if (!grantFollowsConnection(connection)) return;
  const [existing] = await dbClient.select().from(connectionGrants).where(activeDefaultOrganizationGrantWhere(connection)).limit(1);
  if (!existing) return;
  await assertOrganizationGrantRefs(dbClient, connection.companyId,
    mergeGrantPaths(existing.credentialSecretRefs, new Map(paths.map((path) => [samePath(path), null]))));
}

/**
 * Brings the active default organization grant of a shared or
 * per_user_with_fallback connection into line at the config paths one
 * reconnect or edit changed, and only there: `changes` maps each such path to
 * the connection's new ref at it, or to null where the write removed it. The
 * grant's refs at every other path stay as they were read under the caller's
 * lock. The whole resulting list must name company secrets of the
 * connection's company only, since an organization grant resolves nothing
 * else; otherwise this refuses before it writes the grant, and the caller's
 * transaction rolls back. It never creates an active grant and never
 * reactivates a revoked one. What the grant no longer names stays on the
 * connection's revoked grant (`keepRefsTakenOff`).
 *
 * Under another policy nobody's calls read this grant, but a later change of
 * the policy alone lets them, so an edit that names a key brings it along
 * (`grantChangesUnderAnotherPolicy`), only where the grant names one already:
 * such a connection's keys stay off the company's grant. The grant may be an
 * installation with keys of its own: a key the edit takes off goes only where
 * the grant named the same one, as `previous`, the connection's refs before
 * the edit, tells, and nothing is refused for what else the grant names.
 */
export async function reconcileDefaultOrganizationGrant(
  dbClient: ToolAccessMutationDb & Pick<Db, "transaction">,
  connection: typeof toolConnections.$inferSelect,
  changes: ReadonlyMap<string, ToolCredentialSecretRef | null>,
  previous: ToolCredentialSecretRef[] = [],
) {
  if (changes.size === 0) return null;
  const follows = grantFollowsConnection(connection);
  const active = activeDefaultOrganizationGrantWhere(connection);
  return dbClient.transaction(async (tx) => {
    const [existing] = await tx.select().from(connectionGrants).where(active).limit(1).for("update");
    if (!existing) return null;
    // The grant takes these refs for the address the caller's transaction wrote or locked.
    await lockConnectionAddress(tx, connection);
    const comesAlong = (path: string, ref: ToolCredentialSecretRef | null) => existing.credentialSecretRefs.some((held) => samePath(held.configPath) === path
      && (ref !== null || previous.some((before) => before.secretId === held.secretId && samePath(before.configPath) === path)));
    const keyed = new Map([...changes].map(([path, ref]) => [samePath(path), ref] as const)
      .filter(([path, ref]) => follows || comesAlong(path, ref)));
    if (keyed.size === 0) return existing;
    const credentialSecretRefs = mergeGrantPaths(existing.credentialSecretRefs, keyed);
    if (follows) await assertOrganizationGrantRefs(tx, connection.companyId, credentialSecretRefs);
    const [updated] = await tx
      .update(connectionGrants)
      .set({ credentialSecretRefs, updatedAt: new Date() })
      .where(and(eq(connectionGrants.id, existing.id), active))
      .returning();
    await keepRefsTakenOff(tx, connection, existing.credentialSecretRefs, credentialSecretRefs);
    return updated ?? null;
  });
}

/**
 * Locks the grants another request added to a connection between this
 * transaction's lock on its grants and its lock on the connection, which it
 * holds by now. None can be added after that. It does not wait: whoever holds
 * such a grant may be waiting for a lock this transaction holds.
 */
export async function lockGrantsAddedMeanwhile(
  tx: Pick<Db, "select">,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "companyId">,
) {
  try {
    await tx.select({ id: connectionGrants.id }).from(connectionGrants)
      .where(and(eq(connectionGrants.companyId, connection.companyId), eq(connectionGrants.connectionId, connection.id)))
      .orderBy(connectionGrants.id).for("update", { noWait: true });
  } catch (error) {
    if (!lockUnavailable(error)) throw error;
    throw conflict("Someone else is changing this app's sign-in right now. Try again in a moment.", { connectionId: connection.id, retryable: true });
  }
}

/** Every secret a connection's own two lists name, each as a secret ref at its config path. */
export function connectionOwnRefs(
  connection: Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">,
): ToolCredentialSecretRef[] {
  return [...connection.credentialSecretRefs, ...connection.credentialRefs.map((ref) => ({
    secretId: ref.secretId, versionSelector: ref.version ?? "latest", configPath: connectionCredentialConfigPath(ref), required: false,
  }))];
}

type CredentialLists = Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">;

/** `changedCredentialPaths`, but only where another secret or version is named, or none any longer. */
function changedKeys(before: ToolCredentialSecretRef[], after: ToolCredentialSecretRef[]) {
  return new Map([...changedCredentialPaths(before, after)].filter(([path, ref]) => !ref || !before.some((held) =>
    samePath(held.configPath) === path && held.secretId === ref.secretId && versionOf(held.versionSelector) === versionOf(ref.versionSelector))));
}

/**
 * What an edit of a per_user or per_agent connection changes for its default
 * organization grant: each path at which either list now names another company
 * secret or version, with its ref, and each path neither names any longer,
 * with null. A person's own secret never goes there.
 */
export async function grantChangesUnderAnotherPolicy(
  dbClient: Pick<Db, "select">,
  companyId: string,
  before: CredentialLists,
  after: CredentialLists,
): Promise<Map<string, ToolCredentialSecretRef | null>> {
  const byPath = (lists: CredentialLists) => new Map([
    ...lists.credentialRefs.filter((ref) => ref.placement === "header" || ref.placement === "url").map((ref): ToolCredentialSecretRef => ({
      secretId: ref.secretId, versionSelector: ref.version ?? "latest", configPath: connectionCredentialConfigPath(ref), required: true,
    })),
    ...atTheirHeadersPaths(lists.credentialSecretRefs, lists.credentialRefs),
  ].map((ref) => [samePath(ref.configPath), ref]));
  const changes = changedKeys([...byPath(before).values()], [...byPath(after).values()]);
  const companyScoped = await companyScopedSecretIds(dbClient, companyId, [...changes.values()].flatMap((ref) => ref ? [ref.secretId] : []));
  return new Map([...changes].filter(([, ref]) => !ref || companyScoped.has(ref.secretId)));
}

/**
 * The same edit's lists. Where it names another secret in one list only, the
 * other list goes along at that path, if it names a secret there. Every other
 * path stays as the edit leaves it, and no ref is added.
 */
export async function alignChangedCredentialRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  current: CredentialLists,
  requested: CredentialLists,
  chosen: keyof SharedCredentialRefs,
): Promise<SharedCredentialRefs> {
  const chosenRefs = (lists: CredentialLists) => connectionOwnRefs({ credentialRefs: [], credentialSecretRefs: [], [chosen]: lists[chosen] });
  const changed = changedKeys(chosenRefs(current), chosenRefs(requested));
  const aligned = await alignSharedCredentialRefs(dbClient, companyId, requested, chosen, current.credentialSecretRefs, current.credentialRefs);
  return {
    credentialRefs: requested.credentialRefs.map((ref, index) => changed.get(connectionCredentialConfigPath(ref)) ? aligned.credentialRefs[index]! : ref),
    credentialSecretRefs: requested.credentialSecretRefs.map((ref, index) => changed.get(samePath(ref.configPath)) ? aligned.credentialSecretRefs[index]! : ref),
  };
}

/**
 * Keeps the refs an edit or a reconnect took off a connection, or off one of
 * its active grants, on one revoked organization grant of that connection,
 * once for each secret, until the connection is removed. `previous` is what
 * the list named before the write and `next` what it names now; the caller
 * holds the locks on the connection's grants and on the connection.
 *
 * No call takes a key from a revoked grant, and no write activates this one.
 * But the address rule counts what every grant names, so a connection stays
 * at its address after its last key is taken off, and removal reads every
 * grant too, so it finds these secrets. The grant carries a mark of its own
 * (`keepsTakenOffRefs`), by which readers of revoked grants leave it out. An
 * organization grant names company secrets only: any other ref is not kept.
 * An AI account never gets this grant: some of its readers take the first
 * organization grant they find.
 */
export async function keepRefsTakenOff(
  dbClient: ToolAccessMutationDb & Pick<Db, "transaction">,
  connection: typeof toolConnections.$inferSelect,
  previous: ToolCredentialSecretRef[],
  next: ToolCredentialSecretRef[],
) {
  if (connection.connectionPurpose === "ai") return;
  const named = new Set(next.map((ref) => ref.secretId));
  const takenOff = new Map<string, ToolCredentialSecretRef>();
  for (const ref of previous) if (!named.has(ref.secretId) && !takenOff.has(ref.secretId)) takenOff.set(ref.secretId, ref);
  if (takenOff.size === 0) return;
  await dbClient.transaction(async (tx) => {
    const kept = (await tx.select().from(connectionGrants).where(and(
      eq(connectionGrants.companyId, connection.companyId),
      eq(connectionGrants.connectionId, connection.id),
      eq(connectionGrants.status, "revoked"),
    )).orderBy(connectionGrants.id).for("update")).find(keepsTakenOffRefs);
    await lockConnectionAddress(tx, connection);
    const companyScoped = await companyScopedSecretIds(tx, connection.companyId, [...takenOff.keys()]);
    const added = [...takenOff.values()].filter((ref) => companyScoped.has(ref.secretId)
      && !kept?.credentialSecretRefs.some((held) => held.secretId === ref.secretId));
    if (added.length === 0) return;
    if (kept) {
      await tx.update(connectionGrants)
        .set({ credentialSecretRefs: [...kept.credentialSecretRefs, ...added], updatedAt: new Date() })
        .where(and(eq(connectionGrants.id, kept.id), eq(connectionGrants.companyId, connection.companyId)));
      return;
    }
    await tx.insert(connectionGrants).values({
      companyId: connection.companyId, connectionId: connection.id, kind: "organization",
      credentialSecretRefs: added, status: "revoked", isDefault: false, revokedAt: new Date(), providerTenant: TAKEN_OFF_REFS_GRANT,
    });
  });
}

/**
 * A request never carries `madeByConnection`: the ref schema drops it. Keep the
 * mark on a ref that names the same secret at the same path as a marked ref the
 * connection already holds, so sending a connection's refs back unchanged does
 * not lose it.
 */
export function keepConnectionMadeMarks(
  requested: ToolCredentialSecretRef[],
  current: ToolCredentialSecretRef[],
): ToolCredentialSecretRef[] {
  return requested.map((ref) => {
    const { madeByConnection: _ignored, ...rest } = ref;
    const marked = current.some((candidate) => candidate.madeByConnection === true
      && candidate.secretId === ref.secretId && candidate.configPath === ref.configPath);
    return marked ? { ...rest, madeByConnection: true as const } : rest;
  });
}

/**
 * An edit of `credentialSecretRefs` replaces the whole list. A ref the
 * connection holds at a sign-in token path, marked as naming a token its own
 * sign-in made, stays when the edit names no secret at that path, as it does
 * through an edit of the headers (`dropRemovedCredentialSecretRefs`). The
 * token stays the connection's, and the organization grant that follows the
 * connection keeps its ref, so Remove finds it and deletes it. An unmarked
 * ref the edit leaves out goes to the connection's revoked grant.
 */
export function keepOmittedSignInTokenRefs(
  requested: ToolCredentialSecretRef[],
  current: ToolCredentialSecretRef[],
): ToolCredentialSecretRef[] {
  const named = new Set(requested.map((ref) => samePath(ref.configPath)));
  return [...requested, ...current.filter((ref) => ref.madeByConnection === true
    && isConnectionOAuthTokenPath(ref.configPath) && !named.has(samePath(ref.configPath)))];
}

/**
 * Refuses an edit that would name another secret at a sign-in token path where
 * the connection holds a ref marked as naming a token its own sign-in made.
 * Its refs are the only way Remove finds such a token, and the edit would take
 * them away while the token stays. `next` is the connection's secret refs as
 * the edit would write them, after either credential list was applied. A
 * reconnect or a new sign-in changes such a token in place. An older
 * sign-in's unmarked token can still be replaced; it is then restricted
 * (`restrictConnectionTokensLeftWithoutRef`).
 */
export function assertSignInTokenRefsKept(current: ToolCredentialSecretRef[], next: ToolCredentialSecretRef[]) {
  for (const ref of current) {
    if (ref.madeByConnection !== true || !isConnectionOAuthTokenPath(ref.configPath)) continue;
    const replacement = next.find((candidate) => samePath(candidate.configPath) === samePath(ref.configPath));
    if (replacement && replacement.secretId !== ref.secretId) {
      throw unprocessable("This connection's sign-in made this credential. Reconnect the app to change it.", {
        code: "sign_in_token_replaced",
      });
    }
  }
}

/**
 * A connection's own sign-in token is named only at its own token path, by
 * that connection: the access token at `oauth.access_token` (its secret ref
 * and the header there), the refresh token at `oauth.refresh_token`. A token
 * is such when a connection or a grant names it at a token path. Named anywhere
 * else, a reconnect would find it held there and write a new token beside it,
 * while the old one stays in use.
 *
 * Refuses, before anything is written, a write whose lists name such a token
 * at any other path, on this connection or any other, and an edit that names
 * another secret at a path where this connection holds its own marked token.
 * It reads the lists the write sends, whatever the stored result would be. A
 * naming the row already holds in the same list, at the same path, is not
 * refused, so a row written before this rule can be sent back as it is.
 * `connection` is the row as read under the edit's lock, or null for a new
 * connection or grant.
 */
export async function assertSignInTokensOnlyAtTheirPaths(
  dbClient: Pick<Db, "select">,
  companyId: string,
  connection: Pick<typeof toolConnections.$inferSelect, "id" | "credentialRefs" | "credentialSecretRefs"> | null,
  sent: {
    credentialRefs?: Array<{ name: string; secretId: string }>;
    credentialSecretRefs?: Array<{ configPath: string; secretId: string }>;
  },
) {
  const naming = (list: string, path: string, secretId: string) => JSON.stringify([list, path, secretId]);
  const namings = [
    ...(sent.credentialRefs ?? []).map((ref) => ({ list: "credentialRefs", path: connectionCredentialConfigPath(ref), secretId: ref.secretId })),
    ...(sent.credentialSecretRefs ?? []).map((ref) => ({ list: "credentialSecretRefs", path: samePath(ref.configPath), secretId: ref.secretId })),
  ];
  const held = new Set(connection ? [
    ...connection.credentialRefs.map((ref) => naming("credentialRefs", connectionCredentialConfigPath(ref), ref.secretId)),
    ...connection.credentialSecretRefs.map((ref) => naming("credentialSecretRefs", samePath(ref.configPath), ref.secretId)),
  ] : []);
  const added = namings.filter((entry) => !held.has(naming(entry.list, entry.path, entry.secretId)));
  if (added.length === 0) return;
  const own = (connection?.credentialSecretRefs ?? [])
    .filter((ref) => ref.madeByConnection === true && isConnectionOAuthTokenPath(ref.configPath));
  if (added.some((entry) => own.some((ref) => samePath(ref.configPath) === entry.path && ref.secretId !== entry.secretId))) {
    throw unprocessable("This connection's sign-in made this credential. Reconnect the app to change it.", {
      code: "sign_in_token_replaced",
    });
  }
  const tokens = await findSignInTokens(dbClient, companyId, added.map((entry) => entry.secretId));
  if (added.some((entry) => (tokens.get(entry.secretId) ?? []).some((holder) =>
    holder.connectionId !== connection?.id || samePath(holder.configPath) !== entry.path))) {
    throw unprocessable("A connection's sign-in made this credential. It can be named only at its own token path on that connection.", {
      code: "sign_in_token_named_elsewhere",
    });
  }
}

/** The config paths at which a connection's own sign-in or setup writes a secret by itself, without anybody naming it. */
function isWrittenBySignIn(configPath: string) {
  return isConnectionOAuthTokenPath(configPath)
    || [CLIENT_SECRET_PATH, CLIENT_PRIVATE_KEY_PATH, CLIENT_PRIVATE_KEY_NEXT_PATH, RAILWAY_SSH_SECRET_PATH].includes(configPath);
}

/**
 * Refuses an edit that would name, at a path where the connection's own
 * sign-in writes, a company secret that something outside the connection
 * uses: the sign-in would write its next token, client secret or key into it,
 * for that other holder as well. A revoked grant or an archived connection
 * uses nothing. `current` is the row as read under the edit's lock and `next`
 * the two lists the edit would write. A naming the row already holds at that
 * path is not refused, so its lists can be sent back.
 */
export async function assertSignInWritesOwnSecrets(
  dbClient: Pick<Db, "select">,
  current: typeof toolConnections.$inferSelect,
  next: Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">,
) {
  const held = connectionOwnRefs(current);
  const added = connectionOwnRefs(next).filter((ref) => isWrittenBySignIn(ref.configPath)
    && !held.some((candidate) => candidate.secretId === ref.secretId && samePath(candidate.configPath) === samePath(ref.configPath)));
  if (added.length === 0) return;
  const secretIds = [...await companyScopedSecretIds(dbClient, current.companyId, added.map((ref) => ref.secretId))];
  const used = await findSecretConsumers(dbClient, {
    companyId: current.companyId, connectionId: current.id, secretIds, removingConnection: true, liveOnly: true,
  });
  if (used.size > 0) {
    throw unprocessable("Something else uses this secret, and this connection's sign-in would write a new value into it. Choose a secret that nothing else uses.", {
      code: "sign_in_secret_in_use",
    });
  }
}

/**
 * An edit that sends both lists asks for both. Where they name another secret
 * or another version at one header or URL credential's path, both cannot be
 * stored, and the alignment would keep one and drop the other: refuse the edit
 * before anything is written. Lists that name what the row already holds at
 * that path, sent back as they are, are not refused, so the lists `GET`
 * returns can be sent again.
 */
export function assertCredentialListsAgree(
  current: Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">,
  credentialRefs: McpConnectionCredentialRef[],
  credentialSecretRefs: ToolCredentialSecretRef[],
) {
  credentialRefs.forEach((ref, index) => {
    if (ref.placement !== "header" && ref.placement !== "url") return;
    const path = connectionCredentialConfigPath(ref);
    const secretRef = credentialSecretRefs.find((candidate) => samePath(candidate.configPath) === path);
    if (!secretRef) return;
    if (secretRef.secretId === ref.secretId && versionOf(secretRef.versionSelector) === versionOf(ref.version)) return;
    const heldHeader = current.credentialRefs.some((held) => connectionCredentialConfigPath(held) === path
      && held.secretId === ref.secretId && versionOf(held.version) === versionOf(ref.version));
    const heldRef = current.credentialSecretRefs.some((held) => samePath(held.configPath) === path
      && held.secretId === secretRef.secretId && versionOf(held.versionSelector) === versionOf(secretRef.versionSelector));
    if (heldHeader && heldRef) return;
    throw unprocessable("The headers and the secret refs this edit sends name different secrets or versions for one credential. Send the same secret and version in both, or send one list.", {
      code: "credential_lists_disagree", field: "credentialRefs", index,
    });
  });
}

/**
 * A shared connection's header or URL credential has a secret ref at its config
 * path naming the same secret. When an edit of `credentialRefs` removes that
 * credential or moves it to another path, the ref at the old path goes with
 * it. A ref at a path no removed credential used, or naming another secret, is
 * one the operator added and stays. So does a sign-in token's ref: a sign-in
 * writes its access token both as a header at `oauth.access_token` and as the
 * secret ref there, and an edit of the headers alone leaves the connection's
 * sign-in as it was, as an edit that does not name `credentialSecretRefs`
 * always did. Its refs keep the token the connection's, for removal to find.
 */
export function dropRemovedCredentialSecretRefs(
  current: Pick<typeof toolConnections.$inferSelect, "credentialRefs" | "credentialSecretRefs">,
  nextCredentialRefs: McpConnectionCredentialRef[],
): ToolCredentialSecretRef[] {
  const kept = new Set(nextCredentialRefs.map((ref) => connectionCredentialConfigPath(ref)));
  const removed = current.credentialRefs
    .filter((ref) => (ref.placement === "header" || ref.placement === "url") && !kept.has(connectionCredentialConfigPath(ref)))
    .map((ref) => ({ configPath: connectionCredentialConfigPath(ref), secretId: ref.secretId }));
  return current.credentialSecretRefs.filter((ref) => isConnectionOAuthTokenPath(ref.configPath) || !removed.some((gone) =>
    gone.configPath === samePath(ref.configPath) && gone.secretId === ref.secretId));
}

function defaultGrantSecretRefs(
  connection: typeof toolConnections.$inferSelect,
  grantRefs: ToolCredentialSecretRef[],
) {
  const own = atTheirHeadersPaths(connection.credentialSecretRefs, connection.credentialRefs);
  // An edit under another policy can leave a key in the headers alone. What the
  // grant holds for such a header stays, as long as the header names it.
  return [...own, ...grantRefs.filter((ref) => !own.some((candidate) => samePath(candidate.configPath) === samePath(ref.configPath))
    && (isRailwayConnection(connection) && ref.configPath === RAILWAY_SSH_SECRET_PATH
      || connection.credentialRefs.some((header) => (header.placement === "header" || header.placement === "url")
        && connectionCredentialConfigPath(header) === samePath(ref.configPath) && header.secretId === ref.secretId)))];
}

type SharedCredentialRefs = {
  credentialRefs: McpConnectionCredentialRef[];
  credentialSecretRefs: ToolCredentialSecretRef[];
};

/**
 * Decides, once, which secret and which version of it are current at each
 * header or URL credential of a shared connection. Every reader must take that
 * one version: an agent's call takes it from the default organization grant,
 * which copies the connection's `credentialSecretRefs`; the catalog refresh and
 * health check take it from `credentialRefs`; and a company binding holds one
 * secret per config path. So both lists must name the same secret and version
 * at that path.
 *
 * `chosen` is the list this write names. Where the two lists name different
 * secrets, or different versions of one secret, at one path, the chosen list's
 * secret and version are current and the other list follows them. A secret
 * ref at one path with a header or URL credential, by its bare name or its
 * qualified path, is stored at the credential's path, the one every reader
 * matches. A header or URL credential whose path has no secret ref gets one:
 * the ref `locked` (the connection's secret refs as the write read them) holds
 * at that path for the same secret, so a pinned version an edit left out
 * stays pinned, or else one at the credential's own version. Where the edit
 * changed that header credential's version (`lockedCredentialRefs`, the
 * row's headers as the write read them, hold it at another one), the version
 * it sent is what it asked for, and the ref takes it. Only a company secret
 * is made current here: an organization grant never carries a personal one.
 */
export async function alignSharedCredentialRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  refs: SharedCredentialRefs,
  chosen: keyof SharedCredentialRefs,
  locked: ToolCredentialSecretRef[] = [],
  lockedCredentialRefs?: McpConnectionCredentialRef[],
): Promise<SharedCredentialRefs> {
  const placed = refs.credentialRefs.filter((ref) => ref.placement === "header" || ref.placement === "url");
  if (placed.length === 0) return refs;
  const companyScoped = new Set((await dbClient
    .select({ id: companySecrets.id })
    .from(companySecrets)
    .where(and(
      eq(companySecrets.companyId, companyId),
      eq(companySecrets.scope, "company"),
      inArray(companySecrets.id, [...new Set([...placed, ...refs.credentialSecretRefs].map((ref) => ref.secretId))]),
    ))).map((row) => row.id));
  const credentialSecretRefs = [...refs.credentialSecretRefs];
  const credentialRefs = refs.credentialRefs.map((ref) => {
    if (ref.placement !== "header" && ref.placement !== "url") return ref;
    const configPath = connectionCredentialConfigPath(ref);
    // A secret ref names this credential at its config path or at a bare
    // form of it; it is stored at the config path, which the readers match.
    const index = credentialSecretRefs.findIndex((candidate) => samePath(candidate.configPath) === configPath);
    const found = credentialSecretRefs[index];
    if (found && found.configPath !== configPath) credentialSecretRefs[index] = { ...found, configPath };
    const secretRef = credentialSecretRefs[index];
    if (!secretRef) {
      if (!companyScoped.has(ref.secretId)) return ref;
      const kept = locked.find((candidate) => samePath(candidate.configPath) === configPath && candidate.secretId === ref.secretId);
      const versionChanged = lockedCredentialRefs !== undefined && !lockedCredentialRefs.some((held) =>
        connectionCredentialConfigPath(held) === configPath && held.secretId === ref.secretId && versionOf(held.version) === versionOf(ref.version));
      if (kept && versionChanged) {
        credentialSecretRefs.push({ ...kept, configPath, versionSelector: ref.version ?? "latest" });
        return ref;
      }
      if (kept) {
        credentialSecretRefs.push({ ...kept, configPath });
        return { ...ref, version: kept.versionSelector ?? "latest" };
      }
      credentialSecretRefs.push({ secretId: ref.secretId, versionSelector: ref.version ?? "latest", configPath, required: true });
      return ref;
    }
    if (secretRef.secretId === ref.secretId
      && (secretRef.versionSelector ?? "latest") === (ref.version ?? "latest")) return ref;
    if (chosen === "credentialSecretRefs")
      return companyScoped.has(secretRef.secretId)
        ? { ...ref, secretId: secretRef.secretId, version: secretRef.versionSelector ?? "latest" }
        : ref;
    if (companyScoped.has(ref.secretId)) {
      // The connection did not make a secret named by this edit, so a ref that
      // now names another secret loses the mark.
      const { madeByConnection: _ignored, ...rest } = secretRef;
      credentialSecretRefs[index] = secretRef.secretId === ref.secretId
        ? { ...secretRef, versionSelector: ref.version ?? "latest" }
        : { ...rest, secretId: ref.secretId, versionSelector: ref.version ?? "latest" };
    }
    return ref;
  });
  return { credentialRefs, credentialSecretRefs };
}

/**
 * The credentials a connection goes on with when it becomes the company's: an
 * organization grant carries company secrets only, so a header or URL
 * credential that names a person's own secret, and that secret's ref, are left
 * out. Every other credential stays.
 */
export async function onlySharedCredentialRefs(
  dbClient: Pick<Db, "select">,
  companyId: string,
  refs: SharedCredentialRefs,
): Promise<SharedCredentialRefs> {
  const shared = await companyScopedSecretIds(dbClient, companyId, [...refs.credentialRefs, ...refs.credentialSecretRefs].map((ref) => ref.secretId));
  return {
    credentialRefs: refs.credentialRefs.filter((ref) => shared.has(ref.secretId)),
    credentialSecretRefs: refs.credentialSecretRefs.filter((ref) => shared.has(ref.secretId)),
  };
}

export function createOrganizationGrantStore(db: Db) {
  async function ensureDefaultOrganizationGrant(
    connection: typeof toolConnections.$inferSelect,
    dbClient: ToolAccessMutationDb & Pick<Db, "transaction"> = db,
    onMutation?: (mutation: {
      previous: typeof connectionGrants.$inferSelect | null;
      current: typeof connectionGrants.$inferSelect;
    }) => void,
    /**
     * Scope provenance from the authorization that just completed, for the callers that have
     * one. The default organization grant is created before OAuth has issued any credentials,
     * so without this the grants API reads back a shared identity whose scope has no source
     * and no over-grant warning — while the connection record carries both.
     *
     * Scope provenance includes its consent timestamp. The shared grant takes its credential lifecycle from the
     * connection, and writing `accessTokenExpiresAt` here would make an expired connection
     * look fresh to the refresh-due check and skip the reconnect prompt.
     */
    oauthProvenance?: {
      scopes: string[];
      scopeSource: "provider" | "requested_fallback";
      unrequestedScopes: string[];
      requestedScopes: string[];
    },
  ) {
    const providerTenantWithOauth = (
      current: (typeof connectionGrants.$inferSelect)["providerTenant"],
    ) =>
      oauthProvenance
        ? {
            ...(current ?? {}),
            oauth: {
              ...(current?.oauth ?? {}),
              scopes: oauthProvenance.scopes,
              scopeSource: oauthProvenance.scopeSource,
              unrequestedScopes: oauthProvenance.unrequestedScopes,
              requestedScopes: oauthProvenance.requestedScopes,
              consentedAt: new Date().toISOString(),
            },
          }
        : current;
    return dbClient.transaction(async (tx) => {
      const [existing] = await tx
        .select()
        .from(connectionGrants)
        .where(
          and(
            eq(connectionGrants.companyId, connection.companyId),
            eq(connectionGrants.connectionId, connection.id),
            eq(connectionGrants.kind, "organization"),
            eq(connectionGrants.isDefault, true),
          ),
        )
        .limit(1)
        .for("update");
      // The caller read the connection before this lock: an edit may have
      // replaced or taken off its key since, at the same address. The grant
      // takes the refs the locked row names.
      const current = (await lockConnectionAddress(tx, connection)) ?? connection;
      if (existing) {
        // OAuth connections create their organization grant before the browser
        // callback has issued any credentials. Reconnects can rotate those
        // credentials later as well. Keep the execution grant synchronized with
        // the connection so the gateway projects the current secrets instead of
        // sending an unauthenticated request after an apparently successful
        // setup. Reconnecting is also the explicit recovery path for a revoked
        // shared identity, so it is correct to reactivate that default grant here.
        const [updated] = await tx
          .update(connectionGrants)
          .set({
            credentialSecretRefs: defaultGrantSecretRefs(current, existing.credentialSecretRefs),
            ...(oauthProvenance
              ? { providerTenant: providerTenantWithOauth(existing.providerTenant) }
              : {}),
            status: "active",
            revokedAt: null,
            revokedByAgentId: null,
            revokedByUserId: null,
            updatedAt: new Date(),
          })
          .where(and(eq(connectionGrants.id, existing.id), eq(connectionGrants.companyId, connection.companyId)))
          .returning();
        if (!updated)
          throw new Error("Failed to update default connection grant");
        onMutation?.({ previous: existing, current: updated });
        return updated;
      }
      const [created] = await tx
        .insert(connectionGrants)
        .values({
          companyId: connection.companyId,
          connectionId: connection.id,
          kind: "organization",
          credentialSecretRefs: current.credentialSecretRefs,
          ...(oauthProvenance
            ? { providerTenant: providerTenantWithOauth(null) }
            : {}),
          status: "active",
          isDefault: true,
        })
        .returning();
      if (!created) throw new Error("Failed to create default connection grant");
      onMutation?.({ previous: null, current: created });
      return created;
    });
  }
  return ensureDefaultOrganizationGrant;
}
