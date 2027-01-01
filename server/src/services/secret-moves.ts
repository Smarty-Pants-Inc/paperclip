import { and, asc, desc, eq, gte, lte, ne, or, sql, type AnyColumn } from "drizzle-orm";
import {
  chatSlackManagerGrants,
  chatSlackRegistrations,
  companyObservability,
  companySecretBindings,
  companySecretMoves,
  companySecrets,
  companySecretVersions,
  connectionGrants,
  grokBotRoutines,
  managedAgentProfiles,
  secretAccessEvents,
  tailscaleConnections,
  toolConnections,
  type Db,
} from "@paperclipai/db";
import {
  aiConnectionMetadataSchema,
  SECRET_MOVE_PROVIDER,
  type SecretMove,
  type SecretMoveConsumer,
} from "@paperclipai/shared";
import { withAccountHomeSecretMutationLock } from "@paperclipai/adapter-codex-local/server";
import { conflict, forbidden, HttpError, notFound, unprocessable } from "../errors.js";
import { ONEPASSWORD_REFUSALS, prepareOnePasswordPointerVersion } from "../secrets/onepassword-provider.js";
import { verifyPointerField } from "../secrets/onepassword-verify.js";
import { logActivity } from "./activity-log.js";
import {
  requestHeldNativeConfigurationEndForTargets,
  type HeldNativeConfigurationTarget,
} from "./native-runtime/held-native-turn.js";

/**
 * Switches one company secret, in place, from Paperclip's own store to the 1Password field that holds the same value.
 * The secret keeps its id, so everything that names it goes on. The old version is switched off and stays stored, and
 * the way back makes a copy of it current again. A signed-in person does each step.
 */

type DbTransaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type Reader = Pick<Db | DbTransaction, "select">;
type MoveRow = typeof companySecretMoves.$inferSelect;
type Actor = { userId: string };

const LOCAL_PROVIDER = "local_encrypted";
/** A place that read the secret within this many days before the move is saved on it, also when nothing binds it there. */
const RECENT_READER_DAYS = 7;

const CHANGED = "The secret changed while it was being switched. Nothing was switched. Try again.";

function consumerKey(consumer: { consumerType: string; consumerId: string; configPath: string | null }) {
  return JSON.stringify([consumer.consumerType, consumer.consumerId, consumer.configPath]);
}

function isUniqueViolation(error: unknown) {
  const failure = error as { code?: string; cause?: { code?: string } };
  return (failure?.cause?.code ?? failure?.code) === "23505";
}

/**
 * Refuses a secret that a connection uses, except the API key of an AI account: Paperclip only reads that one. It saves
 * an account's sign-in, and other connections' tokens, again whenever it renews them, which a 1Password field can't take.
 * Returns whether an AI account holds the secret.
 */
async function assertConnectionsOnlyRead(reader: Reader, companyId: string, secretId: string): Promise<boolean> {
  const names = (refs: AnyColumn) =>
    sql`exists (select 1 from jsonb_array_elements(${refs}) as ref where ref->>'secretId' = ${secretId})`;
  const connection = { purpose: toolConnections.connectionPurpose, config: toolConnections.config };
  const holders = [
    ...await reader.select({ ...connection, refs: toolConnections.credentialSecretRefs, otherRefs: toolConnections.credentialRefs })
      .from(toolConnections)
      .where(and(eq(toolConnections.companyId, companyId), or(names(toolConnections.credentialSecretRefs), names(toolConnections.credentialRefs)))),
    ...(await reader.select({ ...connection, refs: connectionGrants.credentialSecretRefs })
      .from(connectionGrants).innerJoin(toolConnections, eq(toolConnections.id, connectionGrants.connectionId))
      .where(and(eq(connectionGrants.companyId, companyId), names(connectionGrants.credentialSecretRefs))))
      .map((grant) => ({ ...grant, otherRefs: [] })),
  ];
  for (const holder of holders) {
    const metadata = aiConnectionMetadataSchema.safeParse(holder.config.ai);
    const aiAccount = holder.purpose === "ai" && metadata.success
      && !holder.otherRefs.some((ref) => ref.secretId === secretId)
      && holder.refs.every((ref) => ref.secretId !== secretId || ref.configPath === "ai.credential");
    if (!aiAccount) {
      throw unprocessable("A connection uses this secret. Link the 1Password field as a secret of its own and choose that one in the connection.", {
        code: "secret_move_connection_credential",
      });
    }
    if (metadata.data.method !== "api_key") {
      throw unprocessable("Paperclip renews this sign-in and saves it again, which it can't do in 1Password.", {
        code: "secret_move_renewed_sign_in",
      });
    }
  }
  return holders.length > 0;
}

/** Features that hold a secret by its id and save it themselves. A move can't list their reads. */
async function holdersByIdAlone(reader: Reader, secretId: string) {
  const holders: Array<[string, Promise<unknown[]>]> = [
    ["observability", reader.select({ id: companyObservability.companyId }).from(companyObservability)
      .where(eq(companyObservability.credentialsSecretId, secretId)).limit(1)],
    ["tailscale", reader.select({ id: tailscaleConnections.companyId }).from(tailscaleConnections)
      .where(eq(tailscaleConnections.secretId, secretId)).limit(1)],
    ["grok_routine", reader.select({ id: grokBotRoutines.id }).from(grokBotRoutines)
      .where(eq(grokBotRoutines.secretId, secretId)).limit(1)],
    ["managed_agent_profile", reader.select({ id: managedAgentProfiles.id }).from(managedAgentProfiles)
      .where(eq(managedAgentProfiles.apiKeySecretId, secretId)).limit(1)],
    ["slack_registration", reader.select({ id: chatSlackRegistrations.endpointId }).from(chatSlackRegistrations)
      .where(sql`exists (select 1 from jsonb_each_text(${chatSlackRegistrations.secretIds}) as ref where ref.value = ${secretId})`).limit(1)],
    ["slack_manager_grant", reader.select({ id: chatSlackManagerGrants.id }).from(chatSlackManagerGrants)
      .where(or(eq(chatSlackManagerGrants.accessSecretId, secretId), eq(chatSlackManagerGrants.refreshSecretId, secretId))).limit(1)],
  ];
  const found = await Promise.all(holders.map(async ([kind, rows]) => (await rows).length > 0 ? [kind] : []));
  return found.flat();
}

/** Every check that needs no call to 1Password. Inside the switch it runs again, with the secret's row locked. */
async function inspect(reader: Reader, companyId: string, secretId: string, lock = false) {
  const query = reader.select().from(companySecrets)
    .where(and(eq(companySecrets.id, secretId), eq(companySecrets.companyId, companyId)));
  const [secret] = await (lock ? query.for("update") : query);
  if (!secret || secret.scope !== "company" || secret.status === "deleted") throw notFound("Secret not found");
  if (secret.status !== "active") throw unprocessable("Only an active secret can be switched to 1Password.", { code: "secret_move_inactive" });
  if (secret.provider !== LOCAL_PROVIDER || secret.managedMode !== "paperclip_managed") {
    throw unprocessable("Only a secret in Paperclip's own store can be switched to 1Password.", { code: "secret_move_not_local" });
  }
  const aiAccountKey = await assertConnectionsOnlyRead(reader, companyId, secretId);
  // `connection_oauth` also marks a key that only its connection may read. On an AI account's API key it stays as it is.
  if (secret.systemPurpose && !(aiAccountKey && secret.systemPurpose === "connection_oauth")) {
    throw unprocessable("Paperclip saves this secret itself, so it can't be switched to 1Password.", { code: "secret_move_system_owned" });
  }
  const heldBy = await holdersByIdAlone(reader, secretId);
  if (heldBy.length > 0) {
    throw unprocessable("A feature that saves this secret itself uses it, so it can't be switched to 1Password.", {
      code: "secret_move_held_elsewhere", heldBy,
    });
  }
  const bindings = await reader.select({
    consumerType: companySecretBindings.targetType,
    consumerId: companySecretBindings.targetId,
    configPath: companySecretBindings.configPath,
    versionSelector: companySecretBindings.versionSelector,
  }).from(companySecretBindings)
    .where(and(eq(companySecretBindings.companyId, companyId), eq(companySecretBindings.secretId, secretId)))
    .orderBy(asc(companySecretBindings.targetType), asc(companySecretBindings.targetId), asc(companySecretBindings.configPath));
  const pinned = bindings.filter((binding) => binding.versionSelector !== "latest");
  if (pinned.length > 0) {
    throw unprocessable("This secret is used somewhere at a fixed version. 1Password has only the latest value.", {
      code: "secret_move_pinned_version", consumers: pinned,
    });
  }
  const [version] = await reader.select().from(companySecretVersions)
    .where(and(eq(companySecretVersions.secretId, secretId), eq(companySecretVersions.version, secret.latestVersion)));
  if (!version || version.status !== "current" || version.revokedAt) {
    throw unprocessable("The secret's latest version is not in use.", { code: "secret_move_version_inactive" });
  }
  return { secret, version, bindings };
}

/** Turns that wait with the former version end, as after a rotation, and the next one reads the version in use. */
async function endHeldTurns(tx: DbTransaction, companyId: string, secretId: string) {
  const bindings = await tx.select({ targetType: companySecretBindings.targetType, targetId: companySecretBindings.targetId })
    .from(companySecretBindings)
    .where(and(eq(companySecretBindings.companyId, companyId), eq(companySecretBindings.secretId, secretId)));
  await requestHeldNativeConfigurationEndForTargets(tx as unknown as Db, bindings.flatMap(({ targetType, targetId }): HeldNativeConfigurationTarget[] =>
    targetType === "environment" || targetType === "project" || targetType === "agent" ? [{ targetType, targetId, companyId }] : []));
}

export function secretMoveService(db: Db) {
  /** One change of the company's secrets at a time: a rotation takes the same lock. */
  const change = <T>(companyId: string, apply: (tx: DbTransaction) => Promise<T>) =>
    withAccountHomeSecretMutationLock(undefined, companyId, () => db.transaction(apply));

  async function lockMove(tx: DbTransaction, companyId: string, moveId: string) {
    const [move] = await tx.select().from(companySecretMoves)
      .where(and(eq(companySecretMoves.id, moveId), eq(companySecretMoves.companyId, companyId))).for("update");
    if (!move) throw notFound("Secret move not found");
    return move;
  }

  /** The move with, for each place, its first recorded read of the version in use. */
  async function describe(move: MoveRow): Promise<SecretMove> {
    const versionInUse = move.rollbackVersion ?? move.pointerVersion;
    const since = (move.rolledBackAt ?? move.createdAt).toISOString();
    const event = secretAccessEvents;
    const reads = await db.execute<{ place: number; readAt: string }>(sql`
      select saved.place::int as "place", first_read.created_at as "readAt"
      from jsonb_array_elements(${JSON.stringify(move.consumers)}::jsonb) with ordinality as saved(consumer, place)
      cross join lateral (
        select ${event.createdAt} from ${event}
        where ${event.companyId} = ${move.companyId} and ${event.secretId} = ${move.secretId}
          and ${event.createdAt} >= ${since}::timestamptz and ${event.version} >= ${versionInUse}
          and ${event.provider} = ${move.rolledBackAt ? LOCAL_PROVIDER : SECRET_MOVE_PROVIDER} and ${event.outcome} = 'success'
          and ${event.consumerType} = saved.consumer->>'consumerType' and ${event.consumerId} = saved.consumer->>'consumerId'
          and ${event.configPath} is not distinct from saved.consumer->>'configPath'
        order by ${event.createdAt} limit 1
      ) as first_read`);
    const readAt = new Map([...reads].map((read) => [read.place - 1, new Date(read.readAt).toISOString()]));
    const consumers = move.consumers.map(({ confirmed, ...consumer }, place) => {
      const current = confirmed?.version === versionInUse ? confirmed : null;
      return { ...consumer, readAt: readAt.get(place) ?? null, confirmedAt: current?.at ?? null, confirmedByUserId: current?.userId ?? null };
    });
    return {
      id: move.id,
      companyId: move.companyId,
      secretId: move.secretId,
      status: move.rolledBackAt ? "rolled_back" : "switched",
      providerConfigId: move.toProviderConfigId,
      externalRef: move.toExternalRef,
      localVersion: move.localVersion,
      pointerVersion: move.pointerVersion,
      rollbackVersion: move.rollbackVersion,
      versionInUse,
      consumers,
      allConsumersChecked: consumers.every((consumer) => consumer.readAt || consumer.confirmedAt),
      startedByUserId: move.startedByUserId,
      createdAt: move.createdAt,
      rolledBackAt: move.rolledBackAt,
      rolledBackByUserId: move.rolledBackByUserId,
      rollbackReason: move.rollbackReason,
    };
  }

  async function recentReaders(companyId: string, secretId: string): Promise<SecretMoveConsumer[]> {
    const since = new Date(Date.now() - RECENT_READER_DAYS * 24 * 60 * 60 * 1000);
    const readers = await db.selectDistinct({
      consumerType: secretAccessEvents.consumerType,
      consumerId: secretAccessEvents.consumerId,
      configPath: secretAccessEvents.configPath,
    }).from(secretAccessEvents).where(and(
      eq(secretAccessEvents.companyId, companyId), eq(secretAccessEvents.secretId, secretId),
      eq(secretAccessEvents.outcome, "success"), gte(secretAccessEvents.createdAt, since),
    )).orderBy(asc(secretAccessEvents.consumerType), asc(secretAccessEvents.consumerId), asc(secretAccessEvents.configPath));
    return readers.map((reader) => ({ kind: "recent_reader", ...reader }));
  }

  async function rollBack(companyId: string, moveId: string, reason: string | null, actor: Actor): Promise<SecretMove> {
    const [found] = await db.select({ secretId: companySecretMoves.secretId }).from(companySecretMoves)
      .where(and(eq(companySecretMoves.id, moveId), eq(companySecretMoves.companyId, companyId)));
    if (!found) throw notFound("Secret move not found");
    const rolledBack = await change(companyId, async (tx) => {
      const [secret] = await tx.select().from(companySecrets).where(eq(companySecrets.id, found.secretId)).for("update");
      if (!secret || secret.status === "deleted") throw notFound("Secret not found");
      const move = await lockMove(tx, companyId, moveId);
      if (move.rolledBackAt) throw conflict("This secret already uses its old value again.", { code: "secret_move_rolled_back" });
      const [local] = await tx.select().from(companySecretVersions)
        .where(and(eq(companySecretVersions.secretId, secret.id), eq(companySecretVersions.version, move.localVersion)));
      if (!local || local.revokedAt || secret.latestVersion !== move.pointerVersion) {
        throw conflict("The secret changed after it was switched to 1Password, so its old value can't be used again.", { code: "secret_move_changed" });
      }
      const rollbackVersion = move.pointerVersion + 1;
      await tx.update(companySecretVersions).set({ status: "disabled" })
        .where(and(eq(companySecretVersions.secretId, secret.id), eq(companySecretVersions.version, move.pointerVersion)));
      await tx.insert(companySecretVersions).values({
        secretId: secret.id,
        version: rollbackVersion,
        material: local.material,
        valueSha256: local.valueSha256,
        fingerprintSha256: local.fingerprintSha256,
        providerVersionRef: local.providerVersionRef,
        status: "current",
        createdByUserId: actor.userId,
      });
      await tx.update(companySecrets).set({
        provider: LOCAL_PROVIDER,
        providerConfigId: move.fromProviderConfigId,
        managedMode: "paperclip_managed",
        externalRef: null,
        latestVersion: rollbackVersion,
        updatedAt: new Date(),
      }).where(eq(companySecrets.id, secret.id));
      const [updated] = await tx.update(companySecretMoves).set({
        rollbackVersion, rolledBackAt: sql`now()`, rolledBackByUserId: actor.userId, rollbackReason: reason,
      }).where(eq(companySecretMoves.id, move.id)).returning();
      await endHeldTurns(tx, companyId, secret.id);
      await logActivity(tx as unknown as Db, {
        companyId, actorType: "user", actorId: actor.userId, action: "secret.move_rolled_back", entityType: "secret", entityId: secret.id,
        details: { moveId: move.id, pointerVersion: move.pointerVersion, version: rollbackVersion, reason },
      });
      return updated!;
    });
    return describe(rolledBack);
  }

  /** Once more, now through the secret itself. If 1Password no longer gives the same value, the old one is used again. */
  async function assertStillSame(move: MoveRow, valueSha256: string, actor: Actor) {
    let refusal: HttpError;
    try {
      const field = await verifyPointerField({ companyId: move.companyId, secretId: move.secretId }, db);
      if (field.sha256 === valueSha256) return;
      refusal = conflict("The 1Password field changed during the switch.", { code: "secret_move_value_differs" });
    } catch (error) {
      if (!(error instanceof HttpError)) throw error;
      refusal = error;
    }
    await rollBack(move.companyId, move.id, refusal.message, actor);
    throw new HttpError(refusal.status, `${refusal.message} The secret uses its old value again.`, {
      ...(refusal.details as Record<string, unknown> | undefined), moveId: move.id,
    });
  }

  async function start(
    companyId: string,
    secretId: string,
    pointer: { providerConfigId: string; externalRef: string },
    actor: Actor,
  ): Promise<SecretMove> {
    const before = await inspect(db, companyId, secretId);
    const field = await verifyPointerField({ companyId, secretId, pointer }, db);
    if (field.carriesServiceTags) {
      throw forbidden(ONEPASSWORD_REFUSALS.serviceTagged, { code: "access_denied", provider: SECRET_MOVE_PROVIDER });
    }
    if (field.sha256 !== before.version.valueSha256) {
      throw unprocessable("The 1Password field doesn't hold the same value as this secret. Nothing was switched.", {
        code: "secret_move_value_differs",
      });
    }
    const readers = await recentReaders(companyId, secretId);
    const prepared = prepareOnePasswordPointerVersion(field.ids);
    const move = await change(companyId, async (tx) => {
      const { secret, version, bindings } = await inspect(tx, companyId, secretId, true);
      // The digest was compared with this version's.
      if (version.id !== before.version.id) throw conflict(CHANGED, { code: "secret_move_changed" });
      const [taken] = await tx.select({ id: companySecrets.id }).from(companySecrets).where(and(
        eq(companySecrets.companyId, companyId), eq(companySecrets.provider, SECRET_MOVE_PROVIDER),
        eq(companySecrets.externalRef, prepared.externalRef!), ne(companySecrets.status, "deleted"),
      ));
      if (taken) {
        throw conflict(`Secret ${taken.id} is already linked to this 1Password field. Use that one, or remove it first.`, {
          code: "secret_move_field_taken", existingSecretId: taken.id,
        });
      }
      const pointerVersion = secret.latestVersion + 1;
      // A switched-off version is refused before any provider is asked for it.
      await tx.update(companySecretVersions).set({ status: "disabled" })
        .where(and(eq(companySecretVersions.secretId, secretId), lte(companySecretVersions.version, secret.latestVersion)));
      await tx.insert(companySecretVersions).values({
        secretId,
        version: pointerVersion,
        material: prepared.material,
        valueSha256: prepared.valueSha256,
        fingerprintSha256: prepared.fingerprintSha256 ?? prepared.valueSha256,
        providerVersionRef: null,
        status: "current",
        createdByUserId: actor.userId,
      });
      // `aiSessionEpoch` and `lastRotatedAt` stay: the value is the same, so conversations with an AI account go on.
      await tx.update(companySecrets).set({
        provider: SECRET_MOVE_PROVIDER,
        providerConfigId: pointer.providerConfigId,
        managedMode: "external_reference",
        externalRef: prepared.externalRef,
        latestVersion: pointerVersion,
        updatedAt: new Date(),
      }).where(eq(companySecrets.id, secretId));
      const consumers = [...new Map([
        ...readers,
        ...bindings.map(({ versionSelector: _latest, ...binding }): SecretMoveConsumer => ({ kind: "binding", ...binding })),
      ].map((consumer) => [consumerKey(consumer), consumer])).values()];
      const [created] = await tx.insert(companySecretMoves).values({
        companyId,
        secretId,
        fromProviderConfigId: secret.providerConfigId,
        toProviderConfigId: pointer.providerConfigId,
        toExternalRef: prepared.externalRef!,
        localVersion: secret.latestVersion,
        pointerVersion,
        consumers,
        startedByUserId: actor.userId,
      }).returning();
      await endHeldTurns(tx, companyId, secretId);
      await logActivity(tx as unknown as Db, {
        companyId, actorType: "user", actorId: actor.userId, action: "secret.moved", entityType: "secret", entityId: secretId,
        details: { moveId: created!.id, provider: SECRET_MOVE_PROVIDER, localVersion: secret.latestVersion, version: pointerVersion },
      });
      return created!;
    }).catch((error: unknown) => {
      // A link or another move of the same field, or a version written without the lock, came first.
      throw isUniqueViolation(error) ? conflict(CHANGED, { code: "secret_move_changed" }) : error;
    });
    await assertStillSame(move, before.version.valueSha256, actor);
    return describe(move);
  }

  /** A person has seen that this place works with the version in use, for example one that leaves no record of its read. */
  async function confirmConsumer(
    companyId: string,
    moveId: string,
    target: { consumerType: string; consumerId: string; configPath: string | null },
    actor: Actor,
  ): Promise<SecretMove> {
    const updated = await db.transaction(async (tx) => {
      const move = await lockMove(tx, companyId, moveId);
      const key = consumerKey(target);
      if (!move.consumers.some((consumer) => consumerKey(consumer) === key)) throw notFound("This move has no such place");
      const confirmed = { version: move.rollbackVersion ?? move.pointerVersion, at: new Date().toISOString(), userId: actor.userId };
      const [saved] = await tx.update(companySecretMoves)
        .set({ consumers: move.consumers.map((consumer) => consumerKey(consumer) === key ? { ...consumer, confirmed } : consumer) })
        .where(eq(companySecretMoves.id, moveId)).returning();
      await logActivity(tx as unknown as Db, {
        companyId, actorType: "user", actorId: actor.userId, action: "secret.move_consumer_confirmed", entityType: "secret", entityId: move.secretId,
        details: { moveId, version: confirmed.version, ...target },
      });
      return saved!;
    });
    return describe(updated);
  }

  /** The secret's moves, the newest first. */
  async function list(companyId: string, secretId: string): Promise<SecretMove[]> {
    const moves = await db.select().from(companySecretMoves)
      .where(and(eq(companySecretMoves.companyId, companyId), eq(companySecretMoves.secretId, secretId)))
      .orderBy(desc(companySecretMoves.createdAt));
    return Promise.all(moves.map(describe));
  }

  return { start, rollBack, confirmConsumer, list };
}
