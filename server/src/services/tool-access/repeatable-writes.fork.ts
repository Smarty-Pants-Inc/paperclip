import { isDeepStrictEqual } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { toolConnections, type Db } from "@paperclipai/db";
import { connectionCredentialConfigPath } from "@paperclipai/shared";
import { forbidden } from "../../errors.js";
import { logActivityAfterCommit } from "../activity-log.js";
import type { ConnectionManagementContext } from "../connection-management.js";
import { REPEATABLE_WRITES_REMOVED, REPEATABLE_WRITES_RESTORED, REPEATABLE_WRITES_SET, writesAreRepeatable } from "../repeatable-writes-mark.fork.js";
import type { ActorInfo } from "./types.js";

/*
 * Who may set the mark `config.repeatableWrites: true`, and what takes it away. What it does is in repeatable-writes-mark.fork.ts.
 * The person vouches for one server and one account. Whoever changes either takes the mark away, and only a person sets it again.
 */
type Transaction = Pick<Db, "select" | "insert" | "update" | "transaction">;
type Row = typeof toolConnections.$inferSelect;
type Config = Record<string, unknown>;
type Settings = { config: Config; transportConfig: Config };
type Reason = "settings" | "new_key" | "new_setup" | "new_sign_in" | "setup_failed";

const ADDRESS_FIELDS = ["url", "endpoint", "remoteUrl", "sourceTemplateKey"];

/** Signed in at the board. A key doesn't tell who made it or who holds it, and a request out of a run is an agent's. */
export function isPersonAtTheBoard(actor: { type: string; runId?: string | null; source?: string | null } | undefined) {
  return actor?.type === "board" && !actor.runId && ["session", "cloud_tenant", "local_implicit"].includes(actor.source ?? "");
}

/** Refuses the whole request when somebody else sets the mark, changes it, or puts another server under it. */
function assertRepeatableWritesByPerson(before: Settings, after: Settings, marked: boolean, asked: boolean | undefined) {
  // The gateway reads `config`. `transportConfig` may repeat what either of the two held.
  const kept = (field: string) => isDeepStrictEqual(after.config[field], before.config[field])
    && [before.config[field], before.transportConfig[field]].some(value => isDeepStrictEqual(after.transportConfig[field], value));
  // A setting that no person has made doesn't count, so whoever may configure the connection can drop it.
  const dropped = !marked && [after.config, after.transportConfig].every(config => config.repeatableWrites === undefined);
  if ((asked === undefined || asked === marked) && (dropped || kept("repeatableWrites")) && (!marked || ADDRESS_FIELDS.every(kept))) return;
  throw forbidden("Only a person signed in at the board can mark a connection's writes as repeatable, change that mark, or give a marked "
    + "connection another address. Nothing was changed. To save the rest, send `repeatableWrites` and the address as they are stored.",
  { code: "repeatable_writes_person_only" });
}

/** One line in the activity log, in the transaction that sets the mark or takes it away. The mark counts only with it. */
export async function logRepeatableWrites(tx: Transaction, connection: Pick<Row, "id" | "companyId">, set: boolean, reason: Reason, actor?: ActorInfo) {
  await logActivityAfterCommit(tx, {
    companyId: connection.companyId,
    ...(actor?.managementContext?.audit ?? { actorType: actor?.actorType ?? "system", actorId: actor?.actorId ?? "system" }),
    action: !set ? REPEATABLE_WRITES_REMOVED : reason === "setup_failed" ? REPEATABLE_WRITES_RESTORED : REPEATABLE_WRITES_SET,
    entityType: "tool_connection", entityId: connection.id, details: { reason },
  });
}

const withMark = ({ repeatableWrites: _old, ...rest }: Config, mark: unknown): Config =>
  mark === undefined ? rest : { ...rest, repeatableWrites: mark };

/** These settings with the mark as `row` has it. */
export const withRepeatableWritesOf = (row: Settings, next: Settings): Settings => ({
  config: withMark(next.config, row.config.repeatableWrites), transportConfig: withMark(next.transportConfig, row.config.repeatableWrites),
});

/** For a new connection: only a person may give it the mark. Returns whether it has one, for its line. */
export function newConnectionIsMarked(context: ConnectionManagementContext | undefined, settings: Settings): boolean {
  if (!isPersonAtTheBoard(context?.actor)) assertRepeatableWritesByPerson({ config: {}, transportConfig: {} }, settings, false, undefined);
  return settings.config.repeatableWrites === true;
}

type Credentials = Pick<Row, "credentialRefs" | "credentialSecretRefs">;

/** Compare where each key is used, not the order of the lists or the set of secrets alone. */
function keyBindings({ credentialRefs, credentialSecretRefs }: Credentials) {
  return new Set([
    ...credentialRefs.map(ref => [connectionCredentialConfigPath(ref), ref.secretId, ref.version ?? "latest",
      ref.placement, ref.placement === "header" ? ref.key.toLowerCase() : ref.key, ref.prefix ?? ""]),
    ...credentialSecretRefs.map(ref => [connectionCredentialConfigPath({ name: ref.configPath }), ref.secretId, ref.versionSelector ?? "latest"]),
  ]);
}

/** What a settings change saves, judged by the row as it is now; the caller has locked it. `next` is left out when the request names no settings. */
export async function settingsWithRepeatableWrites(tx: Transaction, connection: Pick<Row, "id" | "companyId">, next: Settings | undefined,
  asked: boolean | undefined, credentials: Partial<Credentials>, managementContext: ConnectionManagementContext | undefined): Promise<Partial<Settings>> {
  const [stored] = await tx.select().from(toolConnections).where(and(eq(toolConnections.id, connection.id), eq(toolConnections.companyId, connection.companyId)));
  if (!stored) return next ?? {};
  const marked = await writesAreRepeatable(tx, stored), byPerson = isPersonAtTheBoard(managementContext?.actor);
  // The caller has already aligned both credential lists against the locked row.
  const newKey = marked && (credentials.credentialRefs !== undefined || credentials.credentialSecretRefs !== undefined)
    && !isDeepStrictEqual(keyBindings(stored), keyBindings({ ...stored, ...credentials }));
  // A request that speaks neither of the settings nor of the mark leaves both as the row has them.
  if (!next && asked === undefined && !newKey) return {};
  let after: Settings = next ?? { config: stored.config, transportConfig: stored.transportConfig };
  if (asked !== undefined) after = { config: withMark(after.config, asked || undefined), transportConfig: withMark(after.transportConfig, asked || undefined) };
  if (!byPerson) assertRepeatableWritesByPerson(stored, after, marked, asked);
  if (newKey) after = { config: withMark(after.config, undefined), transportConfig: withMark(after.transportConfig, undefined) };
  // A person who sends back a setting that no person has made doesn't make it theirs: they may never have seen it.
  const set = after.config.repeatableWrites === true && (marked || (byPerson && (asked === true || stored.config.repeatableWrites !== true)));
  if (marked !== set) await logRepeatableWrites(tx, connection, set, newKey ? "new_key" : "settings", { managementContext });
  return after;
}

/** For a write of a whole config that was read before the lock: the mark stays as the row has it now. */
export function withStoredRepeatableWrites(config: Config) {
  return sql<Config>`(${JSON.stringify(config)}::jsonb - 'repeatableWrites') || case when ${toolConnections.config} ? 'repeatableWrites'
    then jsonb_build_object('repeatableWrites', ${toolConnections.config}->'repeatableWrites') else '{}'::jsonb end`;
}

/** Takes the mark off a connection that has just got a new key or a new shared account. Any other connection is left alone. */
export async function takeRepeatableWritesAway<T extends Row | undefined>(tx: Transaction, row: T, reason: Reason, actor?: ActorInfo): Promise<T> {
  if (!row || (row.config.repeatableWrites === undefined && row.transportConfig.repeatableWrites === undefined)) return row;
  if (await writesAreRepeatable(tx, row)) await logRepeatableWrites(tx, row, false, reason, actor);
  const [taken] = await tx.update(toolConnections).set({
    config: sql`${toolConnections.config} - 'repeatableWrites'`,
    transportConfig: sql`${toolConnections.transportConfig} - 'repeatableWrites'`,
  }).where(and(eq(toolConnections.id, row.id), eq(toolConnections.companyId, row.companyId))).returning();
  return taken as T;
}
