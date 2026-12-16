import { and, eq, gte, inArray, isNull, or } from "drizzle-orm";
import { type Db, companySecrets, connectionGrants, heartbeatRuns, runIdentityContexts } from "@paperclipai/db";
import { managedAiSessionIdentityCompatible } from "./ai-connection-session.js";

/**
 * Session-params key. A conversation on an organization AI grant (the company's own account) may continue for another
 * person only on this record, written when the task session row is saved: the people its runs were for (Steers
 * included) and whether any of them could reach a person-owned credential in the company during those runs.
 */
export const SHARED_AUDIENCE_KEY = "paperclipSharedAudience";

export interface SharedAudienceRecord {
  version: 1;
  /** The run whose save wrote it; a record naming another run than the session's last one is not evidence. */
  runId: string;
  persons: string[];
  personalCredentialReachable: boolean;
}

/** What a session save carries forward: the record of the conversation this run continued, if it continued one. */
export interface SharedAudienceCarry {
  continued: boolean;
  /** Null when the continued conversation had no valid record: its history is unknown. */
  previous: SharedAudienceRecord | null;
}

/** The record in saved session params, if it is valid evidence for the session whose last run is `lastRunId`. */
export function readSharedAudience(params: unknown, lastRunId: string | null | undefined): SharedAudienceRecord | null {
  const value = params && typeof params === "object" ? (params as Record<string, unknown>)[SHARED_AUDIENCE_KEY] : null;
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (record.version !== 1 || typeof record.runId !== "string" || !lastRunId || record.runId !== lastRunId) return null;
  if (!Array.isArray(record.persons) || !record.persons.every(person => typeof person === "string" && person.length > 0)) return null;
  if (typeof record.personalCredentialReachable !== "boolean") return null;
  return { version: 1, runId: record.runId, persons: [...record.persons] as string[],
    personalCredentialReachable: record.personalCredentialReachable };
}

/**
 * Whether any of these people held a person-owned credential in the company at any time since `since`: a user
 * grant on any connection (a personal GitHub App or OAuth grant, Notion, Vercel, Google, a personal AI account) or
 * a user-scope secret. Capability, not use: whatever a run could read through them is covered without wiring every
 * place that reads one. A grant or secret counts until it was revoked or deleted before `since`.
 */
export async function personalCredentialReachable(db: Db, companyId: string, persons: readonly (string | null | undefined)[],
  since: Date): Promise<boolean> {
  const people = [...new Set(persons.filter((person): person is string => typeof person === "string" && person.length > 0))];
  if (people.length === 0) return false;
  const [grant] = await db.select({ id: connectionGrants.id }).from(connectionGrants).where(and(
    eq(connectionGrants.companyId, companyId),
    eq(connectionGrants.kind, "user"),
    inArray(connectionGrants.subjectUserId, people),
    or(isNull(connectionGrants.revokedAt), gte(connectionGrants.revokedAt, since)),
  )).limit(1);
  if (grant) return true;
  const [secret] = await db.select({ id: companySecrets.id }).from(companySecrets).where(and(
    eq(companySecrets.companyId, companyId),
    eq(companySecrets.scope, "user"),
    inArray(companySecrets.ownerUserId, people),
    or(isNull(companySecrets.deletedAt), gte(companySecrets.deletedAt, since)),
  )).limit(1);
  return Boolean(secret);
}

/** Everyone a run was for: its responsible user and every identity context (a Steer adds one). */
async function runPersons(db: Db, companyId: string, runId: string) {
  const [run] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId, startedAt: heartbeatRuns.startedAt,
    createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
  if (!run) return null;
  const contexts = await db.select({ responsibleUserId: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, runId)));
  const persons = [...new Set([run.responsibleUserId, ...contexts.map(context => context.responsibleUserId)]
    .filter((person): person is string => typeof person === "string" && person.length > 0))];
  return { persons, since: run.startedAt ?? run.createdAt };
}

/**
 * The record a save writes for `runId`: everyone the run was for and whether any of them could reach a personal
 * credential during the run. A run that continued a conversation carries that conversation's record forward; one
 * with no valid record counts as reachable.
 */
export async function sharedAudienceForSave(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord> {
  const run = await runPersons(db, input.companyId, input.runId);
  const previous = input.carry.continued ? input.carry.previous : null;
  const reachable = !run || (input.carry.continued && previous === null) || previous?.personalCredentialReachable === true
    || await personalCredentialReachable(db, input.companyId, run.persons, run.since);
  return { version: 1, runId: input.runId, persons: [...new Set([...(previous?.persons ?? []), ...(run?.persons ?? [])])],
    personalCredentialReachable: reachable };
}

/** The record, or none when it cannot be computed: then only the conversation's own writer continues it, as today. */
export async function sharedAudienceForSaveOrNone(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord | null> {
  try { return await sharedAudienceForSave(db, input); } catch { return null; }
}

/**
 * The params a native publication writes, inside the caller's transaction: with this run's record when the run
 * carries one, computed in a savepoint so a failure leaves no record and never stops the publication.
 */
export async function sharedAudienceSessionParams(tx: Db | Parameters<Parameters<Db["transaction"]>[0]>[0],
  params: Record<string, unknown>, carry: SharedAudienceCarry | undefined, input: { companyId: string; runId: string })
  : Promise<Record<string, unknown>> {
  const { [SHARED_AUDIENCE_KEY]: _carried, ...rest } = params;
  if (!carry) return rest;
  try {
    const record = await tx.transaction(savepoint => sharedAudienceForSave(savepoint as unknown as Db, { ...input, carry }));
    return { ...rest, [SHARED_AUDIENCE_KEY]: record };
  } catch {
    return rest;
  }
}

/**
 * Whether a saved task session continues on this run's managed AI identity. Every identity names its person, as it
 * always has; this only decides whether an organization grant's conversation saved for one person may continue for
 * another.
 * - A person's own grant, a session with no valid record, and any explicitly chosen resume source: today's exact
 *   check against this person (an explicit source must also have been only this person's run).
 * - An organization grant's session written only for this person: it continues, as today.
 * - Otherwise (another person's session on the same account, or one another person steered): it continues only if
 *   the task session row's own record says no one it was for could reach a personal credential, and this person
 *   cannot either. Anything else starts over.
 */
export async function managedAiTaskSessionCompatible(db: Db, input: {
  companyId: string;
  responsibleUserId: string | null;
  sessionParams: Record<string, unknown> | null | undefined;
  lastRunId: string | null | undefined;
  managedAiRuntime: { identity: string; sessionIdentity: string; sharedIdentity?: true };
  /** Set when the run resumes a session it named itself (a Resume of an earlier run), not the task session row's. */
  explicitResume?: { runId: string | null } | null;
}): Promise<{ compatible: boolean; sharedGrantMigration: boolean }> {
  const runtime = input.managedAiRuntime;
  const stored = input.sessionParams?.paperclipAiCredentialIdentity;
  const own = managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity);
  if (!runtime.sharedIdentity) return { compatible: own, sharedGrantMigration: false };
  if (input.explicitResume) {
    // The exact source the run resumes: only this person's own run, never another session's record.
    const source = input.explicitResume.runId ? await runPersons(db, input.companyId, input.explicitResume.runId) : null;
    return { compatible: own && !!source && source.persons.length > 0 && source.persons.every(person => person === input.responsibleUserId),
      sharedGrantMigration: false };
  }
  const record = readSharedAudience(input.sessionParams, input.lastRunId);
  if (!record) return { compatible: own, sharedGrantMigration: false };
  if (own && record.persons.length > 0 && record.persons.every(person => person === input.responsibleUserId)) {
    return { compatible: true, sharedGrantMigration: false };
  }
  if (!own && !managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity, true)) {
    return { compatible: false, sharedGrantMigration: false };
  }
  const allowed = !record.personalCredentialReachable
    && !await personalCredentialReachable(db, input.companyId, [input.responsibleUserId], new Date());
  return { compatible: allowed, sharedGrantMigration: allowed && !own };
}

/**
 * A native run suspended on a managed AI account resumes only for the person its account was saved for: the exact
 * person-named identity, as before shared conversations. Cross-person recovery of a suspended turn is not offered.
 */
export async function suspendedManagedAiAccountCompatible(_db: Db, input: {
  companyId: string;
  saved: Record<string, unknown>;
  managedAiRuntime: { identity: string; sessionIdentity: string };
  responsibleUserId: string | null;
  since: Date;
}): Promise<boolean> {
  return managedAiSessionIdentityCompatible(input.saved.sessionIdentity ?? input.saved.identity,
    input.managedAiRuntime.sessionIdentity, input.managedAiRuntime.identity);
}
