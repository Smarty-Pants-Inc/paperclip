import { and, eq, gte, inArray, isNull, or } from "drizzle-orm";
import { type Db, companySecrets, connectionGrants, heartbeatRuns, runIdentityContexts } from "@paperclipai/db";
import {
  managedAiPersonIdentity,
  managedAiSessionIdentityCompatible,
  sharedGrantLegacyIdentityUser,
} from "./ai-connection-session.js";

/**
 * Session-params key. An organization AI grant's identity names no person, so a conversation on it may continue
 * for another person only on this record, written at the session's save: the people its runs were for (Steers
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

/**
 * The record a save writes for `runId`: everyone the run was for, from its identity contexts (so a Steer counts)
 * and its responsible user, and whether any of them could reach a personal credential during the run. A run that
 * continued a conversation carries that conversation's record forward; one with no valid record counts as reachable.
 */
export async function sharedAudienceForSave(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord> {
  const [run] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId, startedAt: heartbeatRuns.startedAt,
    createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId))).limit(1);
  const contexts = await db.select({ responsibleUserId: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, input.companyId), eq(runIdentityContexts.runId, input.runId)));
  const runPersons = [...new Set([run?.responsibleUserId, ...contexts.map(context => context.responsibleUserId)]
    .filter((person): person is string => typeof person === "string" && person.length > 0))];
  const previous = input.carry.continued ? input.carry.previous : null;
  const reachable = !run || (input.carry.continued && previous === null) || previous?.personalCredentialReachable === true
    || await personalCredentialReachable(db, input.companyId, runPersons, run.startedAt ?? run.createdAt);
  return { version: 1, runId: input.runId, persons: [...new Set([...(previous?.persons ?? []), ...runPersons])],
    personalCredentialReachable: reachable };
}

/**
 * Whether a saved task session continues on this run's managed AI identity.
 * - A person's own grant, and a session saved before any record existed: today's exact check against this person.
 * - An organization grant's session written only for this person: it continues, as today.
 * - Otherwise (another person's session, or one another person steered): it continues only if its record says no
 *   one it was for could reach a personal credential, and this person cannot either. Anything else starts over.
 */
export async function managedAiTaskSessionCompatible(db: Db, input: {
  companyId: string;
  responsibleUserId: string | null;
  sessionParams: Record<string, unknown> | null | undefined;
  lastRunId: string | null | undefined;
  managedAiRuntime: { identity: string; sessionIdentity: string; sharedIdentity?: true };
}): Promise<{ compatible: boolean; sharedGrantMigration: boolean }> {
  const runtime = input.managedAiRuntime;
  const stored = input.sessionParams?.paperclipAiCredentialIdentity;
  const own = managedAiSessionIdentityCompatible(stored,
    managedAiPersonIdentity(runtime.sessionIdentity, input.responsibleUserId),
    managedAiPersonIdentity(runtime.identity, input.responsibleUserId));
  if (!runtime.sharedIdentity) return { compatible: own, sharedGrantMigration: false };
  const record = readSharedAudience(input.sessionParams, input.lastRunId);
  if (!record) return { compatible: own, sharedGrantMigration: false };
  if (own && record.persons.every(person => person === input.responsibleUserId)) return { compatible: true, sharedGrantMigration: false };
  if (!own && !managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity, true)) {
    return { compatible: false, sharedGrantMigration: false };
  }
  const allowed = !record.personalCredentialReachable
    && !await personalCredentialReachable(db, input.companyId, [input.responsibleUserId], new Date());
  return { compatible: allowed, sharedGrantMigration: allowed };
}

/**
 * Whether a native run suspended on this managed AI account resumes for the person now responsible for it: the
 * same account, and the same person or two people neither of whom could reach a personal credential since the run began.
 */
export async function suspendedManagedAiAccountCompatible(db: Db, input: {
  companyId: string;
  saved: Record<string, unknown>;
  managedAiRuntime: { identity: string; sessionIdentity: string; sharedIdentity?: true };
  responsibleUserId: string | null;
  since: Date;
}): Promise<boolean> {
  const runtime = input.managedAiRuntime;
  const stored = input.saved.sessionIdentity ?? input.saved.identity;
  if (!runtime.sharedIdentity) return managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity);
  if (!managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity, true)) return false;
  const savedPerson = sharedGrantLegacyIdentityUser(stored, runtime.sessionIdentity)
    ?? sharedGrantLegacyIdentityUser(stored, runtime.identity)
    ?? (typeof input.saved.responsibleUserId === "string" ? input.saved.responsibleUserId : null);
  if (savedPerson === input.responsibleUserId) return true;
  return !await personalCredentialReachable(db, input.companyId, [savedPerson, input.responsibleUserId], input.since);
}
