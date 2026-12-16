import { and, eq, inArray, sql } from "drizzle-orm";
import {
  type Db, companySecrets, connectionGrantMembers, connectionGrants, heartbeatRuns, personalCredentialHolders, runIdentityContexts, toolConnectionAppSnapshots,
  toolConnectionAppSyncs, toolConnections,
} from "@paperclipai/db";
import { managedAiSessionIdentityCompatible } from "./ai-connection-session.js";

/**
 * Session-params key. A conversation on an organization AI grant (the company's own account) may continue for another
 * person only on this record, written when the task session row is saved: the people its runs were for (Steers
 * included), and whether its whole history is known.
 */
export const SHARED_AUDIENCE_KEY = "paperclipSharedAudience";

export interface SharedAudienceRecord {
  version: 2;
  /** The run whose save wrote it; a record naming another run than the session's last one is not evidence. */
  runId: string;
  /** Everyone the conversation's runs were for, carried forward from the conversation each run continued. */
  persons: string[];
  /** False once any run continued a conversation whose own record was missing: its earlier people are unknown. */
  historyKnown: boolean;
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
  if (record.version !== 2 || typeof record.runId !== "string" || !lastRunId || record.runId !== lastRunId) return null;
  if (!Array.isArray(record.persons) || !record.persons.every(person => typeof person === "string" && person.length > 0)) return null;
  if (typeof record.historyKnown !== "boolean") return null;
  return { version: 2, runId: record.runId, persons: [...record.persons] as string[], historyKnown: record.historyKnown };
}

/**
 * The people who EVER held a person-owned credential in the company, by durable evidence that survives deletion:
 * - a user-kind connection grant, in any status (a personal GitHub App or OAuth grant, Notion, Vercel, Google, a
 *   personal AI account; a revoked grant keeps its row);
 * - a user-scope secret, deleted or not (the Arcade discovery key is one);
 * - a place in the audience of an organization grant limited to named people (connection_grant_members): only they
 *   may use it, so it is as private as a personal grant;
 * - personal_credential_holders, which database triggers fill for every insert and delete of any of these, in the
 *   writing transaction and through every cascade (an audience replacement deletes the old rows), so a credential
 *   removed later still names its holder;
 * - stored per-person account data a run can read: the person's account inventories and syncs, and an account-sync
 *   setting naming them.
 */
export async function peopleWhoEverHeldPersonalCredentials(db: Db, companyId: string, persons: readonly (string | null | undefined)[])
  : Promise<Set<string>> {
  const people = [...new Set(persons.filter((person): person is string => typeof person === "string" && person.length > 0))];
  const held = new Set<string>();
  if (people.length === 0) return held;
  const add = (rows: { userId: string | null }[]) => { for (const row of rows) if (row.userId) held.add(row.userId); };
  add(await db.selectDistinct({ userId: connectionGrants.subjectUserId }).from(connectionGrants).where(and(
    eq(connectionGrants.companyId, companyId), eq(connectionGrants.kind, "user"), inArray(connectionGrants.subjectUserId, people))));
  add(await db.selectDistinct({ userId: companySecrets.ownerUserId }).from(companySecrets).where(and(
    eq(companySecrets.companyId, companyId), eq(companySecrets.scope, "user"), inArray(companySecrets.ownerUserId, people))));
  add(await db.selectDistinct({ userId: connectionGrantMembers.subjectId }).from(connectionGrantMembers).where(and(
    eq(connectionGrantMembers.companyId, companyId), eq(connectionGrantMembers.subjectType, "user"),
    inArray(connectionGrantMembers.subjectId, people))));
  add(await db.selectDistinct({ userId: personalCredentialHolders.userId }).from(personalCredentialHolders).where(and(
    eq(personalCredentialHolders.companyId, companyId), inArray(personalCredentialHolders.userId, people))));
  add(await db.selectDistinct({ userId: toolConnectionAppSnapshots.userId }).from(toolConnectionAppSnapshots).where(and(
    eq(toolConnectionAppSnapshots.companyId, companyId), inArray(toolConnectionAppSnapshots.userId, people))));
  add(await db.selectDistinct({ userId: toolConnectionAppSyncs.userId }).from(toolConnectionAppSyncs).where(and(
    eq(toolConnectionAppSyncs.companyId, companyId), inArray(toolConnectionAppSyncs.userId, people))));
  for (const person of people) {
    const [sync] = await db.select({ id: toolConnections.id }).from(toolConnections).where(and(eq(toolConnections.companyId, companyId),
      sql`${toolConnections.config}->'aggregatorDiscovery' ? ${person}`)).limit(1);
    if (sync) held.add(person);
  }
  return held;
}

/** Everyone a run was for: its responsible user and every identity context (a Steer adds one). */
async function runPersons(db: Db, companyId: string, runId: string) {
  const [run] = await db.select({ responsibleUserId: heartbeatRuns.responsibleUserId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).limit(1);
  if (!run) return null;
  const contexts = await db.select({ responsibleUserId: runIdentityContexts.responsibleUserId }).from(runIdentityContexts)
    .where(and(eq(runIdentityContexts.companyId, companyId), eq(runIdentityContexts.runId, runId)));
  return [...new Set([run.responsibleUserId, ...contexts.map(context => context.responsibleUserId)]
    .filter((person): person is string => typeof person === "string" && person.length > 0))];
}

/**
 * The record a save writes for `runId`: everyone the run was for, plus everyone of the conversation it continued. A
 * continued conversation with no valid record makes the history unknown for good.
 */
export async function sharedAudienceForSave(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord> {
  const persons = await runPersons(db, input.companyId, input.runId);
  const previous = input.carry.continued ? input.carry.previous : null;
  const historyKnown = persons !== null && !(input.carry.continued && previous === null) && (previous?.historyKnown ?? true);
  return { version: 2, runId: input.runId, persons: [...new Set([...(previous?.persons ?? []), ...(persons ?? [])])], historyKnown };
}

/** The record, or none when it cannot be computed: then only the conversation's own writer continues it, as today. */
export async function sharedAudienceForSaveOrNone(db: Db, input: { companyId: string; runId: string; carry: SharedAudienceCarry })
  : Promise<SharedAudienceRecord | null> {
  try { return await sharedAudienceForSave(db, input); } catch { return null; }
}

/**
 * The params a native publication writes, inside the caller's transaction: with this run's record when the run
 * carries one, computed in a savepoint (plain reads, no row locks) so a failure leaves no record and never stops the
 * publication. If the outer transaction fails, nothing is written at all.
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
 * Whether the run is placed as a portable plug-in task: the Runner in a plugin environment. Its retained warm task is
 * handed on only for the person-named account it was saved for (plugin-task-ownership.ts), so it never continues for
 * another person; such a run keeps the fresh path of the build before, decided before placement.
 */
export function runsAsPortableTask(adapterType: string, environmentDriver: string | null | undefined): boolean {
  return adapterType === "paperclip_runner" && environmentDriver === "plugin";
}

/**
 * Whether a saved task session continues on this run's managed AI identity. Every identity names its person, as it
 * always has.
 * - The conversation's own writer (the stored identity is this person's): it continues exactly as in the build
 *   before, whatever any record says. The record only ever ADDS a continuation for another person.
 * - Another person, on an organization grant (the company's own account), through the task session row only (never an
 *   explicitly chosen resume source): the same grant, credential and epoch; the row's own record with its whole
 *   history known; and neither anyone it was for nor this person ever held a personal credential in the company;
 *   and never on a portable plug-in task.
 */
export async function managedAiTaskSessionCompatible(db: Db, input: {
  companyId: string;
  responsibleUserId: string | null;
  sessionParams: Record<string, unknown> | null | undefined;
  lastRunId: string | null | undefined;
  managedAiRuntime: { identity: string; sessionIdentity: string; sharedIdentity?: true };
  /** Set when the run resumes a session it named itself (a Resume of an earlier run), not the task session row's. */
  explicitResume?: { runId: string | null } | null;
  /** The run is placed as a portable plug-in task (runsAsPortableTask); unless it is known not to be, no other person continues. */
  portableTask: boolean;
}): Promise<{ compatible: boolean; sharedGrantMigration: boolean }> {
  const runtime = input.managedAiRuntime;
  const stored = input.sessionParams?.paperclipAiCredentialIdentity;
  if (managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity)) return { compatible: true, sharedGrantMigration: false };
  if (!runtime.sharedIdentity || input.explicitResume || !input.responsibleUserId || input.portableTask !== false) {
    return { compatible: false, sharedGrantMigration: false };
  }
  if (!managedAiSessionIdentityCompatible(stored, runtime.sessionIdentity, runtime.identity, true)) return { compatible: false, sharedGrantMigration: false };
  const record = readSharedAudience(input.sessionParams, input.lastRunId);
  if (!record || !record.historyKnown || record.persons.length === 0) return { compatible: false, sharedGrantMigration: false };
  const held = await peopleWhoEverHeldPersonalCredentials(db, input.companyId, [...record.persons, input.responsibleUserId]);
  const allowed = held.size === 0;
  return { compatible: allowed, sharedGrantMigration: allowed };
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
