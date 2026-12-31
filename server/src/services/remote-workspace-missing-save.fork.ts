// Fork: a task whose saved folder is gone from the object store goes on from the folder's next older save that is still there, or
// else in a new folder of the same name, with its repositories fetched again. The record of the missing save is kept, and the
// person and the agent are told once.
import { mkdtemp, rm } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { createHash } from "node:crypto";
import { and, desc, eq, gt, inArray, isNull, lt, ne, or, sql, type SQL } from "drizzle-orm";
import { activityLog, agentWakeupRequests, companies, environmentLeases, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { alias } from "drizzle-orm/pg-core";
import { readRemoteWorkspaceAuthority, type EnvironmentLease, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { StorageService } from "../storage/index.js";
import { HttpError } from "../errors.js";
import { logger } from "../middleware/logger.js";
import { persistActivity } from "./activity-log.js";
import { currentControllerBootId } from "./controller-process-identity.js";
import { legacyControllerBootId } from "./legacy-controller-lease.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { retryGoesOnWithout } from "./remote-workspace-missing-save-reason.fork.js";
import { readRemoteWorkspaceArchiveDirectories } from "./remote-workspace-snapshot-archive.js";
import { BASE_INVALID, getWorkspaceSnapshot, loadWorkspaceSnapshotArchive } from "./remote-workspace-snapshot-storage.js";
import { INITIAL_RECIPE, initialRecipe } from "./remote-workspace-initial-recipe.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type WorkspaceRow = typeof executionWorkspaces.$inferSelect;
type Workspace = Pick<WorkspaceRow, "id" | "companyId" | "metadata">;

/** The saves of a workspace that the store no longer had when a start needed them, the newest last. */
export const MISSING_SAVES = "remoteWorkspaceMissingSaves";
const SCHEMA = "paperclip.remote-workspace-missing-save.v1";
export type MissingSave = {
  schema: typeof SCHEMA; snapshotId: string; epoch: number; runId: string; foundAt: string;
  /** When the missing save was made. */
  savedAt?: string;
  /** The object's key, without the prefix in the storage settings: a store that keeps versions can bring it back. */
  objectKey: string;
  /** The older save of the same folder that the task went on from. Without one it went on in a new folder. */
  older?: { snapshotId: string; savedAt: string };
  /** The folder's name. A saved conversation opens only in the folder it was saved in. */
  directory: string;
  /** The branch each repository was on when the task's first folder was made, by its path. */
  branches: Record<string, string>;
  /** Paths of repositories whose remote refused; `.` is the folder itself. Starts go on without them. */
  refused: string[];
  /** Where each fetched repository stands in the new folder, by its path. */
  heads?: Record<string, { commit: string; branch: string | null }>;
  /** By task, as several tasks can share a folder: the last run whose turn carries the notice, until one has succeeded, and the
   * repositories that were named as refused. */
  told: Record<string, { runId: string | null; refused: string[] }>;
};

export function readMissingSaves(metadata: Record<string, unknown> | null | undefined): MissingSave[] {
  const value = metadata?.[MISSING_SAVES];
  return Array.isArray(value) ? value.filter((entry): entry is MissingSave => entry?.schema === SCHEMA) : [];
}
/** The missing save this workspace has been working without, or null when it never missed one. */
export function currentMissingSave(metadata: Record<string, unknown> | null | undefined): MissingSave | null {
  return readMissingSaves(metadata).at(-1) ?? null;
}

const WITNESSES = 8, OLDER_ASKED = 8;
/** So many other folders without their newest save in the last hour are no accident of one object. */
const MANY_FOLDERS = 3;
const RECORDED = "workspace.snapshot_missing";
/** A published save that nobody asked to delete. */
const canBeTaken = and(inArray(executionWorkspaceSnapshots.status, ["committed", "superseded"]),
  sql`${executionWorkspaceSnapshots.metadata}->>'retirementActivityId' is null`);
/** A store can be behind for a moment after a write, so it is asked again a little later before anything is given up. */
const SECOND_QUESTION_MS = 3_000;
type Lease = Pick<EnvironmentLease, "id" | "environmentId" | "providerLeaseId">;
/** An older save that is whole, and the folders it holds. */
export type OlderSave = { id: string; savedAt: Date; directories: ReadonlySet<string> };
type SavedFolder = { companyId: string; workspaceId: string; id: string; generation: number; objectKey: string };

/** Asks a second time for an object the store answered "not there" for. A store that doesn't answer throws, as every read of it does. */
export async function isThereAfterAll(storage: StorageService, saved: SavedFolder): Promise<boolean> {
  await new Promise(resolve => setTimeout(resolve, SECOND_QUESTION_MS));
  return (await storage.headObject(saved.companyId, saved.objectKey)).exists;
}

/** What an archive that isn't whole ends with. An outage, a refusal or a full disk says nothing about the archive. */
const NOT_WHOLE = /^remote_workspace_snapshot_(?!download_stalled)[a-z_]+$/u;
/**
 * The newest older save of the same folder that is in the store and whole. The store's own bytes are read to their end before
 * anything is given up for it: a copy in the server's cache can be whole when the store's is damaged, and a later start would find
 * only that one. A save that is to be deleted, or that its owner gave up, isn't taken. Many saves can need one lost base, so the newest whole
 * ones are asked too, however far back. `passedOver` gets the saves that were looked for in vain.
 */
export async function findOlderSave(db: Db, storage: StorageService, missing: SavedFolder, passedOver: string[] = []): Promise<OlderSave | null> {
  const newest = (which?: SQL) => db.select({ id: executionWorkspaceSnapshots.id, savedAt: executionWorkspaceSnapshots.createdAt, generation: executionWorkspaceSnapshots.generation,
    baseId: executionWorkspaceSnapshots.baseSnapshotId }).from(executionWorkspaceSnapshots)
    .where(and(eq(executionWorkspaceSnapshots.companyId, missing.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, missing.workspaceId),
      lt(executionWorkspaceSnapshots.generation, missing.generation), canBeTaken, which))
    .orderBy(desc(executionWorkspaceSnapshots.generation)).limit(OLDER_ASKED);
  const older = [...new Map([...await newest(), ...await newest(isNull(executionWorkspaceSnapshots.baseSnapshotId))].map(save => [save.id, save])).values()].sort((a, b) => b.generation - a.generation);
  for (const { generation: _, baseId, ...save } of older) {
    if (passedOver.includes(save.id)) continue;
    // Its base was looked for already, for a newer save.
    if (baseId && passedOver.includes(baseId)) { passedOver.push(save.id); continue; }
    const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-workspace-older-"));
    try {
      const reference = await getWorkspaceSnapshot(db, { companyId: missing.companyId, workspaceId: missing.workspaceId, snapshotId: save.id });
      if (!reference || !(await storage.headObject(missing.companyId, reference.objectKey)).exists) { passedOver.push(save.id); continue; }
      const archivePath = path.join(scratch, "workspace.pcws");
      await loadWorkspaceSnapshotArchive({ storage, reference, targetPath: archivePath, temporaryParent: scratch, bypassCache: true });
      return { ...save, directories: await readRemoteWorkspaceArchiveDirectories(archivePath, reference.manifestDigest) };
    } catch (error) {
      if (!(error instanceof HttpError && error.status === 404) && !(error instanceof Error && NOT_WHOLE.test(error.message))) throw error;
      logger.warn({ err: error, companyId: missing.companyId, workspaceId: missing.workspaceId, snapshotId: save.id }, "An older saved workspace can't be opened whole either");
      passedOver.push(save.id, ...(baseId && error instanceof Error && error.message === BASE_INVALID ? [baseId] : []));
    } finally { await rm(scratch, { recursive: true, force: true }).catch(() => undefined); }
  }
  return null;
}

/**
 * Whether the store has another saved folder of the company from before the missing one. A wrong bucket or key prefix answers
 * "not there" for every object, and then every task would begin with an empty folder. A conversation or an attachment proves
 * nothing about folders: a store can have been moved without them. Neither does a folder saved later: after a wrong change
 * those are the only ones there.
 */
export async function hasAnotherFolder(db: Db, storage: StorageService, missing: SavedFolder): Promise<boolean> {
  const save = alias(executionWorkspaceSnapshots, "missing_save");
  const others = await db.select({ key: executionWorkspaceSnapshots.objectKey }).from(executionWorkspaceSnapshots)
    .innerJoin(save, and(eq(save.companyId, executionWorkspaceSnapshots.companyId), eq(save.id, missing.id), lt(executionWorkspaceSnapshots.createdAt, save.createdAt)))
    .where(and(eq(executionWorkspaceSnapshots.companyId, missing.companyId), inArray(executionWorkspaceSnapshots.status, ["committed", "superseded"]),
      ne(executionWorkspaceSnapshots.objectKey, missing.objectKey)))
    .orderBy(desc(executionWorkspaceSnapshots.createdAt)).limit(WITNESSES);
  for (const { key } of others) if (key?.startsWith(`${missing.companyId}/`) && (await storage.headObject(missing.companyId, key)).exists) return true;
  return false;
}

/**
 * Whether a person chose, on the start that ended for want of this very save, to go on without it. A plain Retry gives nothing up: it
 * looks again. Another task may have saved a newer one in the same folder since: that one nobody gave up. Neither does a Retry
 * that the server asks for itself, nor one from a key or a client: an agent with a grant asks that way. Only a person's own session counts.
 * The choice can also have joined a Retry that was already waiting.
 */
export async function askedByRetry(db: Db, input: { companyId: string; runId: string; snapshotId: string }): Promise<boolean> {
  const source = alias(heartbeatRuns, "retried_run"), intent = sql`${agentWakeupRequests.payload}->'taskRetry'`;
  const [retried] = await db.select({ error: source.error }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, heartbeatRuns.companyId),
      sql`${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId' in (${agentWakeupRequests.id}::text, ${intent}->>'canonicalIntentId')`,
      eq(agentWakeupRequests.agentId, heartbeatRuns.agentId), eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user")))
    .innerJoin(source, and(eq(source.companyId, heartbeatRuns.companyId), sql`${source.id}::text = ${intent}->>'sourceRunId'`))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      sql`${intent}->'withoutSavedFiles' = 'true'::jsonb`, sql`${intent}->>'actorSource' in ('session', 'local_implicit', 'cloud_tenant')`, sql`${intent}->>'initiatedBy' is null`)).limit(1);
  return retryGoesOnWithout(retried?.error) === input.snapshotId;
}

/**
 * Whether this server still has the run and its sandbox, and nobody has asked to stop it. The questions to the store take a while, and a
 * server that has lost the run meanwhile may not give its save up. The caller holds the run and the workspace, so whatever takes
 * them away comes before the decision or after it.
 */
async function stillHolds(tx: Transaction, input: { companyId: string; runId: string; lease: Lease }): Promise<boolean> {
  const live = (expires: typeof heartbeatRuns.controllerLeaseExpiresAt | typeof nativeRunFinalizations.leaseExpiresAt) => sql`${expires} > clock_timestamp()`;
  const [run] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
    .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId), eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId), eq(heartbeatRuns.status, "running"),
      sql`not coalesce(${heartbeatRuns.resultJson} ?| array['startupCancellation', 'cancellation', 'executionCancellation', 'nativeCancellation'], false)`,
      // Before its own runtime has claimed a native run, its server is the one that dispatched it.
      or(and(ne(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.controllerBootId, legacyControllerBootId), live(heartbeatRuns.controllerLeaseExpiresAt)),
        and(eq(heartbeatRuns.runtimeMode, "native"), eq(nativeRunFinalizations.controllerBootId, currentControllerBootId()), live(nativeRunFinalizations.leaseExpiresAt)),
        and(eq(heartbeatRuns.runtimeMode, "native"), isNull(nativeRunFinalizations.controllerBootId), sql`${heartbeatRuns.controllerProcess}->>'bootId' = ${currentControllerBootId()}`))));
  if (!run) return false;
  const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.id, input.lease.id), eq(environmentLeases.companyId, input.companyId))).for("update");
  return lease?.status === "active" && lease.heartbeatRunId === input.runId && lease.environmentId === input.lease.environmentId
    && lease.providerLeaseId === input.lease.providerLeaseId;
}

/**
 * Whether other folders of this server, of any company, have lost their newest save in the last hour too. A server that wrote to
 * another store for a while and was put back finds that for every task, and an older save beside it: without a brake all of them
 * would go back to that day without a word from anyone who runs it. A save this once stopped at waits for a person also when the hour is over.
 * One start decides at a time, so that many at once count each other. The caller holds every row it needs before it waits here.
 */
async function manyFoldersLostTheirs(tx: Transaction, missing: { companyId: string; workspaceId: string; snapshotId: string }): Promise<boolean> {
  await tx.execute(sql`select pg_advisory_xact_lock(hashtextextended('remote-workspace-missing-save', 0))`);
  // By company, as the log's index is.
  const [others] = await tx.select({ folders: sql<number>`count(distinct ${activityLog.entityId})::int` }).from(companies)
    .innerJoin(activityLog, and(eq(activityLog.companyId, companies.id), gt(activityLog.createdAt, sql`clock_timestamp() - interval '1 hour'`),
      eq(activityLog.action, RECORDED), ne(activityLog.entityId, missing.workspaceId)));
  if ((others?.folders ?? 0) >= MANY_FOLDERS) return true;
  const [stopped] = await tx.select({ id: activityLog.id }).from(activityLog).where(and(eq(activityLog.companyId, missing.companyId),
    eq(activityLog.entityType, "execution_workspace"), eq(activityLog.entityId, missing.workspaceId), eq(activityLog.action, RECORDED),
    sql`${activityLog.details}->>'snapshotId' = ${missing.snapshotId} and ${activityLog.details}->'manyAtOnce' = 'true'::jsonb`)).limit(1);
  return stopped !== undefined;
}

/** The task's own record of a save that isn't there, with the key by which the store's keeper finds it. */
export async function recordMissingSave(db: Db, input: { companyId: string; workspaceId: string; runId: string; snapshotId: string; epoch: number;
  objectKey: string; setAside: boolean; olderSnapshotId?: string; manyAtOnce?: true;
  /** Older saves of the folder that a start looked for in vain too, on its way to the one it took. */
  passedOver?: string[] }) {
  const { companyId, workspaceId, runId, ...details } = input;
  await persistActivity(db, { companyId, actorType: "system", actorId: "remote-workspaces", action: RECORDED,
    entityType: "execution_workspace", entityId: workspaceId, runId, details });
}

/** Whether an earlier start of this task looked for the same save, and a person was asked then. */
export async function lookedBefore(db: Db, input: { companyId: string; workspaceId: string; runId: string; issueId?: string | null; snapshotId: string }): Promise<boolean> {
  if (!input.issueId) return false;
  const [earlier] = await db.select({ id: activityLog.id }).from(activityLog)
    .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.companyId, activityLog.companyId), eq(heartbeatRuns.id, activityLog.runId)))
    .where(and(eq(activityLog.companyId, input.companyId), eq(activityLog.entityType, "execution_workspace"), eq(activityLog.entityId, input.workspaceId),
      eq(activityLog.action, RECORDED), ne(activityLog.runId, input.runId), sql`${activityLog.details}->>'snapshotId' = ${input.snapshotId}`,
      sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`)).limit(1);
  return earlier !== undefined;
}

/**
 * Records the save that is missing, for the run that holds the workspace, and puts the older one in its place: that one is current
 * again, so it loses its end date, and the next save comes after it. Without an older one the workspace has no save, and from
 * here on every start takes the road of a first folder. The missing save's own row stays committed. No save ever has it as its
 * parent, so nothing counts as its newer state, and the clean-up, which wants a verified descendant, never deletes it.
 * The caller holds the task and the run. `as_before`: the run or its sandbox isn't this server's any more, or the run is being stopped.
 * `many_at_once`: a person decides, and only the record is written.
 */
export async function setMissingSaveAside(tx: Transaction, input: { workspace: Workspace; authority: RemoteWorkspaceAuthority; runId: string; directory: string; objectKey: string;
  older: OlderSave | null; passedOver?: string[]; lease: Lease; askedByPerson: boolean }) {
  const scope = and(eq(executionWorkspaces.companyId, input.workspace.companyId), eq(executionWorkspaces.id, input.workspace.id));
  const [workspace] = await tx.select().from(executionWorkspaces).where(scope).for("update");
  const current = readRemoteWorkspaceAuthority(workspace?.metadata), { snapshotId, epoch } = input.authority;
  if (!workspace || !current || !snapshotId || current.snapshotId !== snapshotId || current.epoch !== epoch
    || current.writerRunId !== input.runId || current.dirty) throw new Error("remote_workspace_authority_changed");
  if (!await stillHolds(tx, { companyId: workspace.companyId, runId: input.runId, lease: input.lease })) return "as_before" as const;
  const { older } = input, record = { companyId: workspace.companyId, workspaceId: workspace.id, runId: input.runId, snapshotId, epoch, objectKey: input.objectKey,
    ...(input.passedOver?.length ? { passedOver: input.passedOver } : {}) };
  const own = older ? and(eq(executionWorkspaceSnapshots.id, older.id), eq(executionWorkspaceSnapshots.companyId, workspace.companyId),
    eq(executionWorkspaceSnapshots.executionWorkspaceId, workspace.id)) : null;
  const [row] = own ? await tx.select().from(executionWorkspaceSnapshots).where(and(own, canBeTaken)).for("update") : [];
  // The clean-up came first: the next try looks again.
  if (own && !row) throw new Error("remote_workspace_authority_changed");
  if (!input.askedByPerson && await manyFoldersLostTheirs(tx, record)) {
    await recordMissingSave(tx as unknown as Db, { ...record, setAside: false, manyAtOnce: true });
    return "many_at_once" as const;
  }
  if (own && row) {
    const { retentionPin: _pin, retentionDueAt: _due, ...kept } = row.metadata ?? {};
    await tx.update(executionWorkspaceSnapshots).set({ status: "committed", deleteAfter: null, lastError: null, metadata: kept }).where(own);
  }
  const { [INITIAL_RECIPE]: recipe, remoteWorkspaceSnapshotRepositories: receipt, ...metadata } = workspace.metadata!;
  const listed = receipt as { snapshotId?: unknown; repositories?: unknown } | undefined, inSource = current.source.repositories ?? [];
  const ofMissing = listed?.snapshotId === snapshotId && Array.isArray(listed.repositories) ? { ...listed, repositories: listed.repositories as typeof inSource } : { repositories: inSource };
  const branches = Object.fromEntries((initialRecipe(workspace)?.repositories ?? []).flatMap(({ path, branch }) => branch ? [[path, branch]] : []));
  const [gone] = await tx.select({ savedAt: executionWorkspaceSnapshots.createdAt }).from(executionWorkspaceSnapshots)
    .where(and(eq(executionWorkspaceSnapshots.companyId, workspace.companyId), eq(executionWorkspaceSnapshots.id, snapshotId)));
  const missing: MissingSave = { schema: SCHEMA, snapshotId, epoch, runId: input.runId, foundAt: new Date().toISOString(), objectKey: input.objectKey,
    ...(gone ? { savedAt: gone.savedAt.toISOString() } : {}),
    ...(older ? { older: { snapshotId: older.id, savedAt: older.savedAt.toISOString() } } : {}), directory: input.directory, branches, refused: [], told: {} };
  const next: RemoteWorkspaceAuthority = older ? { ...current, snapshotId: older.id } : { ...current, snapshotId: null, location: null };
  const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...metadata, remoteWorkspace: next,
    // Of the missing save's repositories only those that the older one holds. The start fetches the others, and saves the folder with them.
    ...(older ? { ...(recipe === undefined ? {} : { [INITIAL_RECIPE]: recipe }), remoteWorkspaceSnapshotRepositories: {
      ...ofMissing, snapshotId: older.id, repositories: ofMissing.repositories.filter(repository => older.directories.has(repository.relativePath)) } } : {}),
    [MISSING_SAVES]: [...readMissingSaves(workspace.metadata), missing] }, updatedAt: new Date() }).where(scope).returning();
  await recordMissingSave(tx as unknown as Db, { ...record, setAside: true, ...(older ? { olderSnapshotId: older.id } : {}) });
  return saved!;
}

/** Changes the newest record under the workspace's lock. */
async function changeCurrent(tx: Transaction, workspace: Workspace, change: (record: MissingSave) => Partial<MissingSave> | null) {
  const scope = and(eq(executionWorkspaces.companyId, workspace.companyId), eq(executionWorkspaces.id, workspace.id));
  const [row] = await tx.select().from(executionWorkspaces).where(scope).for("update");
  const records = readMissingSaves(row?.metadata), current = records.at(-1), changed = current && change(current);
  if (!row || !changed) return null;
  const next = { ...current, ...changed };
  await tx.update(executionWorkspaces).set({ metadata: { ...row.metadata, [MISSING_SAVES]: [...records.slice(0, -1), next] }, updatedAt: new Date() }).where(scope);
  return next;
}

/** Keeps what this start fetched and what it had to leave out, for the notices and for the next start. */
export async function recordFetchedRepositories(db: Db, workspace: Workspace, input: { refused: Iterable<string>;
  heads?: Array<{ path: string; commit: string; branch: string | null }> | null }) {
  const refused = [...new Set(input.refused)].sort();
  const heads = input.heads && Object.fromEntries(input.heads.map(({ path, commit, branch }) => [path, { commit, branch }]));
  await db.transaction(tx => changeCurrent(tx, workspace, record => heads || JSON.stringify(record.refused) !== JSON.stringify(refused)
    ? { refused, ...(heads ? { heads } : {}) } : null));
}

const UNNAMED = "a repository";
/** A repository as a person knows it: the last part of its address, never the address. */
function repositoryName(repoUrl: string) {
  const name = path.posix.basename(repoUrl.replace(/[?#].*$/u, "").replace(/[/:]+$/u, "").replace(/^.*:(?!\/\/)/u, "")).replace(/\.git$/iu, "");
  return /^[A-Za-z0-9._-]{1,100}$/u.test(name) ? name : UNNAMED;
}
const listed = (names: string[]) => names.length < 2 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;

type Repository = { path: string; repoUrl: string; refused: boolean; head?: { commit: string | null; branch: string | null } };
const NOTICE = "This is a Paperclip system notice, not a message from a person. ";
const names = (repositories: Repository[]) => listed([...new Set(repositories.map(({ repoUrl }) => repositoryName(repoUrl)))]);
/** The same for a person, who may not know that such a word is a repository's name. */
const theRepositories = (repositories: Repository[]) => {
  const all = [...new Set(repositories.map(({ repoUrl }) => repositoryName(repoUrl)))], named = all.filter(name => name !== UNNAMED);
  if (!named.length) return UNNAMED;
  return `the ${all.length > 1 ? "repositories" : "repository"} ${listed(named.length < all.length ? [...named, "another one"] : named)}`;
};
const capital = (text: string) => text.charAt(0).toUpperCase() + text.slice(1);
const several = (repositories: Repository[]) => new Set(repositories.map(({ repoUrl }) => repositoryName(repoUrl))).size > 1;
const standing = (repositories: Repository[]) => listed([...new Set(repositories.map(({ repoUrl, head }) => repositoryName(repoUrl) + (head?.commit
  ? ` (${head.branch ? `branch ${head.branch}` : "no branch"}, commit ${head.commit.slice(0, 12)})` : "")))]);
/** What the person reads of repositories that aren't in the folder. */
function refusedWords(refused: Repository[]) {
  if (!refused.length) return "";
  // The main repository's place is the folder itself, which has files by the next start: no later start fetches it there.
  const main = refused.filter(repository => repository.path === "."), many = several(refused);
  return ` ${capital(theRepositories(refused))} ${many ? "aren't" : "isn't"} in the folder either: access to ${many ? "them" : "it"} was refused.${
    main.length ? ` Once access works again, ask the agent here to fetch ${main.length < refused.length ? theRepositories(main) : "it"}.` : ""}`;
}
/** How much later the missing save was made, always rounded up: a person wants to know how much is gone, not when. */
function spanBetween(older: string, missing: string | undefined): { made: string; those: string } | null {
  const minutes = (Date.parse(missing ?? "") - Date.parse(older)) / 60_000;
  if (!(minutes >= 0)) return null;
  if (minutes < 1) return { made: "less than a minute", those: "that time" };
  const [count, unit] = minutes <= 90 ? [minutes, "minute"] : minutes <= 48 * 60 ? [minutes / 60, "hour"] : [minutes / (24 * 60), "day"];
  const n = Math.ceil(count), span = `${n} ${unit}${n === 1 ? "" : "s"}`;
  return { made: unit === "minute" ? span : `about ${span}`, those: n === 1 ? `that ${unit}` : `those ${span}` };
}
function firstNotice(fetched: Repository[], refused: Repository[]) {
  const without = refused.length ? ` The remote of ${names(refused)} refused access, so that is not in it.` : "";
  // The main repository's place is the folder itself, which has files by the next start.
  const main = refused.filter(repository => repository.path === ".");
  return {
    person: `The saved files of this task are missing. The task goes on in the same conversation, in a new folder${
      fetched.length ? `, with ${theRepositories(fetched)} fetched again` : ""}. Files that were only in the old folder are gone. If you need one of them, `
      + `ask the agent to make it again.${refusedWords(refused)}`,
    agent: `${NOTICE}The saved files of this task are missing in the store. You go on in the same conversation, in a new folder with the same path. ${
      fetched.length ? `In it, fetched again from the remote: ${standing(fetched)}.` : "It is empty."}${without} `
      + "Don't count on anything else you remember from before. A commit counts only if it is in these repositories now. "
      + "Commits you had not pushed, stashes, uncommitted changes, files outside these repositories and installed packages are gone. "
      + "If you had pushed a branch of your own, switch to it. Look before you rely on a file. "
      + (main.length ? `No later start fetches ${names(main)}. When the person says that its remote gives access again, fetch it into this folder yourself. ` : "") + "The person has been told.",
  };
}

/** The folder of an older save. Nothing in it was fetched or changed, so its branches can be behind what the agent has pushed. */
function olderNotice(savedAt: string, missingSavedAt: string | undefined, refused: Repository[]) {
  const span = spanBetween(savedAt, missingSavedAt);
  // The agent compares commits with the time, so it reads the time itself.
  const said = `The newest saved files of this task are missing. It goes on from the version saved at ${savedAt.slice(0, 16).replace("T", " ")} UTC; what was changed after that is not in it.${
    refused.length ? ` The remote of ${names(refused)} refused access, so that is not in it either.` : ""}`;
  return {
    person: `The newest save of this task's files is missing. The task goes on from an older one${span ? `, made ${span.made} earlier` : ""}. Changes to files ${
      span ? `from ${span.those}` : "made since then"} may be gone; the conversation is all still here. If something you need is missing, ask the agent to do it again.${
      refusedWords(refused)}`,
    agent: `${NOTICE}${said} You go on in the same conversation, in that older folder at the same path. Commits you made after that time and had not pushed, `
      + "stashes, uncommitted changes and files from after it are gone, though you may remember them. "
      + "The remote can be ahead of this folder: fetch before you go on, and never force a push. Look before you rely on a file. The person has been told.",
  };
}

/**
 * Tells the person in the task, once, and again when a repository that was refused opens or another one is refused. Returns
 * what the agent reads: the whole notice until a run that carried it has succeeded, then at every start what is still refused.
 * Called when the folder is ready, so that both name what is really in it.
 */
export async function tellMissingSave(db: Db, input: { companyId: string; workspaceId: string; issueId: string; runId: string }): Promise<string | null> {
  return db.transaction(async tx => {
    // The task before its workspace, as every writer of both takes them.
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, input.companyId), eq(issues.id, input.issueId))).for("update");
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, input.companyId),
      eq(executionWorkspaces.id, input.workspaceId))).for("update");
    const record = currentMissingSave(workspace?.metadata), source = readRemoteWorkspaceAuthority(workspace?.metadata)?.source;
    if (!task || !workspace || !record || !source) return null;
    const before = record.told[input.issueId];
    if (!before && record.runId !== input.runId) {
      // Another task in the same folder: only one that had worked there misses anything.
      const [earlier] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
        sql`${heartbeatRuns.contextSnapshot}->>'issueId' = ${input.issueId}`, lt(heartbeatRuns.createdAt, new Date(record.foundAt)),
        sql`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'->>'workspaceId' = ${input.workspaceId}`)).limit(1);
      if (!earlier) return null;
    }
    // The repositories of the task's own source, and those added to the task later, which are prepared from their own rows.
    const added = await tx.select().from(executionWorkspaceRepositories).where(and(eq(executionWorkspaceRepositories.companyId, input.companyId),
      eq(executionWorkspaceRepositories.executionWorkspaceId, input.workspaceId)));
    const all: Repository[] = [
      ...(source.kind === "git" ? [{ path: ".", repoUrl: source.repoUrl, refused: record.refused.includes("."), head: record.heads?.["."] }] : []),
      ...(source.repositories ?? []).map(({ repoUrl, relativePath: path }) => ({ path, repoUrl, refused: record.refused.includes(path), head: record.heads?.[path] })),
      ...added.map(({ repoUrl, relativePath: path, state, pinnedCommit: commit, branchName: branch }) => ({ path, repoUrl, refused: state !== "ready", head: { commit, branch } }))];
    const refused = all.filter(repository => repository.refused), paths = refused.map(repository => repository.path).sort();
    const opened = all.filter(repository => !repository.refused && before?.refused.includes(repository.path));
    let heard = false;
    if (before) {
      const [told] = before.runId && before.runId !== input.runId ? await tx.select({ status: heartbeatRuns.status }).from(heartbeatRuns)
        .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, before.runId))) : [];
      heard = before.runId === null || told?.status === "succeeded";
    }
    const whole = record.older ? olderNotice(record.older.savedAt, record.savedAt, refused) : firstNotice(all.filter(repository => !repository.refused), refused);
    // No later start asks the main repository again, so there is no news of it.
    const still = refused.filter(repository => repository.path !== ".");
    const changed = [opened.length ? `${names(opened)} could be fetched now and is in the folder.` : "",
      still.length ? `The remote of ${names(still)} still refuses access, so that is not in the folder.` : ""].filter(Boolean).join(" ");
    const news = [opened.length ? `${capital(theRepositories(opened))} ${several(opened) ? "are" : "is"} in the folder now.` : "",
      still.length ? `${capital(theRepositories(still))} ${several(still) ? "are" : "is"} still missing: access to ${several(still) ? "them" : "it"} is refused.` : ""].filter(Boolean).join(" ");
    const say = async (key: string, body: string, title: string, tone: "warning" | "info") => {
      const clientRequestId = `missing-save:${record.snapshotId}${key}`;
      const { issueService } = await import("./issues.js");
      await issueService(tx as unknown as Db).addComment(input.issueId, body, {}, { authorType: "system", clientRequestId, presentation: { ...systemNoticePresentation({ tone, title }), detailsDefaultOpen: true } });
    };
    // Each stands open: closed, only its title is seen, and a person must not have to look for what is missing or back.
    if (!before) await say("", whole.person, record.older ? "Newest files are missing" : "Saved files are missing", "warning");
    else if (JSON.stringify(before.refused) !== JSON.stringify(paths) && changed) {
      await say(`:${input.runId}:${createHash("sha256").update(JSON.stringify(paths)).digest("hex").slice(0, 16)}`, news, "Repositories of this task", still.length ? "warning" : "info");
    }
    await changeCurrent(tx, workspace, () => ({ told: { ...record.told, [input.issueId]: { runId: heard ? null : input.runId, refused: paths } } }));
    return !heard ? whole.agent : changed ? NOTICE + changed : null;
  });
}
