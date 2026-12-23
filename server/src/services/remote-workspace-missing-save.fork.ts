// Fork: a task whose saved folder is gone from the object store goes on in a new folder of the same name, with its repositories
// fetched again. The record of the missing save is kept, and the person and the agent are told once.
import path from "node:path";
import { createHash } from "node:crypto";
import { and, desc, eq, inArray, lt, ne, sql } from "drizzle-orm";
import { agentWakeupRequests, executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRuns, issues, type Db } from "@paperclipai/db";
import { alias } from "drizzle-orm/pg-core";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { StorageService } from "../storage/index.js";
import { persistActivity } from "./activity-log.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { retryGoesOnWithout } from "./remote-workspace-missing-save-reason.fork.js";
import { INITIAL_RECIPE, initialRecipe } from "./remote-workspace-initial-recipe.js";

type Transaction = Parameters<Parameters<Db["transaction"]>[0]>[0];
type WorkspaceRow = typeof executionWorkspaces.$inferSelect;
type Workspace = Pick<WorkspaceRow, "id" | "companyId" | "metadata">;

/** The saves of a workspace that the store no longer had when a start needed them, the newest last. */
export const MISSING_SAVES = "remoteWorkspaceMissingSaves";
const SCHEMA = "paperclip.remote-workspace-missing-save.v1";
export type MissingSave = {
  schema: typeof SCHEMA; snapshotId: string; epoch: number; runId: string; foundAt: string;
  /** The object's key, without the prefix in the storage settings: a store that keeps versions can bring it back. */
  objectKey: string;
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
/** The missing save this workspace has been working without, or null when its folder came from a save. */
export function currentMissingSave(metadata: Record<string, unknown> | null | undefined): MissingSave | null {
  return readMissingSaves(metadata).at(-1) ?? null;
}

const WITNESSES = 8;
/** A store can be behind for a moment after a write, so it is asked again a little later before anything is given up. */
const SECOND_QUESTION_MS = 3_000;
/**
 * What the store says about an object it answered "not there" for: it is `there` after all; it is `missing`; or `nothing_found`,
 * where nothing proves that the store is the right one. A wrong bucket or key prefix answers "not there" for every
 * object, and then every task would begin with an empty folder. So the same setting must still find another saved folder of the
 * company that was stored before the missing one. A conversation or an attachment proves nothing about folders: a store can have
 * been moved without them. Neither does a folder saved later: after a wrong change those are the only ones there.
 * A store that doesn't answer throws, as every read of it does.
 */
export async function askStoreForMissingSave(db: Db, storage: StorageService,
  missing: { companyId: string; id: string; objectKey: string }): Promise<"there" | "missing" | "nothing_found"> {
  await new Promise(resolve => setTimeout(resolve, SECOND_QUESTION_MS));
  if ((await storage.headObject(missing.companyId, missing.objectKey)).exists) return "there";
  const save = alias(executionWorkspaceSnapshots, "missing_save");
  const others = await db.select({ key: executionWorkspaceSnapshots.objectKey }).from(executionWorkspaceSnapshots)
    .innerJoin(save, and(eq(save.companyId, executionWorkspaceSnapshots.companyId), eq(save.id, missing.id), lt(executionWorkspaceSnapshots.createdAt, save.createdAt)))
    .where(and(eq(executionWorkspaceSnapshots.companyId, missing.companyId), inArray(executionWorkspaceSnapshots.status, ["committed", "superseded"]),
      ne(executionWorkspaceSnapshots.objectKey, missing.objectKey)))
    .orderBy(desc(executionWorkspaceSnapshots.createdAt)).limit(WITNESSES);
  for (const { key } of others) if (key?.startsWith(`${missing.companyId}/`) && (await storage.headObject(missing.companyId, key)).exists) return "missing";
  return "nothing_found";
}

/**
 * Whether a person pressed Retry on the start that ended for want of this very save. The task had told them that this Retry goes
 * on without it. Another task may have saved a newer one in the same folder since: that one nobody gave up. Neither does a Retry
 * that the server asks for itself, nor one through a board key, which is how an agent with a grant asks: that is not a person's decision.
 */
export async function askedByRetry(db: Db, input: { companyId: string; runId: string; snapshotId: string }): Promise<boolean> {
  const source = alias(heartbeatRuns, "retried_run"), intent = sql`${agentWakeupRequests.payload}->'taskRetry'`;
  const [retried] = await db.select({ error: source.error }).from(heartbeatRuns)
    .innerJoin(agentWakeupRequests, and(eq(agentWakeupRequests.companyId, heartbeatRuns.companyId),
      sql`${agentWakeupRequests.id}::text = ${heartbeatRuns.contextSnapshot}->>'taskRetryRequestId'`,
      eq(agentWakeupRequests.reason, "task_retry"), eq(agentWakeupRequests.requestedByActorType, "user")))
    .innerJoin(source, and(eq(source.companyId, heartbeatRuns.companyId), sql`${source.id}::text = ${intent}->>'sourceRunId'`))
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.runId),
      sql`${intent}->>'actorSource' <> 'board_key'`, sql`${intent}->>'initiatedBy' is null`)).limit(1);
  return retryGoesOnWithout(retried?.error) === input.snapshotId;
}

/** The task's own record of a save that isn't there, with the key by which the store's keeper finds it. */
export async function recordMissingSave(db: Db, input: { companyId: string; workspaceId: string; runId: string; snapshotId: string; epoch: number;
  objectKey: string; setAside: boolean }) {
  const { companyId, workspaceId, runId, ...details } = input;
  await persistActivity(db, { companyId, actorType: "system", actorId: "remote-workspaces", action: "workspace.snapshot_missing",
    entityType: "execution_workspace", entityId: workspaceId, runId, details });
}

/**
 * Makes the workspace one without a save, for the run that holds it, and records the save it had. From here on every start
 * takes the road of a first folder. The save's own row stays committed. The next save has no parent, so nothing counts as its
 * newer state, and the clean-up, which wants a verified descendant, never deletes it.
 * The caller holds the task and the run.
 */
export async function setMissingSaveAside(tx: Transaction, input: { workspace: Workspace; authority: RemoteWorkspaceAuthority; runId: string; directory: string; objectKey: string }) {
  const scope = and(eq(executionWorkspaces.companyId, input.workspace.companyId), eq(executionWorkspaces.id, input.workspace.id));
  const [workspace] = await tx.select().from(executionWorkspaces).where(scope).for("update");
  const current = readRemoteWorkspaceAuthority(workspace?.metadata), { snapshotId, epoch } = input.authority;
  if (!workspace || !current || !snapshotId || current.snapshotId !== snapshotId || current.epoch !== epoch
    || current.writerRunId !== input.runId || current.dirty) throw new Error("remote_workspace_authority_changed");
  const { [INITIAL_RECIPE]: _recipe, remoteWorkspaceSnapshotRepositories: _saved, ...metadata } = workspace.metadata!;
  const branches = Object.fromEntries((initialRecipe(workspace)?.repositories ?? []).flatMap(({ path, branch }) => branch ? [[path, branch]] : []));
  const missing: MissingSave = { schema: SCHEMA, snapshotId, epoch, runId: input.runId, foundAt: new Date().toISOString(), objectKey: input.objectKey,
    directory: input.directory, branches, refused: [], told: {} };
  const next: RemoteWorkspaceAuthority = { ...current, snapshotId: null, location: null };
  const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...metadata, remoteWorkspace: next,
    [MISSING_SAVES]: [...readMissingSaves(workspace.metadata), missing] }, updatedAt: new Date() }).where(scope).returning();
  await recordMissingSave(tx as unknown as Db, { companyId: workspace.companyId, workspaceId: workspace.id, runId: input.runId, snapshotId, epoch,
    objectKey: input.objectKey, setAside: true });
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

/** A repository as a person knows it: the last part of its address, never the address. */
function repositoryName(repoUrl: string) {
  const name = path.posix.basename(repoUrl.replace(/[?#].*$/u, "").replace(/[/:]+$/u, "").replace(/^.*:(?!\/\/)/u, "")).replace(/\.git$/iu, "");
  return /^[A-Za-z0-9._-]{1,100}$/u.test(name) ? name : "a repository";
}
const listed = (names: string[]) => names.length < 2 ? names.join("") : `${names.slice(0, -1).join(", ")} and ${names.at(-1)}`;

type Repository = { path: string; repoUrl: string; refused: boolean; head?: { commit: string | null; branch: string | null } };
const NOTICE = "This is a Paperclip system notice, not a message from a person. ";
const names = (repositories: Repository[]) => listed([...new Set(repositories.map(({ repoUrl }) => repositoryName(repoUrl)))]);
const standing = (repositories: Repository[]) => listed([...new Set(repositories.map(({ repoUrl, head }) => repositoryName(repoUrl) + (head?.commit
  ? ` (${head.branch ? `branch ${head.branch}` : "no branch"}, commit ${head.commit.slice(0, 12)})` : "")))]);
function firstNotice(fetched: Repository[], refused: Repository[]) {
  const without = refused.length ? ` The remote of ${names(refused)} refused access, so that is not in it.` : "";
  // The main repository's place is the folder itself, which has files by the next start.
  const main = refused.filter(repository => repository.path === ".");
  return {
    person: `The saved files of this task are missing in the store. The task goes on in the same conversation, in a new folder${
      fetched.length ? `, with ${names(fetched)} fetched again` : ""}.${without} Files that were neither pushed nor attached to the task are not in it.${
      main.length ? ` No later start fetches ${names(main)} by itself. Once its remote gives access again, ask the agent here to fetch it into the folder.` : ""}`,
    agent: `${NOTICE}The saved files of this task are missing in the store. You go on in the same conversation, in a new folder with the same path. ${
      fetched.length ? `In it, fetched again from the remote: ${standing(fetched)}.` : "It is empty."}${without} `
      + "Don't count on anything else you remember from before. A commit counts only if it is in these repositories now. "
      + "Commits you had not pushed, stashes, uncommitted changes, files outside these repositories and installed packages are gone. "
      + "If you had pushed a branch of your own, switch to it. Look before you rely on a file. "
      + (main.length ? `No later start fetches ${names(main)}. When the person says that its remote gives access again, fetch it into this folder yourself. ` : "") + "The person has been told.",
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
    const whole = firstNotice(all.filter(repository => !repository.refused), refused);
    // No later start asks the main repository again, so there is no news of it.
    const still = refused.filter(repository => repository.path !== ".");
    const changed = [opened.length ? `${names(opened)} could be fetched now and is in the folder.` : "",
      still.length ? `The remote of ${names(still)} still refuses access, so that is not in the folder.` : ""].filter(Boolean).join(" ");
    const say = async (key: string, body: string, title: string, tone: "warning" | "info") => {
      const clientRequestId = `missing-save:${record.snapshotId}${key}`;
      const { issueService } = await import("./issues.js");
      await issueService(tx as unknown as Db).addComment(input.issueId, body, {}, { authorType: "system", clientRequestId, presentation: systemNoticePresentation({ tone, title }) });
    };
    if (!before) await say("", whole.person, "Saved files are missing", "warning");
    else if (JSON.stringify(before.refused) !== JSON.stringify(paths) && changed) {
      await say(`:${input.runId}:${createHash("sha256").update(JSON.stringify(paths)).digest("hex").slice(0, 16)}`, changed, "Repositories of the new folder", still.length ? "warning" : "info");
    }
    await changeCurrent(tx, workspace, () => ({ told: { ...record.told, [input.issueId]: { runId: heard ? null : input.runId, refused: paths } } }));
    return !heard ? whole.agent : changed ? NOTICE + changed : null;
  });
}
