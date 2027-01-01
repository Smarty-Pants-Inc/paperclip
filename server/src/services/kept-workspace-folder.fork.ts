// Fork: a conversation belongs to the folder it ran in, by name. What a failed run left in that folder is given up as content,
// never as a name: the start that goes on in the saved conversation gets a folder of the same name in another sandbox. The
// given-up folder keeps its unverified files, so its name is never used again in the sandbox that holds them.
import path from "node:path";
import { and, eq, inArray, ne, sql } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db, type executionWorkspaces } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import { REPLACE_BEFORE_REUSE_KEY, REPLACE_BEFORE_REUSE_SCHEMA, type ReplaceBeforeReuseMarker } from "./native-runtime/predecessor-retirement.js";
import { ABANDONED_EPOCH_HISTORY, REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA } from "./remote-workspace-epoch-abandonment.js";

type Receipt = { schema: string; released?: unknown; location: { providerLeaseId: string; remoteCwd: string } };
type Metadata = Record<string, unknown> | null | undefined;

/** What a start that has a saved conversation asks of its folder. No directory: it gets the folder it would get without this. */
export type ConversationFolder = { sessionId: string; directory: string | null;
  reason: "never_given_up" | "no_saved_files" | "migrated" | "no_saved_turn" | "other_workspace" | "other_model" | "not_openable_elsewhere" | "given_up" };

function abandonedFolders(metadata: Metadata): Receipt[] {
  const receipts = metadata?.remoteWorkspaceAbandonedEpochs;
  return (Array.isArray(receipts) ? receipts as Array<Partial<Receipt>> : []).filter((receipt): receipt is Receipt =>
    receipt?.schema === REMOTE_WORKSPACE_ABANDONED_EPOCH_SCHEMA && typeof receipt.location?.providerLeaseId === "string"
      && typeof receipt.location.remoteCwd === "string");
}

/** The sandboxes that have, or had, unverified files of this workspace in a folder of this name, as far as the record goes back. Released
 * receipts count too. */
function sandboxesHolding(metadata: Metadata, directory: string): string[] {
  return [...new Set(abandonedFolders(metadata).filter(({ location }) => path.posix.basename(location.remoteCwd) === directory)
    .map(({ location }) => location.providerLeaseId))];
}

/** The record has a fixed length. Once it is full, an older folder can be missing from it: then any sandbox that this workspace has worked
 * in before may hold one, and only a new sandbox is known to hold none. */
const recordIsFull = (metadata: Metadata) => Array.isArray(metadata?.remoteWorkspaceAbandonedEpochs)
  && metadata.remoteWorkspaceAbandonedEpochs.length >= ABANDONED_EPOCH_HISTORY;

/** Whether this sandbox has, or may have, given-up files in a folder of this name. The lease is the one that this start has just taken. */
export async function folderNameTaken(db: Db, metadata: Metadata, lease: { id: string; companyId: string; providerLeaseId: string | null },
  directory: string): Promise<boolean> {
  if (lease.providerLeaseId === null) return false;
  if (sandboxesHolding(metadata, directory).includes(lease.providerLeaseId)) return true;
  if (!recordIsFull(metadata)) return false;
  const [earlier] = await db.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, lease.companyId),
    eq(environmentLeases.providerLeaseId, lease.providerLeaseId), ne(environmentLeases.id, lease.id))).limit(1);
  return !!earlier;
}

/**
 * The name of the folder that this saved run's conversation belongs to, or null: a new name and a new conversation, never a
 * refusal. It says nothing about who may go on in the conversation; that is decided before, when the session is chosen.
 */
export async function conversationFolder(db: Db, input: { companyId: string; workspaceId: string; saveRunId: string }): Promise<string | null> {
  const [saved] = await db.select({
    workspaceId: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,binding,executionWorkspaceId}'`,
    root: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{sessionCheckpoint,workingDirectory}'`,
  }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.saveRunId)));
  if (saved?.workspaceId !== input.workspaceId || !saved.root || !path.posix.isAbsolute(saved.root)) return null;
  // Only a folder this server named: a migrated workspace's root is its sandbox's own directory.
  const directory = path.posix.basename(saved.root);
  return path.posix.basename(path.posix.dirname(saved.root)) === ".paperclip-workspaces" && directory.startsWith(input.workspaceId)
    && /^(?:-[1-9][0-9]*-[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12})?$/.test(directory.slice(input.workspaceId.length)) ? directory : null;
}

/** The next start of this workspace takes another sandbox than these. They stay as they are. */
async function leaveSandboxes(db: Db, input: { companyId: string; workspaceId: string; runId: string; providerLeaseIds: string[] }) {
  const { companyId, providerLeaseIds } = input;
  if (providerLeaseIds.length) await db.transaction(async tx => {
    // A lease that is being released is locked by that release, which may wait for this workspace: never wait for it here.
    const leases = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(
      eq(environmentLeases.companyId, companyId), eq(environmentLeases.executionWorkspaceId, input.workspaceId),
      inArray(environmentLeases.providerLeaseId, providerLeaseIds),
      sql`not (coalesce(${environmentLeases.metadata}, '{}'::jsonb) ? ${REPLACE_BEFORE_REUSE_KEY})`)).for("update", { skipLocked: true });
    if (!leases.length) return;
    const marker: ReplaceBeforeReuseMarker = { schema: REPLACE_BEFORE_REUSE_SCHEMA, runId: input.runId, predecessorRunId: null,
      recordedAt: new Date().toISOString() };
    await tx.update(environmentLeases).set({ updatedAt: new Date(),
      metadata: sql`coalesce(${environmentLeases.metadata}, '{}'::jsonb) || ${JSON.stringify({ [REPLACE_BEFORE_REUSE_KEY]: marker })}::jsonb`,
    }).where(and(eq(environmentLeases.companyId, companyId), inArray(environmentLeases.id, leases.map(lease => lease.id))));
  });
}

/**
 * For a start that has no saved conversation to go on in, for example a person's message while the files were being given up. It needs no
 * folder of a certain name, only the last saved files, but a sandbox that still holds given-up files may give and take none any more: it
 * gets another one. Reads and changes nothing where no folder of this workspace was given up.
 */
export async function leaveSandboxesWithGivenUpFiles(db: Db, input: { companyId: string; runId: string;
  workspace: Pick<typeof executionWorkspaces.$inferSelect, "id" | "metadata"> }) {
  const { metadata, id: workspaceId } = input.workspace, authority = readRemoteWorkspaceAuthority(metadata);
  // Without a save there would be no files in another sandbox, and a migrated folder exists in its own one only.
  if (!authority?.snapshotId || metadata?.nativeWorkspaceMigration !== undefined) return;
  // Only while they are held: the hold is what keeps that sandbox from being removed once it is replaced.
  const holding = new Set(abandonedFolders(metadata).filter(receipt => receipt.released == null).map(({ location }) => location.providerLeaseId));
  holding.delete(authority.location?.providerLeaseId ?? "");
  await leaveSandboxes(db, { companyId: input.companyId, workspaceId, runId: input.runId, providerLeaseIds: [...holding] });
}

/**
 * For a start that holds this workspace, before it takes a sandbox. Who may go on in the conversation is not asked here: the start
 * has this session only because the ordinary preparation (prepareHeartbeatSession) gave it to this person, as on any task. The folder
 * name of the save it will open, and a mark on every sandbox that holds given-up files under that name, so that it gets another.
 * Reads nothing where no folder of this workspace was ever given up.
 */
export async function conversationFolderForStart(db: Db, input: { companyId: string; agentId: string; issueId: string; sessionId: string;
  run: { id: string; createdAt: Date }; workspace: Pick<typeof executionWorkspaces.$inferSelect, "id" | "metadata" | "providerRef">;
  /** The model this start will use. */
  model: string | null }): Promise<ConversationFolder> {
  const { companyId, issueId, sessionId, run, workspace } = input;
  const none = (reason: ConversationFolder["reason"]): ConversationFolder => ({ sessionId, directory: null, reason });
  const authority = readRemoteWorkspaceAuthority(workspace.metadata);
  if (!authority?.snapshotId) return none("no_saved_files");
  if (workspace.metadata?.nativeWorkspaceMigration !== undefined) return none("migrated");
  const current = authority.location?.remoteCwd ?? workspace.providerRef;
  if (current !== null && !abandonedFolders(workspace.metadata).length) return none("never_given_up");
  const { findNativeSessionResumeRun } = await import("./native-runtime/native-session-resume.js");
  const saved = await findNativeSessionResumeRun(db, { companyId, agentId: input.agentId, issueId, normalizedSessionId: sessionId,
    currentRunId: run.id, beforeCreatedAt: run.createdAt });
  if (!saved) return none("no_saved_turn");
  const directory = await conversationFolder(db, { companyId, workspaceId: workspace.id, saveRunId: saved.id });
  if (!directory) return none("other_workspace");
  // Also while the conversation works in another sandbox: that one can be lost, and then the old one would be offered again.
  const known = recordIsFull(workspace.metadata) ? (await db.selectDistinct({ id: environmentLeases.providerLeaseId }).from(environmentLeases)
    .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.executionWorkspaceId, workspace.id)))).flatMap(({ id }) => id ?? [])
    : sandboxesHolding(workspace.metadata, directory);
  const holding = known.filter(id => id !== authority.location?.providerLeaseId);
  if (!holding.length && current !== null && path.posix.basename(current) === directory) return none("never_given_up");
  // In its own sandbox a conversation goes on with another model, in another one it does not: its save opens only with the model it had.
  // Under the same name this start would insist on it and end; in a new folder it begins a new conversation and answers.
  const [before] = await db.select({ model: sql<string | null>`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,model}'` }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, saved.id)));
  // Such a start stays in its sandbox: in another one it would insist on the old conversation all the same.
  if (before?.model && input.model && before.model !== input.model) return none("other_model");
  // Without a save that another sandbox may open, the same name would turn this start's new conversation into a refused start.
  const { savedConversationOpensElsewhere } = await import("./native-runtime/native-retired-backup-source.js");
  const opensElsewhere = await savedConversationOpensElsewhere(db, { companyId, issueId, writerRunId: saved.id, sessionId });
  // Also when it opens nowhere else and a new one begins: a sandbox whose files were given up may be one that gives none out any more.
  await leaveSandboxes(db, { companyId, workspaceId: workspace.id, runId: run.id, providerLeaseIds: holding });
  return opensElsewhere ? { sessionId, directory, reason: "given_up" } : none("not_openable_elsewhere");
}
