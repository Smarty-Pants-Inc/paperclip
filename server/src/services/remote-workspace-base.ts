import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, eq, inArray, like, ne, or } from "drizzle-orm";
import { executionWorkspaceRepositories, executionWorkspaces, executionWorkspaceSnapshots, heartbeatRunEvents, heartbeatRuns,
  nativeRunFinalizations, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceSourceSchema, type RemoteWorkspaceSource } from "@paperclipai/shared";
import { forbidden, unprocessable } from "../errors.js";
import type { AuthorizationActor } from "./authorization.js";
import { assertExecutionWorkspaceRecordAccess } from "./task-workspace-access.js";

/**
 * Ours: a project workspace source may name a BASE (project_workspaces.metadata.remoteWorkspaceBaseSnapshotId): the clean
 * PREPARATION of a workspace prepared from that same source, its first saved version, taken before any agent turn and
 * never written to after. A new task's workspace whose source, provision command and environment equal the base's starts
 * from it: preparation restores the base, adopts it as the workspace's first saved version and runs the provision command
 * again, so the prepared folder is not captured before the task's first turn. The task starts at the base's commits.
 */
export const REMOTE_WORKSPACE_BASE_KEY = "remoteWorkspaceBaseSnapshotId";
const MARKER_KEY = "remoteWorkspaceBase";
const MARKER_SCHEMA = "paperclip.remote-workspace-base.v2";
/** Set to "off" to stop NEW adoptions without a revert; versions already adopted keep being read and collected. */
export const REMOTE_WORKSPACE_BASE_ADOPTION_SETTING = "PAPERCLIP_REMOTE_WORKSPACE_BASE_ADOPTION";
export const remoteWorkspaceBaseAdoptionEnabled = () => process.env[REMOTE_WORKSPACE_BASE_ADOPTION_SETTING] !== "off";

type Marker = { schema: typeof MARKER_SCHEMA; projectWorkspaceId: string; source: RemoteWorkspaceSource;
  provisionCommandSha256: string | null; environmentId: string | null };
type SnapshotRow = typeof executionWorkspaceSnapshots.$inferSelect;
type WorkspaceRow = typeof executionWorkspaces.$inferSelect;
type Reader = Pick<Db, "select">;

/** The digest the provision journal records for a command (provisionRemoteWorkspace): of the command as run. */
export const provisionCommandSha256 = (command: string | null | undefined) =>
  command?.trim() ? createHash("sha256").update(command).digest("hex") : null;

const UUID = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;
const TERMINAL_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
// As the preparation-only writer check reads a run that never reached runtime (remote-workspace-unsaved-files-settlement.ts).
const WORK_STARTED_EVENT_TYPES = ["adapter.invoke", "adapter.progress"];
const WORK_STARTED_EVENT_PREFIXES = ["turn.", "provider.", "native.process_"];

function readMarker(metadata: Record<string, unknown> | null | undefined): Marker | null {
  const value = metadata?.[MARKER_KEY] as Record<string, unknown> | undefined;
  const digest = value?.provisionCommandSha256, environmentId = value?.environmentId;
  if (!value || value.schema !== MARKER_SCHEMA || typeof value.projectWorkspaceId !== "string"
    || !(digest === null || typeof digest === "string" && /^[a-f0-9]{64}$/.test(digest))
    || !(environmentId === null || typeof environmentId === "string")) return null;
  const source = remoteWorkspaceSourceSchema.safeParse(value.source);
  return source.success ? { schema: MARKER_SCHEMA, projectWorkspaceId: value.projectWorkspaceId, source: source.data,
    provisionCommandSha256: digest as string | null, environmentId: environmentId as string | null } : null;
}

/**
 * Whether a saved version is a clean PREPARATION, and what it was prepared with. All of: the workspace's first version,
 * committed by its 'initial' save; the run that took it never reached runtime (no runtime resolution, session, process,
 * finalization or work-started event) and has ended; the workspace's authority still holds it, clean and released; no
 * other version, no task repository, no recovered files and no saved repository beyond its source; a provision journal
 * with the command it ran (its digest) and no runtime provision. Anything else is null: a final, repository, recovery or
 * runtime-populated save is never a base.
 */
async function cleanPreparation(db: Reader, row: SnapshotRow, workspace: WorkspaceRow) {
  const authority = readRemoteWorkspaceAuthority(workspace.metadata);
  if (row.generation !== 1 || row.status !== "committed" || row.metadata?.sealedAs !== undefined || !row.sourceRunId
    || !authority || authority.snapshotId !== row.id || authority.dirty || authority.writerRunId !== null) return null;
  const recovered = workspace.metadata?.remoteWorkspaceRecoveredFiles, recoverySources = workspace.metadata?.remoteWorkspaceRecoverySourceRunIds;
  if ((Array.isArray(recovered) && recovered.length) || (Array.isArray(recoverySources) && recoverySources.length)) return null;
  // A workspace that ever took a recovered copy from another (recorded before each copy, kept through every save) may hold
  // that workspace's files whatever its copy records now say: never a base.
  if (workspace.metadata?.remoteWorkspaceRecoverySourceWorkspaces !== undefined) return null;
  // Every committed save records the repositories it saved: each must be one of the source's (none a task's own).
  const receipt = workspace.metadata?.remoteWorkspaceSnapshotRepositories as { snapshotId?: unknown; repositories?: unknown } | undefined;
  const sourceRepositories = authority.source.repositories ?? [];
  // Exactly the source's: an adopted workspace has no receipt of its own and is read as saving every declared repository,
  // so a base that left one out (a provisioner pruned it, say) would fail the new task's checkout instead of cloning it.
  if (receipt?.snapshotId !== row.id || !Array.isArray(receipt.repositories) || receipt.repositories.length !== sourceRepositories.length
    || !receipt.repositories.every(saved => sourceRepositories.some(repository => isDeepStrictEqual(saved, repository)))
    || !sourceRepositories.every(repository => (receipt.repositories as unknown[]).some(saved => isDeepStrictEqual(saved, repository)))) return null;
  const [save] = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.id, row.sourceOperationId),
    eq(workspaceOperations.companyId, row.companyId), eq(workspaceOperations.executionWorkspaceId, row.executionWorkspaceId)));
  if (!save || save.phase !== "remote_workspace_snapshot" || save.status !== "succeeded" || save.metadata?.boundary !== "initial"
    || save.heartbeatRunId !== row.sourceRunId) return null;
  // The source its files were prepared from, as the initial save recorded it, and the primary repository and ref the
  // workspace was created with: the workspace's current source must be exactly these. A later reservation of the same
  // workspace takes the project's current source (an edited repository URL on the same project workspace, say) without
  // changing its saved files, so the base would otherwise be marked with, and adopted for, a source it does not hold.
  const savedSource = remoteWorkspaceSourceSchema.safeParse(save.metadata?.source);
  const primary = authority.source.kind === "git" ? { repoUrl: authority.source.repoUrl, ref: authority.source.ref } : { repoUrl: null, ref: null };
  if (!savedSource.success || !isDeepStrictEqual(savedSource.data, authority.source)
    || workspace.repoUrl !== primary.repoUrl || workspace.baseRef !== primary.ref) return null;
  // The environment the initial save was taken in, as its own receipt records it: releasing the run's sandbox (by default it
  // is destroyed) clears the authority's location, so that location cannot name it.
  const savedIn = (save.metadata?.exportCleanup as { environmentId?: unknown } | undefined)?.environmentId;
  if (typeof savedIn !== "string" || !UUID.test(savedIn)) return null;
  // A later save that found the folder unchanged keeps this version and leaves only an empty, deleted record of its own.
  const [other] = await db.select({ id: executionWorkspaceSnapshots.id }).from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.companyId, row.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, row.executionWorkspaceId),
    ne(executionWorkspaceSnapshots.id, row.id), ne(executionWorkspaceSnapshots.status, "deleted"))).limit(1);
  const [repository] = await db.select({ id: executionWorkspaceRepositories.id }).from(executionWorkspaceRepositories).where(and(
    eq(executionWorkspaceRepositories.companyId, row.companyId), eq(executionWorkspaceRepositories.executionWorkspaceId, row.executionWorkspaceId))).limit(1);
  if (other || repository) return null;
  const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, row.companyId), eq(heartbeatRuns.id, row.sourceRunId)));
  if (!run || !TERMINAL_RUN_STATUSES.includes(run.status) || run.runtimeModeResolvedAt || run.nativeSessionId || run.processPid
    || run.processGroupId || run.runnerInstanceId) return null;
  const [finalization] = await db.select({ runId: nativeRunFinalizations.runId }).from(nativeRunFinalizations)
    .where(and(eq(nativeRunFinalizations.companyId, row.companyId), eq(nativeRunFinalizations.runId, run.id))).limit(1);
  const [workStarted] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, run.id),
    or(inArray(heartbeatRunEvents.eventType, WORK_STARTED_EVENT_TYPES), ...WORK_STARTED_EVENT_PREFIXES.map(prefix => like(heartbeatRunEvents.eventType, `${prefix}%`))))).limit(1);
  if (finalization || workStarted) return null;
  // The provision journal of that run: index 0 is the provision command, index 1 the runtime provision command.
  const journal = await db.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, row.companyId),
    eq(workspaceOperations.executionWorkspaceId, row.executionWorkspaceId), eq(workspaceOperations.heartbeatRunId, run.id),
    eq(workspaceOperations.phase, "remote_workspace_provision")));
  const provision = journal.filter(entry => String(entry.metadata?.index) === "0");
  if (journal.some(entry => String(entry.metadata?.index) !== "0") || provision.length > 1
    || provision.some(entry => entry.status !== "succeeded" || typeof entry.metadata?.commandSha256 !== "string")) return null;
  return { authority, provisionCommandSha256: (provision[0]?.metadata?.commandSha256 as string | undefined) ?? null,
    environmentId: savedIn };
}

/**
 * The project update path's check of a named base, in its transaction: a clean preparation (above) of a workspace reserved
 * from THIS project workspace, named by a caller who may read that workspace's record and the task it was prepared for
 * (as a copy of another workspace's files requires). On success the version is marked as a base with the source, the
 * executed provision digest and the environment it was prepared with; only a marked version is ever adopted.
 */
export async function markRemoteWorkspaceBase(db: Db, input: {
  companyId: string; projectWorkspaceId: string; snapshotId: string; actor: AuthorizationActor | null;
}) {
  if (!input.actor) throw forbidden("Naming a workspace base needs a caller who may read the base's workspace.");
  const invalid = () => unprocessable("A workspace base must be the clean preparation of a workspace prepared from this project workspace: "
    + "its first saved version, taken before any agent turn and never written to after.", { code: "remote_workspace_base_invalid" });
  if (!UUID.test(input.snapshotId)) throw invalid();
  const [row] = await db.select({ snapshot: executionWorkspaceSnapshots, workspace: executionWorkspaces })
    .from(executionWorkspaceSnapshots).innerJoin(executionWorkspaces, and(
      eq(executionWorkspaces.id, executionWorkspaceSnapshots.executionWorkspaceId),
      eq(executionWorkspaces.companyId, executionWorkspaceSnapshots.companyId)))
    .where(and(eq(executionWorkspaceSnapshots.id, input.snapshotId), eq(executionWorkspaceSnapshots.companyId, input.companyId)));
  if (!row || row.workspace.projectWorkspaceId !== input.projectWorkspaceId || !row.snapshot.objectKey || !row.snapshot.manifestDigest) throw invalid();
  await assertExecutionWorkspaceRecordAccess(db, input.actor, input.companyId, row.workspace.id);
  const prepared = await cleanPreparation(db, row.snapshot, row.workspace);
  if (!prepared) throw invalid();
  const marker: Marker = { schema: MARKER_SCHEMA, projectWorkspaceId: input.projectWorkspaceId, source: prepared.authority.source,
    provisionCommandSha256: prepared.provisionCommandSha256, environmentId: prepared.environmentId };
  await db.update(executionWorkspaceSnapshots).set({ metadata: { ...row.snapshot.metadata, [MARKER_KEY]: marker }, updatedAt: new Date() })
    .where(and(eq(executionWorkspaceSnapshots.id, row.snapshot.id), eq(executionWorkspaceSnapshots.companyId, input.companyId),
      eq(executionWorkspaceSnapshots.status, "committed")));
}

/**
 * The base a new workspace may start from, read inside the preparation's authority transaction: the version its project
 * workspace names, marked as a base OF THAT project workspace, STILL a clean preparation, prepared from exactly this source,
 * with this provision command as run and in this environment. Anything else is null and preparation takes its ordinary path.
 */
export async function adoptableRemoteWorkspaceBase(db: Reader, input: {
  companyId: string; projectWorkspaceId: string | null; source: RemoteWorkspaceSource; provisionCommand: string | null | undefined;
  environmentId: string | null; baseSnapshotId: unknown;
}) {
  // A pointer written outside the update path (a project created with arbitrary metadata, say) that is no version id is
  // ignored, as a missing one is: it never reaches the uuid comparison.
  if (!remoteWorkspaceBaseAdoptionEnabled() || !input.projectWorkspaceId || typeof input.baseSnapshotId !== "string"
    || !UUID.test(input.baseSnapshotId)) return null;
  const [base] = await db.select().from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.id, input.baseSnapshotId), eq(executionWorkspaceSnapshots.companyId, input.companyId),
    eq(executionWorkspaceSnapshots.status, "committed")));
  const marker = readMarker(base?.metadata);
  if (!base || !marker || marker.projectWorkspaceId !== input.projectWorkspaceId
    || !base.objectKey || !base.sha256 || !base.byteSize || !base.key || !base.manifestDigest) return null;
  const [owner] = await db.select().from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.id, base.executionWorkspaceId), eq(executionWorkspaces.companyId, input.companyId)));
  if (owner?.projectWorkspaceId !== input.projectWorkspaceId) return null;
  const prepared = await cleanPreparation(db, base, owner);
  if (!prepared || !isDeepStrictEqual(prepared.authority.source, marker.source)
    || prepared.provisionCommandSha256 !== marker.provisionCommandSha256 || prepared.environmentId !== marker.environmentId) return null;
  if (!isDeepStrictEqual(remoteWorkspaceSourceSchema.parse(input.source), marker.source)
    || provisionCommandSha256(input.provisionCommand) !== marker.provisionCommandSha256 || input.environmentId !== marker.environmentId) return null;
  return base;
}
