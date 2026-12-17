import { createHash } from "node:crypto";
import { isDeepStrictEqual } from "node:util";
import { and, eq } from "drizzle-orm";
import { executionWorkspaces, executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, remoteWorkspaceSourceSchema, type RemoteWorkspaceSource } from "@paperclipai/shared";
import { unprocessable } from "../errors.js";

/**
 * Ours: a project workspace source may name a BASE, a committed saved version of a workspace prepared from that same
 * source (project_workspaces.metadata.remoteWorkspaceBaseSnapshotId). A new task's workspace whose source and provision
 * command equal the base's starts from it: preparation restores the base and adopts it as the workspace's first saved
 * version, so the prepared folder is not captured before the task's first turn. The task starts at the base's commits.
 */
export const REMOTE_WORKSPACE_BASE_KEY = "remoteWorkspaceBaseSnapshotId";
const MARKER_KEY = "remoteWorkspaceBase";
const MARKER_SCHEMA = "paperclip.remote-workspace-base.v1";

type Marker = { schema: typeof MARKER_SCHEMA; projectWorkspaceId: string; source: RemoteWorkspaceSource; provisionSha256: string };

export const provisionSha256 = (command: string | null | undefined) => createHash("sha256").update(command?.trim() ?? "").digest("hex");

function readMarker(metadata: Record<string, unknown> | null | undefined): Marker | null {
  const value = metadata?.[MARKER_KEY] as Record<string, unknown> | undefined;
  if (!value || value.schema !== MARKER_SCHEMA || typeof value.projectWorkspaceId !== "string"
    || typeof value.provisionSha256 !== "string" || !/^[a-f0-9]{64}$/.test(value.provisionSha256)) return null;
  const source = remoteWorkspaceSourceSchema.safeParse(value.source);
  return source.success ? { schema: MARKER_SCHEMA, projectWorkspaceId: value.projectWorkspaceId, source: source.data,
    provisionSha256: value.provisionSha256 } : null;
}

/**
 * The project update path's check of a named base, in its transaction: a committed version, in the same company, of a
 * workspace reserved from THIS project workspace. On success the version is marked as a base with the source and the
 * provision command it was prepared from; only a marked version is ever adopted.
 */
export async function markRemoteWorkspaceBase(db: Pick<Db, "select" | "update">, input: {
  companyId: string; projectWorkspaceId: string; snapshotId: string;
}) {
  const invalid = () => unprocessable("A workspace base must be a committed saved version of a workspace prepared from this project workspace.",
    { code: "remote_workspace_base_invalid" });
  if (!/^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/.test(input.snapshotId)) throw invalid();
  const [row] = await db.select({ snapshot: executionWorkspaceSnapshots, workspace: executionWorkspaces })
    .from(executionWorkspaceSnapshots).innerJoin(executionWorkspaces, and(
      eq(executionWorkspaces.id, executionWorkspaceSnapshots.executionWorkspaceId),
      eq(executionWorkspaces.companyId, executionWorkspaceSnapshots.companyId)))
    .where(and(eq(executionWorkspaceSnapshots.id, input.snapshotId), eq(executionWorkspaceSnapshots.companyId, input.companyId)));
  const authority = readRemoteWorkspaceAuthority(row?.workspace.metadata);
  // The workspace's own commands (metadata.config, as readExecutionWorkspaceConfig reads them). A base prepared with a runtime
  // provision command carries that command's output, which a task that adopts it would not have run.
  const config = (row?.workspace.metadata?.config ?? {}) as Record<string, unknown>;
  const command = (value: unknown) => typeof value === "string" && value.trim() ? value : null;
  if (!row || row.snapshot.status !== "committed" || !row.snapshot.objectKey || !row.snapshot.manifestDigest
    || row.snapshot.metadata?.sealedAs !== undefined || row.workspace.projectWorkspaceId !== input.projectWorkspaceId || !authority
    || command(config.runtimeProvisionCommand)) {
    throw invalid();
  }
  const marker: Marker = { schema: MARKER_SCHEMA, projectWorkspaceId: input.projectWorkspaceId, source: authority.source,
    provisionSha256: provisionSha256(command(config.provisionCommand)) };
  await db.update(executionWorkspaceSnapshots).set({ metadata: { ...row.snapshot.metadata, [MARKER_KEY]: marker }, updatedAt: new Date() })
    .where(and(eq(executionWorkspaceSnapshots.id, row.snapshot.id), eq(executionWorkspaceSnapshots.companyId, input.companyId),
      eq(executionWorkspaceSnapshots.status, "committed")));
}

/**
 * The base a new workspace may start from, read inside the preparation's authority transaction: the version its project
 * workspace names, still committed, in the same company, marked as a base OF THAT project workspace, prepared from exactly
 * this source and provision command. Anything else is null and preparation takes its ordinary path.
 */
export async function adoptableRemoteWorkspaceBase(db: Pick<Db, "select">, input: {
  companyId: string; projectWorkspaceId: string | null; source: RemoteWorkspaceSource; provisionCommand: string | null | undefined;
  baseSnapshotId: unknown;
}) {
  if (!input.projectWorkspaceId || typeof input.baseSnapshotId !== "string") return null;
  const [base] = await db.select().from(executionWorkspaceSnapshots).where(and(
    eq(executionWorkspaceSnapshots.id, input.baseSnapshotId), eq(executionWorkspaceSnapshots.companyId, input.companyId),
    eq(executionWorkspaceSnapshots.status, "committed")));
  const marker = readMarker(base?.metadata);
  if (!base || !marker || marker.projectWorkspaceId !== input.projectWorkspaceId || base.metadata?.sealedAs !== undefined
    || !base.objectKey || !base.sha256 || !base.byteSize || !base.key || !base.manifestDigest) return null;
  const [owner] = await db.select({ projectWorkspaceId: executionWorkspaces.projectWorkspaceId }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.id, base.executionWorkspaceId), eq(executionWorkspaces.companyId, input.companyId)));
  if (owner?.projectWorkspaceId !== input.projectWorkspaceId) return null;
  if (!isDeepStrictEqual(remoteWorkspaceSourceSchema.parse(input.source), marker.source)
    || marker.provisionSha256 !== provisionSha256(input.provisionCommand)) return null;
  return base;
}
