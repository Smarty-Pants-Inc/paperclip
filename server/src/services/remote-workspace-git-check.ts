import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaceSnapshots, type Db } from "@paperclipai/db";
import type { workspaceArchive } from "./remote-workspace-snapshot-archive.js";

/**
 * What a save's capture checked in its Git repositories, so that the next capture checks only what changed.
 *
 * Checking a large history costs more than the rest of a save, and most turns don't touch it. A full capture names
 * every repository and pack that passed by a digest of its content (gitContents in remote-workspace-snapshot-archive.ts),
 * and the server keeps those names with the save, written in the transaction that commits it. The next capture gets
 * the names of its parent save as an argument. It leaves out a check only for content with a listed name, so a record
 * that is missing, cut short, from another version of the check or of Git, or for other files costs the whole check
 * and never skips one. No file in the sandbox is believed, and a rebuilt sandbox needs none.
 */
export type WorkspaceGitCheck = NonNullable<Awaited<ReturnType<typeof workspaceArchive>>["gitCheck"]>;
/** How much of the check a capture had to run. */
export type WorkspaceGitCheckRuns = NonNullable<Awaited<ReturnType<typeof workspaceArchive>>["gitCheckRuns"]>;

/** The version of the check. workspaceArchive has the same one, because it also runs alone in a sandbox. */
const SCHEMA: WorkspaceGitCheck["schema"] = "paperclip.workspace-git-check.v1";
const METADATA_KEY = "gitCheck";
const MAX_DIGESTS = 150;

const digests = (value: unknown): value is string[] => Array.isArray(value) && value.length <= MAX_DIGESTS
  && value.every(item => typeof item === "string" && /^[a-f0-9]{64}$/.test(item));

/** Reads a capture's record. Anything but the exact form is no record. */
export function readWorkspaceGitCheck(value: unknown): WorkspaceGitCheck | null {
  if (!value || typeof value !== "object") return null;
  const { schema, states, packs } = value as Record<string, unknown>;
  if (schema !== SCHEMA || !digests(states) || !digests(packs)
    || !states.length && !packs.length || states.length + packs.length > MAX_DIGESTS) return null;
  return { schema, states: [...states], packs: [...packs] };
}

export function readWorkspaceGitCheckRuns(value: unknown): WorkspaceGitCheckRuns | null {
  if (!value || typeof value !== "object") return null;
  const { repositories, histories, packs } = value as Record<string, unknown>;
  const count = (item: unknown): item is number => Number.isSafeInteger(item) && (item as number) >= 0;
  return count(repositories) && count(histories) && count(packs) ? { repositories, histories, packs } : null;
}

/** The record of a published save of this workspace, or null. It names its save, so a copied record is none. */
export async function savedWorkspaceGitCheck(db: Pick<Db, "select">, input: {
  companyId: string; workspaceId: string; snapshotId: string;
}): Promise<WorkspaceGitCheck | null> {
  const [row] = await db.select({ record: sql<unknown>`${executionWorkspaceSnapshots.metadata}->${METADATA_KEY}::text` })
    .from(executionWorkspaceSnapshots).where(and(eq(executionWorkspaceSnapshots.id, input.snapshotId),
      eq(executionWorkspaceSnapshots.companyId, input.companyId), eq(executionWorkspaceSnapshots.executionWorkspaceId, input.workspaceId),
      eq(executionWorkspaceSnapshots.status, "committed")));
  const record = row?.record as { snapshotId?: unknown } | null | undefined;
  return record?.snapshotId === input.snapshotId ? readWorkspaceGitCheck(record) : null;
}

/** The save's metadata with this record. Use it only in the transaction that publishes the capture it came from. */
export function withWorkspaceGitCheck(snapshotId: string, check: WorkspaceGitCheck) {
  return sql`coalesce(${executionWorkspaceSnapshots.metadata}, '{}'::jsonb) || ${JSON.stringify({
    [METADATA_KEY]: { ...check, snapshotId } })}::jsonb`;
}
