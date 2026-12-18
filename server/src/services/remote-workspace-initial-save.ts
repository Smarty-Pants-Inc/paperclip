import { and, eq } from "drizzle-orm";
import { executionWorkspaces, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { INITIAL_RECIPE, initialRecipe, recipeOwnsSource, type InitialRecipe } from "./remote-workspace-initial-recipe.js";
import { initialWorkspaceFingerprint, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { measureRunPhase } from "./execution-preparation-timing.js";
import { preparedRemoteWorkspaceSource, type WorkspaceSourceLease } from "./remote-workspace-lifecycle.js";

// Only an optimization for the current process. The prepared writer, recipe, operation journal and
// publication check, not this map, decide which source a replacement controller can commit.
type CheckOwner = () => Promise<void>;
const pending = new Map<string, Promise<void>>();
const changed = "remote_workspace_initial_capture_changed";

function key(companyId: string, workspaceId: string, runId: string, epoch: number, leaseId: string) {
  return JSON.stringify([companyId, workspaceId, runId, epoch, leaseId]);
}

export async function joinInitialSave(input: {
  workspace: { id: string; companyId: string }; runId: string;
}, expected: RemoteWorkspaceAuthority) {
  if (!expected.location) return;
  const flight = pending.get(key(input.workspace.companyId, input.workspace.id, input.runId, expected.epoch, expected.location.leaseId));
  if (!flight) return;
  // Do not transfer a finalizer's authority to the earlier writer. The boundary checks
  // its own claim after the join, before reserving its own save.
  await flight;
}

/** Serialize native admission with publication. An unverified capture may not claim to be
 * pristine once the provider is allowed to edit. All other runtimes still wait for a save. */
export async function initialSaveDispatch(db: Db, workspace: Parameters<typeof initialRecipe>[0], runId: string,
  mode: "native" | "legacy") {
  const recipe = initialRecipe(workspace);
  if (!recipe || recipe.runId !== runId || recipe.publication) return null;
  if (mode === "legacy") await pending.get(key(workspace.companyId, workspace.id, runId, recipe.epoch, recipe.location.leaseId));
  return db.transaction(async tx => {
    const scope = and(eq(executionWorkspaces.companyId, workspace.companyId), eq(executionWorkspaces.id, workspace.id));
    const [row] = await tx.select().from(executionWorkspaces).where(scope).for("update");
    const authority = readRemoteWorkspaceAuthority(row?.metadata);
    const current = row && initialRecipe(row);
    if (!row || !current?.sealedAt || !authority || !recipeOwnsSource(recipe, authority) || current.createdAt !== recipe.createdAt) {
      throw new Error("remote_workspace_authority_changed");
    }
    if (current.publication && authority.snapshotId) return mode === "legacy" ? "joined" : "published";
    if (mode !== "native") throw new Error("remote_workspace_initial_save_unverified");
    if (!current.admittedAt) {
      current.admittedAt = new Date().toISOString();
      await tx.update(executionWorkspaces).set({ metadata: { ...row.metadata, [INITIAL_RECIPE]: current }, updatedAt: new Date() }).where(scope);
    }
    return "overlap";
  });
}

async function reportFailure(db: Db, recipe: InitialRecipe) {
  await db.transaction(async tx => {
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, recipe.companyId), eq(executionWorkspaces.id, recipe.workspaceId))).for("update");
    const current = readRemoteWorkspaceAuthority(workspace?.metadata);
    if (!workspace || !current || current.snapshotId || !recipeOwnsSource(recipe, current)) return;
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(recipe.issueId,
      "The first workspace backup failed. The original workspace is still required. The next save must verify the files before the box can be discarded.",
      {}, { authorType: "system", clientRequestId: `initial-save-failed:${recipe.workspaceId}:${recipe.epoch}`,
        presentation: systemNoticePresentation({ tone: "warning", title: "Workspace backup pending" }) });
  });
}

/** Start the normal fenced save now, without making dispatch wait for capture or storage. */
export async function startInitialSave(input: {
  db: Db; recipe: InitialRecipe; target: RemoteWorkspaceTarget; lease: WorkspaceSourceLease; check: CheckOwner;
  save: (assertOwned: CheckOwner, verifyPreTurn: () => Promise<boolean>) => Promise<unknown>;
}) {
  const { db, recipe, target, check, save } = input;
  const { companyId, workspaceId, runId, epoch, location } = recipe;
  const id = key(companyId, workspaceId, runId, epoch, location.leaseId);
  const before = await measureRunPhase("workspace.remote.initial_fingerprint",
    () => initialWorkspaceFingerprint(target, location.remoteCwd).catch(() => null));
  await check();
  if (pending.has(id)) return;
  // Runtime selection hands the legacy preparation claim to the native controller.
  // The outstanding export belongs to the exact prepared source across that handoff,
  // not to a legacy renewal (which could abort a successfully admitted native turn).
  const lease = input.lease;
  const checkSource = async () => {
    const source = await preparedRemoteWorkspaceSource(db, lease);
    const authority = readRemoteWorkspaceAuthority(source?.workspace.metadata);
    if (!source || source.workspace.id !== workspaceId || !authority || !recipeOwnsSource(recipe, authority)) {
      throw new Error("remote_workspace_publication_fenced");
    }
  };
  const flight = save(checkSource, async () => {
    // The archive already re-walks the tree and checks Git. Also prove it still describes the
    // admission state, rather than an edit made before that walk even started.
    return !!before && await initialWorkspaceFingerprint(target, location.remoteCwd).catch(() => null) === before;
  }).then(() => {}, async (error: unknown) => {
    // A concurrent edit invalidates the candidate. Only the next stopped-writer boundary may
    // supply the first verified generation. Never retry a live walk against a moving tree.
    if (error instanceof Error && (error.message === changed || error.message.includes("remote_workspace_archive_changed:"))) return;
    logger.warn({ companyId, workspaceId, runId, epoch }, "Initial workspace save did not publish");
    await reportFailure(db, recipe).catch(() => logger.warn({ companyId, workspaceId, runId, epoch }, "Initial save notice failed"));
  }).finally(() => { pending.delete(id); });
  pending.set(id, flight);
}

/** Called inside the verified snapshot publication transaction. A successor can't pay the old box's debt. */
export function firstPublication(workspace: Parameters<typeof initialRecipe>[0], current: RemoteWorkspaceAuthority,
  snapshotId: string, at: Date, preTurn: boolean, verifiedTree: boolean) {
  const recipe = current.snapshotId === null ? initialRecipe(workspace) : null;
  if (!recipe || !recipe.sealedAt || recipe.publication || !recipeOwnsSource(recipe, current)) return {};
  // Before admission the same lock excludes dispatch. Afterwards even a consistent archive
  // may contain early edits, so only positive identity evidence permits the pre-turn label.
  if (preTurn && recipe.admittedAt && !verifiedTree) throw new Error(changed);
  return { [INITIAL_RECIPE]: { ...recipe, clearedAt: at.toISOString(),
    publication: { snapshotId, state: preTurn ? "pre_turn" : "first_boundary" } } };
}
