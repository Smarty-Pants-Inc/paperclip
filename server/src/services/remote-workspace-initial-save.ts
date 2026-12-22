// Fork: recipe-only restore points keep the first-save handoff and publication state.
import { and, eq } from "drizzle-orm";
import { executionWorkspaces, issueComments, issues, workspaceOperations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority, type RemoteWorkspaceAuthority } from "@paperclipai/shared";
import { logger } from "../middleware/logger.js";
import { INITIAL_RECIPE, INITIAL_RESERVATION, initialRecipe, recipeOwnsSource, type InitialRecipe } from "./remote-workspace-initial-recipe.js";
import { stageInitialWorkspaceCapture, type RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import { systemNoticePresentation } from "./recovery/notice-format.js";
import { measureRunPhase } from "./execution-preparation-timing.js";
import { preparedRemoteWorkspaceSource, type WorkspaceSourceLease } from "./remote-workspace-lifecycle.js";

type Workspace = Parameters<typeof initialRecipe>[0];
// Only deduplicate active local setup, never wait for a future turn. On a different controller
// the durable reservation suffices: the boundary reinstalls the helper and does its own inventory.
const staging = new Map<string, Promise<void>>();

export async function joinInitialSave(input: { workspace: Workspace; runId: string }, expected: RemoteWorkspaceAuthority) {
  const recipe = initialRecipe(input.workspace);
  if (recipe?.operationId && recipe.runId === input.runId && recipeOwnsSource(recipe, expected)) {
    await staging.get(recipe.operationId);
  }
}

/** The runtime is unresolved during preparation. Only native turns may start on the recipe alone. */
export async function initialSaveDispatch(db: Db, workspace: Workspace, runId: string, mode: "native" | "legacy",
  saveBeforeDispatch: () => Promise<void>) {
  const recipe = initialRecipe(workspace);
  if (!recipe || recipe.runId !== runId || recipe.publication) return null;
  if (mode !== "native") await saveBeforeDispatch();
  return db.transaction(async tx => {
    const scope = and(eq(executionWorkspaces.companyId, workspace.companyId), eq(executionWorkspaces.id, workspace.id));
    const [row] = await tx.select().from(executionWorkspaces).where(scope).for("update");
    const authority = readRemoteWorkspaceAuthority(row?.metadata);
    const current = row && initialRecipe(row);
    if (!row || !current?.sealedAt || !authority || !recipeOwnsSource(recipe, authority) || current.operationId !== recipe.operationId) {
      throw new Error("remote_workspace_authority_changed");
    }
    if (current.publication && authority.snapshotId) return mode === "native" ? "published" : "joined";
    if (mode !== "native") throw new Error("remote_workspace_initial_save_unverified");
    if (!current.admittedAt) {
      current.admittedAt = new Date().toISOString();
      await tx.update(executionWorkspaces).set({ metadata: { ...row.metadata, [INITIAL_RECIPE]: current }, updatedAt: new Date() }).where(scope);
    }
    return "overlap";
  });
}

export async function reportInitialSaveFailure(db: Db, recipe: InitialRecipe) {
  await db.transaction(async tx => {
    // Keep the task-before-workspace lock order used by the physical save.
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, recipe.companyId),
      eq(issues.id, recipe.issueId))).for("update");
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(
      eq(executionWorkspaces.companyId, recipe.companyId), eq(executionWorkspaces.id, recipe.workspaceId))).for("update");
    const current = readRemoteWorkspaceAuthority(workspace?.metadata);
    if (!task || !workspace || !current || current.snapshotId || !recipeOwnsSource(recipe, current)) return;
    // A system comment has no user or agent ID. Serialize retries under the task lock
    // because the author-scoped unique keys do not deduplicate null authors.
    const clientRequestId = `initial-save-failed:${recipe.workspaceId}:${recipe.epoch}`;
    const [prior] = await tx.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, recipe.companyId), eq(issueComments.issueId, task.id),
      eq(issueComments.authorType, "system"), eq(issueComments.clientRequestId, clientRequestId))).limit(1);
    if (prior) return;
    const { issueService } = await import("./issues.js");
    await issueService(tx as unknown as Db).addComment(task.id,
      "The first workspace backup failed. The original workspace is still required. The next save must verify the files before the box can be discarded.",
      {}, { authorType: "system", clientRequestId,
        presentation: systemNoticePresentation({ tone: "warning", title: "Workspace backup pending" }) });
  }).catch(() => logger.warn({ runId: recipe.runId, workspaceId: recipe.workspaceId }, "Initial save notice failed"));
}

/** Start the actual sandbox setup beside dispatch. No file bodies leave a moving tree. */
export function startInitialSave(db: Db, recipe: InitialRecipe, target: RemoteWorkspaceTarget, lease: WorkspaceSourceLease) {
  const { companyId, workspaceId, runId, location, operationId } = recipe;
  if (!operationId || !recipe.sealedAt) throw new Error("remote_workspace_provision_unverified");
  if (staging.has(operationId)) return;
  const start = Date.now();
  const setup = measureRunPhase("workspace.remote.initial_stage", async () => {
    const source = await preparedRemoteWorkspaceSource(db, lease);
    const authority = readRemoteWorkspaceAuthority(source?.workspace.metadata);
    if (!source || source.workspace.id !== workspaceId || !authority || !recipeOwnsSource(recipe, authority)) {
      throw new Error("remote_workspace_publication_fenced");
    }
    return stageInitialWorkspaceCapture(target, location.remoteCwd, operationId);
  });
  const settle = async (status: "succeeded" | "failed", treeBytes: number | null) => {
    const finishedAt = new Date();
    // The boundary can already have claimed the reservation on another controller.
    const [stored] = await db.update(workspaceOperations).set({ updatedAt: finishedAt,
      metadata: { epoch: recipe.epoch, generation: 1, inventory: { state: status, stageMs: finishedAt.getTime() - start,
        treeBytes, ...(status === "failed" ? { reason: "setup_failed" } : {}) } },
    }).where(and(eq(workspaceOperations.companyId, companyId), eq(workspaceOperations.id, operationId),
      eq(workspaceOperations.phase, INITIAL_RESERVATION))).returning({ id: workspaceOperations.id });
    if (stored && status === "failed") await reportInitialSaveFailure(db, recipe);
  };
  const job = setup.then(bytes => settle("succeeded", bytes), () => settle("failed", null))
    .catch(() => logger.warn({ companyId, workspaceId, runId }, "Workspace staging receipt not recorded; full save required"))
    .finally(() => { staging.delete(operationId); });
  staging.set(operationId, job);
}

/** Only the original writer's verified publication discharges the debt. */
export function firstPublication(workspace: Workspace, current: RemoteWorkspaceAuthority, snapshotId: string, at: Date,
  preTurn: boolean, restorePoint?: "recipe") {
  const recipe = current.snapshotId === null ? initialRecipe(workspace) : null;
  if (!recipe?.sealedAt || recipe.publication || !recipeOwnsSource(recipe, current)) return {};
  if (preTurn && recipe.admittedAt) throw new Error("remote_workspace_publication_fenced");
  return { [INITIAL_RECIPE]: { ...recipe, clearedAt: at.toISOString(),
    publication: { snapshotId, state: preTurn ? "pre_turn" : "first_boundary", ...(restorePoint ? { restorePoint } : {}) } } };
}
