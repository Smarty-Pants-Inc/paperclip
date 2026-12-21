// Fork: record and verify the sealed recipe restore point without an archive for an unchanged fresh workspace.
import { createHash } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { z } from "zod";
import { executionWorkspaces, executionWorkspaceSnapshots, workspaceOperations, type Db } from "@paperclipai/db";
import {
  readRemoteWorkspaceAuthority, remoteWorkspaceAuthoritySchema, type RemoteWorkspaceAuthority, type RemoteWorkspaceSource,
} from "@paperclipai/shared";
import { projectRepositoryIdentity } from "./managed-project-checkout-name.js";
import type { RemoteWorkspaceTarget } from "./remote-workspace-transport.js";
import { beginWorkspaceSnapshot } from "./remote-workspace-snapshot-storage.js";

// A reconstruction recipe is not a snapshot. In particular, it never makes an unsaved writer clean.
const head = z.string().regex(/^(?:[0-9a-f]{40}|[0-9a-f]{64})$/);
const recipeSchema = z.object({
  schema: z.literal("paperclip.remote-workspace-initial-recipe.v1"),
  companyId: z.string().uuid(), workspaceId: z.string().uuid(), issueId: z.string().uuid(), runId: z.string().uuid(),
  epoch: z.number().int().positive(), location: remoteWorkspaceAuthoritySchema.shape.location.unwrap(),
  createdAt: z.string().datetime(), sealedAt: z.string().datetime().nullable(), seedId: z.null(),
  repositories: z.array(z.object({ path: z.string(), repositoryId: z.string().nullable(), repoUrl: z.string(),
    branch: z.string().nullable(), commit: head, clean: z.literal(true) })).min(1),
  provisions: z.array(z.object({ index: z.number().int(), digest: z.string().regex(/^[a-f0-9]{64}$/), exitCode: z.literal(0).nullable() })),
  operationId: z.string().uuid().optional(), admittedAt: z.string().datetime().optional(), clearedAt: z.string().datetime().optional(),
  publication: z.object({ snapshotId: z.string().uuid(), state: z.enum(["pre_turn", "first_boundary"]),
    restorePoint: z.literal("recipe").optional() }).optional(),
}).strict();
export type InitialRecipe = z.infer<typeof recipeSchema>;
type Workspace = Pick<typeof executionWorkspaces.$inferSelect, "companyId" | "id" | "metadata">;
type Commands = readonly (string | null | undefined)[];
export const INITIAL_RECIPE = "remoteWorkspaceInitialRecipe";
export const INITIAL_RESERVATION = "remote_workspace_initial_reservation";
export const INITIAL_SOURCE_UNAVAILABLE = "remote_workspace_initial_source_unavailable";
export const RECIPE_RESTORE_POINT_SCHEMA = "paperclip.remote-workspace-recipe-restore-point.v1";

export function isRecipeRestorePoint(recipe: InitialRecipe | null, snapshotId: string | null) {
  if (!recipe?.sealedAt || !snapshotId || !recipe.publication) return false;
  return recipe.publication.snapshotId === snapshotId && recipe.publication.restorePoint === "recipe";
}

function networkOrigin(url: string) {
  try {
    const parsed = new URL(url);
    // Never persist an authorization parameter as part of the receipt.
    return ["https:", "http:", "git:", "ssh:"].includes(parsed.protocol) && !!parsed.hostname
      && !parsed.password && (!parsed.username || parsed.protocol === "ssh:") && !parsed.search && !parsed.hash;
  } catch { return false; }
}

// This is a public source identity, never the transport address or authentication material.
function recipeOrigin(value: string) {
  const url = new URL(value);
  url.username = "";
  url.password = "";
  url.search = "";
  url.hash = "";
  if (!networkOrigin(url.href)) throw new Error(INITIAL_SOURCE_UNAVAILABLE);
  return projectRepositoryIdentity(url.href);
}

function provisions(commands: Commands) {
  return commands.flatMap((command, index) => command?.trim()
    ? [{ index, digest: createHash("sha256").update(command).digest("hex"), exitCode: null }] : []);
}

function repositories(source: RemoteWorkspaceSource, primaryId: string | null) {
  return [
    ...(source.kind === "git" ? [{ path: ".", repoUrl: source.repoUrl, repositoryId: primaryId }] : []),
    ...(source.repositories ?? []).map(repo => ({ path: repo.relativePath, repoUrl: repo.repoUrl, repositoryId: repo.id })),
  ];
}

export function initialRecipe(workspace: Workspace): InitialRecipe | null {
  const raw = workspace.metadata?.[INITIAL_RECIPE];
  if (raw === undefined) return null;
  const read = recipeSchema.safeParse(raw);
  if (!read.success || read.data.companyId !== workspace.companyId || read.data.workspaceId !== workspace.id) {
    throw new Error(INITIAL_SOURCE_UNAVAILABLE);
  }
  return read.data;
}

export function recipeOwnsSource(recipe: InitialRecipe, authority: RemoteWorkspaceAuthority) {
  const location = authority.location;
  return recipe.epoch === authority.epoch && recipe.runId === authority.writerRunId && !!location
    && recipe.location.leaseId === location.leaseId && recipe.location.providerLeaseId === location.providerLeaseId
    && recipe.location.environmentId === location.environmentId && recipe.location.remoteCwd === location.remoteCwd;
}

// One sandbox RPC for all checkouts. Return only object IDs and branch names. No network fetch.
const INSPECT = String.raw`
const fs = require('node:fs/promises'), path = require('node:path');
const exec = require('node:util').promisify(require('node:child_process').execFile);
(async () => {
  const [root, spec, phase] = process.argv.slice(1);
  const expected = JSON.parse(spec), heads = [];
  if (!path.isAbsolute(root) || await fs.realpath(root) !== root) throw Error();
  for (const entry of expected) {
    const cwd = path.resolve(root, entry.path);
    if ((cwd !== root && !cwd.startsWith(root + '/')) || await fs.realpath(cwd) !== cwd ||
        !(await fs.lstat(path.join(cwd,'.git'))).isDirectory()) throw Error();
    const git = async (...args) => (await exec('git', ['--no-optional-locks', ...args], { cwd, timeout: 30000,
      env: { PATH: process.env.PATH, GIT_CONFIG_NOSYSTEM: '1', GIT_CONFIG_GLOBAL: '/dev/null', GIT_NO_LAZY_FETCH: '1', GIT_TERMINAL_PROMPT: '0' }
    })).stdout.trim();
    const commit = await git('rev-parse', '--verify', 'HEAD^{commit}');
    if (await git('remote', 'get-url', 'origin') !== entry.repoUrl ||
        !(await git('for-each-ref', '--count=1', '--contains=HEAD', '--format=%(refname)', 'refs/remotes/origin/'))) throw Error();
    if (phase === 'checkout') {
      const changes = await git('status', '--porcelain=v1', '--untracked-files=all', '--ignored=matching');
      if (changes.split('\n').filter(Boolean).some(line => !/^(?:\.paperclip-runtime|\.paperclip-repositories)(?:\/|$)/.test(line.slice(3)))) throw Error();
    }
    const branch = await git('symbolic-ref', '--short', '-q', 'HEAD').catch(e => { if (e.code === 1) return null; throw e; });
    heads.push({ commit, branch });
  }
  if (phase === 'checkout') {
    const entries = await fs.readdir(root);
    if (!expected.some(entry => entry.path === '.')) {
      const allowed = new Set(['.gitignore', '.paperclip-runtime', '.paperclip-repositories']);
      if (entries.some(name => !allowed.has(name))) throw Error();
      if (await fs.readFile(path.join(root, '.gitignore'), 'utf8') !== '/.paperclip-runtime/\n/.paperclip-repositories/\n') throw Error();
    }
    const reposRoot = path.join(root, '.paperclip-repositories');
    const allowedTop = new Set(expected.filter(entry => entry.path.startsWith('.paperclip-repositories/'))
      .map(entry => entry.path.split('/')[1]));
    const present = await fs.readdir(reposRoot).catch(error => { if (error.code === 'ENOENT') return []; throw error; });
    if (present.some(name => !allowedTop.has(name))) throw Error();
  }
  process.stdout.write(JSON.stringify(heads));
})().catch(() => { process.exitCode = 1; });`;

async function inspectRepositories(target: RemoteWorkspaceTarget, root: string, source: RemoteWorkspaceSource,
  primaryId: string | null, phase: "checkout" | "provisioned", recipe?: InitialRecipe | null) {
  // A later authorized checkout uses normal repository acquisition. It need not be
  // eligible as an initial restore point (e.g. a tag outside the remote branches).
  const expected = repositories(source, primaryId).filter(repo => !recipe || recipe.repositories.some(
    pin => pin.path === repo.path && pin.repositoryId === repo.repositoryId));
  if (!expected.length || expected.some(repo => !networkOrigin(repo.repoUrl))) return null;
  try {
    const result = await target.runner!.execute({ command: "node", args: ["-e", INSPECT, root, JSON.stringify(expected), phase],
      cwd: target.remoteCwd, env: { NODE_OPTIONS: "", NODE_PATH: "" }, timeoutMs: 60_000, bypassSession: true });
    if (result.timedOut || result.exitCode !== 0) return null;
    const heads = z.array(z.object({ commit: head, branch: z.string().nullable() })).length(expected.length).parse(JSON.parse(result.stdout));
    return expected.map((repo, i) => ({ ...repo, ...heads[i]! }));
  } catch { return null; }
}

export async function inspectInitialRepositories(target: RemoteWorkspaceTarget, root: string, source: RemoteWorkspaceSource,
  primaryId: string | null, recipe?: InitialRecipe | null) {
  const checked = await inspectRepositories(target, root, source, primaryId, "checkout", recipe);
  return checked?.map(repo => ({ ...repo, clean: true as const })) ?? null;
}

// Provisioning can generate files, but it must not select a different checkout. Verify every
// HEAD, branch and origin again after the last command, not only when the clone was clean.
export async function provisionedCheckoutMismatch(recipe: InitialRecipe, target: RemoteWorkspaceTarget, root: string,
  source: RemoteWorkspaceSource, primaryId: string | null) {
  return checkoutMismatch(recipe, await inspectRepositories(target, root, source, primaryId, "provisioned", recipe));
}

/** The sealed recipe is still the whole workspace: every pin, clean, and no other file. */
export async function recipeRestorePointMismatch(recipe: InitialRecipe, target: RemoteWorkspaceTarget, root: string,
  source: RemoteWorkspaceSource, primaryId: string | null) {
  return checkoutMismatch(recipe, await inspectRepositories(target, root, source, primaryId, "checkout", recipe));
}

export function newInitialRecipe(workspace: Workspace, issueId: string, authority: RemoteWorkspaceAuthority,
  checked: InitialRecipe["repositories"], commands: Commands): InitialRecipe {
  return recipeSchema.parse({ schema: "paperclip.remote-workspace-initial-recipe.v1", companyId: workspace.companyId,
    workspaceId: workspace.id, issueId, epoch: authority.epoch, runId: authority.writerRunId, location: authority.location,
    repositories: checked.map(repo => ({ ...repo, repoUrl: recipeOrigin(repo.repoUrl) })),
    provisions: provisions(commands), seedId: null, createdAt: new Date().toISOString(), sealedAt: null });
}

/** The prepared transaction opens the receipt. Only confirmed provisioning under the same writer can seal it. */
export async function sealInitialRecipe(db: Db, expected: InitialRecipe, checkoutUnchanged: boolean) {
  return db.transaction(async tx => {
    const [workspace] = await tx.select().from(executionWorkspaces).where(and(eq(executionWorkspaces.companyId, expected.companyId),
      eq(executionWorkspaces.id, expected.workspaceId))).for("update");
    const authority = readRemoteWorkspaceAuthority(workspace?.metadata);
    const current = workspace && initialRecipe(workspace);
    if (!workspace || !authority?.dirty || authority.snapshotId || !current || !recipeOwnsSource(current, authority)
      || current.createdAt !== expected.createdAt || current.runId !== expected.runId || current.epoch !== expected.epoch) {
      throw new Error("remote_workspace_authority_changed");
    }
    if (current.sealedAt) return workspace;
    if (current.provisions.length) {
      const journal = await tx.select().from(workspaceOperations).where(and(eq(workspaceOperations.companyId, current.companyId),
        eq(workspaceOperations.executionWorkspaceId, workspace.id), eq(workspaceOperations.heartbeatRunId, current.runId),
        eq(workspaceOperations.phase, "remote_workspace_provision")));
      for (const item of current.provisions) {
        const row = journal.find(row => row.metadata?.epoch === current.epoch && row.metadata.index === item.index);
        if (row?.status !== "succeeded" || row.metadata?.commandSha256 !== item.digest || row.metadata.uncertain !== false) {
          throw new Error("remote_workspace_provision_unverified");
        }
        item.exitCode = 0;
      }
    }
    if (!checkoutUnchanged) {
      // The pending receipt described the pre-provision clone, not the files the turn will see.
      // Retire it without sealing and take the original blocking snapshot before admission.
      const { [INITIAL_RECIPE]: _pending, ...metadata } = workspace.metadata!;
      const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...metadata,
        remoteWorkspaceInitialFallback: { epoch: current.epoch, runId: current.runId, reason: "provision_checkout_unverified" } },
        updatedAt: new Date() }).where(and(eq(executionWorkspaces.companyId, current.companyId), eq(executionWorkspaces.id, workspace.id))).returning();
      return saved!;
    }
    // Only the first reservation can get here. This transaction completes the reservation,
    // not the snapshot. Inventory is optional: treat it as abandoned until its reply commits.
    // A controller death must never leave a running operation that blocks loss recovery.
    const [reservation] = await tx.execute(sql`select greatest(
      coalesce((select max(${executionWorkspaceSnapshots.generation}) from ${executionWorkspaceSnapshots}
        where ${executionWorkspaceSnapshots.companyId} = ${current.companyId}
          and ${executionWorkspaceSnapshots.executionWorkspaceId} = ${workspace.id}), 0),
      coalesce((select max(case when ${workspaceOperations.metadata}->>'generation' ~ '^[0-9]+$'
        then (${workspaceOperations.metadata}->>'generation')::numeric else 0 end) from ${workspaceOperations}
        where ${workspaceOperations.companyId} = ${current.companyId}
          and ${workspaceOperations.executionWorkspaceId} = ${workspace.id}
          and ${workspaceOperations.phase} = 'remote_workspace_snapshot'), 0)
    ) as generation`);
    const generation = Number(reservation?.generation) + 1;
    if (!Number.isSafeInteger(generation) || generation < 1) throw new Error("remote_workspace_snapshot_generation_invalid");
    const [operation] = await tx.insert(workspaceOperations).values({ companyId: current.companyId,
      executionWorkspaceId: workspace.id, heartbeatRunId: current.runId, issueId: current.issueId,
      phase: INITIAL_RESERVATION, status: "succeeded", finishedAt: new Date(), metadata: { epoch: current.epoch, generation,
        inventory: { state: "abandoned", reason: "reply_unconfirmed" } } }).returning({ id: workspaceOperations.id });
    current.operationId = operation!.id;
    await beginWorkspaceSnapshot(tx as unknown as Db, { companyId: current.companyId, workspaceId: workspace.id,
      operationId: current.operationId, runId: current.runId, epoch: current.epoch, parentSnapshotId: null, generation });
    current.sealedAt = new Date().toISOString();
    const [saved] = await tx.update(executionWorkspaces).set({ metadata: { ...workspace.metadata, [INITIAL_RECIPE]: current },
      updatedAt: new Date() }).where(and(eq(executionWorkspaces.companyId, current.companyId), eq(executionWorkspaces.id, workspace.id))).returning();
    return saved!;
  });
}

/** Resolve only paths the current task is still authorized to use. The checkout's ref, not just its object-existence check, is pinned. */
export function pinnedInitialSource(recipe: InitialRecipe, source: RemoteWorkspaceSource, commands: Commands,
  primaryId: string | null): RemoteWorkspaceSource {
  const requested = provisions(commands);
  if (!recipe.sealedAt || (recipe.publication && recipe.publication.restorePoint !== "recipe")
    || requested.length !== recipe.provisions.length ||
    recipe.provisions.some((p, i) => p.exitCode !== 0 || requested[i]?.index !== p.index || requested[i]?.digest !== p.digest)) {
    throw new Error(INITIAL_SOURCE_UNAVAILABLE);
  }
  // Follow-up mentions may add authorized checkouts. They must neither replace a
  // recorded repository nor inherit its pin by reusing just its path or id.
  const current = repositories(source, primaryId);
  const pins = new Map(recipe.repositories.map(pin => [pin.path, pin]));
  if (pins.size !== recipe.repositories.length || pins.has(".") !== (source.kind === "git")
    || new Set(current.map(repo => repo.path)).size !== current.length
    || new Set(current.map(repo => repo.repositoryId)).size !== current.length) throw new Error(INITIAL_SOURCE_UNAVAILABLE);
  for (const pin of recipe.repositories) {
    const repo = current.find(r => r.path === pin.path && r.repositoryId === pin.repositoryId);
    if (!repo || recipeOrigin(repo.repoUrl) !== pin.repoUrl) throw new Error(INITIAL_SOURCE_UNAVAILABLE);
  }
  const nested = source.repositories?.map(repo => {
    const pin = pins.get(repo.relativePath);
    return pin ? { ...repo, ref: pin.commit, pinnedCommit: pin.commit } : repo;
  });
  const primary = pins.get(".");
  return source.kind === "git" ? { ...source, branchMode: "create", ref: primary!.commit,
    branchName: primary!.branch, repositories: nested }
    : { ...source, repositories: nested };
}

export function checkoutMismatch(recipe: InitialRecipe, checked: Awaited<ReturnType<typeof inspectRepositories>>) {
  if (!checked || checked.length !== recipe.repositories.length) return { path: null, moved: false };
  for (const pin of recipe.repositories) {
    const repo = checked.find(repo => pin.repositoryId === repo.repositoryId && pin.path === repo.path);
    if (!repo || pin.repoUrl !== recipeOrigin(repo.repoUrl)) return { path: pin.path, moved: false };
    if (pin.commit !== repo.commit || pin.branch !== repo.branch) return { path: pin.path, moved: true };
  }
  return null;
}
