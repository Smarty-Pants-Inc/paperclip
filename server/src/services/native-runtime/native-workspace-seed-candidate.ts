import { constants, promises as fs, type Stats } from "node:fs";
import path from "node:path";
import { createHash } from "node:crypto";
import { z } from "zod";
import { and, eq } from "drizzle-orm";
import { executionWorkspaces, type Db } from "@paperclipai/db";
import type { EnvironmentLease } from "@paperclipai/shared";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { GitWorkspaceSnapshot } from "@paperclipai/adapter-utils/git-workspace-sync";
import { nativeWorkspaceSeedPathDisqualified, nativeWorkspaceSeedRepositoryPathDisqualified } from "./native-workspace-seed-path-policy.js";
import { resolvePaperclipInstanceRoot } from "../../home-paths.js";

export const SEED_SOURCE_KEY = "nativeWorkspaceSeedSource";
export const SEED_REGISTRY_NAME = "trusted-project-seeds-v1.json";
const text = z.string().min(1).max(4096);
const digest = z.string().regex(/^[a-f0-9]{64}$/);
const sourceSchema = z.object({ kind: z.enum(["snapshot", "oci"]), id: text }).strict();
const receiptSchema = z.object({
  schema: z.literal("paperclip.native-workspace-seed-source/v1"),
  companyId: text, environmentId: text, runId: text, provider: text, providerLeaseId: text,
  accountConfigSha256: digest, source: sourceSchema, executionPath: z.enum(["plugin", "builtin"]),
}).strict();
const relativePath = z.string().max(65536).refine(value => value === "" || (
  !value.includes("\0") && !value.includes("\\") && !value.startsWith("/")
  && value.split("/").every(part => part !== "" && part !== "." && part !== "..")
));
export const seedRepositorySchema = z.object({
  path: relativePath.refine(value => !nativeWorkspaceSeedRepositoryPathDisqualified(value)), headCommit: z.string().regex(/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/),
  branchName: text.nullable(), originUrl: text.nullable(), gitSha256: digest,
}).strict();
const entrySchema = z.object({
  publicationId: text, companyId: text, projectId: text, environmentId: text, provider: text,
  accountConfigSha256: digest, source: sourceSchema,
  remoteRoot: text.refine(value => value !== "/" && value.startsWith("/") && !value.includes("\0") && !value.includes("\\") && path.posix.normalize(value) === value && !value.endsWith("/") && !nativeWorkspaceSeedPathDisqualified(value)),
  cleanContract: z.literal("paperclip.project-seed-clean/v2"),
  // Operator qualification, never a provider-returned capability. Neither
  // -I/-S nor bypassSession proves outer shell/loader/RPC safety; this command
  // separately requests no stdin upload or input-scratch cleanup at all.
  launch: z.object({
    contract: z.literal("paperclip.seed-launch/v1"), qualificationId: text,
    executePath: z.enum(["plugin", "builtin"]), normalizationEvidence: text, timeoutEvidence: text,
    launcherMs: z.literal(20000), commandMs: z.literal(20000), stdinMs: z.literal(0),
    rpcMs: z.union([z.literal(20000), z.literal(50000)]), cleanupMs: z.literal(0), settlementMs: z.literal(0),
    interpreterAndStdlib: z.literal(true), shellProfilesAndLoader: z.literal(true),
    privateStdinAndCleanup: z.literal(true), normalReturnMeansExited: z.literal(true),
    exclusiveThroughStartup: z.literal(true), noStartupWriters: z.literal(true),
  }).strict(),
  repositories: z.array(seedRepositorySchema).min(1).max(256),
}).strict().superRefine((entry, ctx) => {
  if (entry.launch.rpcMs !== (entry.launch.executePath === "plugin" ? 50000 : 20000))
    ctx.addIssue({ code: "custom", message: "Unsupported execution budget" });
  if (new Set(entry.repositories.map(repo => repo.path)).size !== entry.repositories.length)
    ctx.addIssue({ code: "custom", message: "Duplicate repository" });
  if (entry.repositories.some(repo => repo.path.split("/").some(part => part === ".git" || part === ".paperclip-runtime" || part.startsWith(".paperclip-upload-"))))
    ctx.addIssue({ code: "custom", message: "Reserved repository path" });
  if (entry.source.kind === "oci" && !/^\S+@sha256:[a-f0-9]{64}$/.test(entry.source.id))
    ctx.addIssue({ code: "custom", message: "Mutable source" });
});
const registrySchema = z.object({ version: z.literal(1), entries: z.array(entrySchema).max(128) }).strict();
export type NativeWorkspaceSeedSource = z.infer<typeof receiptSchema>;
export type NativeWorkspaceSeedCandidate = z.infer<typeof entrySchema>;
export type SeedRepository = z.infer<typeof seedRepositorySchema>;

function canonical(value: unknown): string {
  if (Array.isArray(value)) return `[${value.map(canonical).join(",")}]`;
  if (value && typeof value === "object") return `{${Object.entries(value).filter(([, v]) => v !== undefined).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0).map(([k, v]) => `${JSON.stringify(k)}:${canonical(v)}`).join(",")}}`;
  return JSON.stringify(value) ?? "null";
}

export function readNativeWorkspaceSeedSource(value: unknown): NativeWorkspaceSeedSource | null {
  const result = receiptSchema.safeParse(value);
  return result.success ? result.data : null;
}

/** Only the two controller acquisition constructors call this. Never spread
 * provider metadata after it. The opaque digest binds the effective account
 * routing/config sent to acquire, not a provider's self-asserted account ID.
 * The publisher must independently qualify that routing before publication.
 */
export function controllerWorkspaceSeedMetadata(input: {
  metadata: Record<string, unknown>; outcome: "created" | "resumed" | "replacement";
  seedFeatureAvailable: boolean;
  companyId: string; environmentId: string; runId: string | null;
  provider: string; providerLeaseId: string | null; effectiveConfig: Record<string, unknown>;
  immutableSnapshotId: string | null; executionPath: "plugin" | "builtin";
}): Record<string, unknown> {
  const metadata = { ...input.metadata };
  delete metadata[SEED_SOURCE_KEY];
  // OFF still removes forged authority, but never inspects/hashes config or
  // creates a receipt. Availability is controller-read, never provider metadata.
  if (!input.seedFeatureAvailable || input.outcome !== "created" || !input.runId || !input.providerLeaseId) return metadata;
  const config = input.effectiveConfig;
  const source = !config.template && !config.templateRef && input.immutableSnapshotId && config.snapshot === input.immutableSnapshotId && !config.image
    ? { kind: "snapshot" as const, id: input.immutableSnapshotId }
    : !config.snapshot && !config.template && !config.templateRef && typeof config.image === "string" && /^\S+@sha256:[a-f0-9]{64}$/.test(config.image)
      ? { kind: "oci" as const, id: config.image } : null;
  if (!source) return metadata;
  metadata[SEED_SOURCE_KEY] = {
    schema: "paperclip.native-workspace-seed-source/v1", companyId: input.companyId,
    environmentId: input.environmentId, runId: input.runId, provider: input.provider,
    providerLeaseId: input.providerLeaseId, source, executionPath: input.executionPath,
    accountConfigSha256: createHash("sha256").update(canonical(config)).digest("hex"),
  } satisfies NativeWorkspaceSeedSource;
  return metadata;
}

/** Private server filesystem is the authority boundary. Reject links in all
 * ancestors, non-private policy storage, shared files and changing reads. No
 * sandbox/API metadata supplies this path or writes this registry. */
export async function readTrustedProjectSeeds(stateRoot: string): Promise<NativeWorkspaceSeedCandidate[]> {
  if (process.platform !== "linux") return [];
  let directory: Awaited<ReturnType<typeof fs.open>> | undefined;
  try {
    const absolute = path.resolve(stateRoot);
    directory = await fs.open("/", constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
    const identities: Array<[string, Stats]> = [];
    let current = path.parse(absolute).root;
    let privatelyAnchored = false;
    for (const part of absolute.slice(current.length).split(path.sep)) {
      current = path.join(current, part);
      const next = await fs.open(`/proc/self/fd/${directory.fd}/${part}`, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
      await directory.close(); directory = next;
      const stat = await directory.stat();
      // A private ancestor makes later group bits unreachable to other users.
      // Before that anchor, reject renameable policy ancestry; root-owned sticky
      // directories such as /tmp protect their existing server-owned children.
      if (!privatelyAnchored && ((stat.uid !== 0 && stat.uid !== process.getuid?.())
        || ((stat.mode & 0o022) !== 0 && !(stat.uid === 0 && (stat.mode & 0o1000) !== 0)))) return [];
      if (stat.uid === process.getuid?.() && (stat.mode & 0o077) === 0) privatelyAnchored = true;
      identities.push([current, stat]);
    }
    const root = identities.at(-1)?.[1];
    if (!root || root.uid !== process.getuid?.() || (root.mode & 0o077) !== 0) return [];
    const handle = await fs.open(`/proc/self/fd/${directory.fd}/${SEED_REGISTRY_NAME}`, constants.O_RDONLY | constants.O_NOFOLLOW | constants.O_NONBLOCK);
    try {
      const before = await handle.stat();
      if (!before.isFile() || before.nlink !== 1 || before.uid !== process.getuid?.() || (before.mode & 0o077) !== 0 || before.size > 1024 * 1024) return [];
      const buffer = Buffer.alloc(1024 * 1024 + 1);
      let size = 0;
      while (size < buffer.length) {
        const { bytesRead } = await handle.read(buffer, size, buffer.length - size, null);
        if (!bytesRead) break;
        size += bytesRead;
      }
      const after = await handle.stat();
      if (size > 1024 * 1024 || size !== before.size || before.dev !== after.dev || before.ino !== after.ino || before.mtimeMs !== after.mtimeMs || before.ctimeMs !== after.ctimeMs || before.mode !== after.mode) return [];
      for (const [ancestor, stat] of identities) {
        const next = await fs.lstat(ancestor);
        if (!next.isDirectory() || next.dev !== stat.dev || next.ino !== stat.ino || next.mode !== stat.mode) return [];
      }
      const bytes = buffer.subarray(0, size);
      const raw = bytes.toString("utf8");
      if (!Buffer.from(raw).equals(bytes)) return [];
      const value: unknown = JSON.parse(raw);
      // A canonical policy document makes duplicate JSON keys unrepresentable.
      // Publisher tooling must sort keys recursively; whitespace at EOF is OK.
      if (canonical(value) !== raw.trim()) return [];
      const parsed = registrySchema.safeParse(value);
      if (!parsed.success) return [];
      const keys = parsed.data.entries.map(entry => canonical([entry.companyId, entry.projectId, entry.environmentId, entry.provider, entry.accountConfigSha256, entry.source, entry.remoteRoot]));
      if (new Set(keys).size !== keys.length || new Set(parsed.data.entries.map(entry => entry.publicationId)).size !== keys.length) return [];
      return parsed.data.entries;
    } finally { await handle.close(); }
  } catch { return []; }
  finally { await directory?.close(); }
}

export async function nativeWorkspaceSeedRegistryAvailable(stateRoot = path.join(resolvePaperclipInstanceRoot(), "native-workspace-sync")): Promise<boolean> {
  return (await readTrustedProjectSeeds(stateRoot)).length > 0;
}

export function seedRepositoryIdentityMatches(expected: readonly SeedRepository[], git: GitWorkspaceSnapshot | null, repositories: NonNullable<GitWorkspaceSnapshot["repositories"]> = []): boolean {
  const actual: Array<{ path: string; snapshot: GitWorkspaceSnapshot }> = [];
  const add = (repoPath: string, snapshot: GitWorkspaceSnapshot) => {
    actual.push({ path: repoPath, snapshot });
    for (const child of snapshot.repositories ?? []) add(repoPath ? `${repoPath}/${child.path}` : child.path, child.snapshot);
  };
  if (git) add("", git);
  else for (const repo of repositories) add(repo.path, repo.snapshot);
  return actual.length === expected.length && expected.every(repo => {
    const found = actual.find(item => item.path === repo.path)?.snapshot;
    return found && found.headCommit === repo.headCommit && found.branchName === repo.branchName && (found.originUrl ?? null) === repo.originUrl;
  });
}

export async function resolveNativeWorkspaceSeedCandidate(input: {
  db: Db; stateRoot: string; companyId: string; workspaceId: string; runId: string;
  target: AdapterSandboxExecutionTarget; lease: EnvironmentLease;
}): Promise<NativeWorkspaceSeedCandidate | null> {
  const { target, lease } = input;
  if (process.platform !== "linux" || target.runnerTask || target.workspaceRealization?.mode === "in_place" || target.sandboxLeaseAcquisition?.outcome !== "created"
    || (lease.metadata?.sandboxLeaseAcquisition as Record<string, unknown> | undefined)?.outcome !== "created") return null;
  const receipt = readNativeWorkspaceSeedSource(lease.metadata?.[SEED_SOURCE_KEY]);
  // At this revision builtin sandbox drivers explicitly refuse direct execute.
  // They cannot be qualified by an operator attestation alone. Keep upload.
  if (receipt?.executionPath !== "plugin" || lease.metadata?.sandboxProviderPlugin !== true) return null;
  if (!receipt || lease.companyId !== input.companyId || lease.heartbeatRunId !== input.runId
    || lease.executionWorkspaceId !== input.workspaceId || lease.status !== "active"
    || receipt.companyId !== input.companyId || receipt.runId !== input.runId
    || receipt.environmentId !== lease.environmentId || receipt.environmentId !== target.environmentId
    || receipt.provider !== lease.provider || receipt.provider !== target.providerKey
    || receipt.providerLeaseId !== lease.providerLeaseId || receipt.providerLeaseId !== target.sandboxLeaseAcquisition?.providerLeaseId
    || (target.leaseId && target.leaseId !== lease.id)) return null;
  const entries = await readTrustedProjectSeeds(input.stateRoot);
  if (!entries.length) return null;
  const workspace = await input.db.select({ projectId: executionWorkspaces.projectId }).from(executionWorkspaces)
    .where(and(eq(executionWorkspaces.id, input.workspaceId), eq(executionWorkspaces.companyId, input.companyId))).limit(1).then(rows => rows[0]);
  if (!workspace?.projectId) return null;
  return entries.find(entry => entry.companyId === input.companyId && entry.projectId === workspace.projectId
    && entry.environmentId === receipt.environmentId && entry.provider === receipt.provider
    && entry.accountConfigSha256 === receipt.accountConfigSha256 && canonical(entry.source) === canonical(receipt.source)
    && entry.launch.executePath === receipt.executionPath && entry.remoteRoot === target.remoteCwd) ?? null;
}
