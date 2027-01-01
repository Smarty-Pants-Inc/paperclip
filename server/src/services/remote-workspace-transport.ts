import { createHash, randomUUID } from "node:crypto";
import { chmod, lstat, mkdir, mkdtemp, readFile, realpath, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { createSshCommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/ssh";
import type { RemoteWorkspaceSource } from "@paperclipai/shared";
import { JsonRpcCallError, PLUGIN_RPC_ERROR_CODES } from "@paperclipai/plugin-sdk";
import { findTransientEnvironmentRpcUnavailableError } from "./environment-provider-unavailable-error.js";
import { isSandboxProviderDiskFullError } from "./native-runtime/native-sandbox-disk-full.js";
import { findPluginWorkerUnavailableError, PluginWorkerUnavailableError } from "./plugin-worker-unavailable-error.js";
import { captureRemoteWorkspaceDirectory, packedNodeProgram, remoteWorkspaceArchiveError, remoteWorkspaceArchiveScript, remoteWorkspaceCaptureFailureMessage, remoteWorkspaceFailureDetail, remoteWorkspaceGitSettingRefusal } from "./remote-workspace-snapshot-archive.js";
import { readWorkspaceGitCheck, readWorkspaceGitCheckRuns, type WorkspaceGitCheck, type WorkspaceGitCheckRuns } from "./remote-workspace-git-check.js";
import { readWorkspaceInventory, readonlyWorkspaceInventoryScript } from "./remote-workspace-readonly-inventory.js";
import { removeTaskDirectoryTree } from "./isolated-task-directory-snapshot.js";
import { measureRunPhase } from "./execution-preparation-timing.js";
import type { GitRemoteAuthProvider } from "./git-credentials.js";
import { classifyWorkspaceRestoreFailure } from "@paperclipai/adapter-utils/workspace-restore-merge";
import {
  MAX_SANDBOX_SYNC_TIMEOUT_MS,
  sandboxSyncMinimumTimeoutMs,
  sandboxSyncTimeoutMsForBytes,
  type SandboxSyncOperation,
} from "@paperclipai/adapter-utils/sandbox-managed-runtime";
import {
  COMPRESSED_WORKSPACE_ARCHIVE_MAX_EXPANDED_BYTES,
  COMPRESSED_WORKSPACE_ARCHIVE_MIN_EXPANDED_BYTES,
  inspectWorkspaceArchiveFile,
  REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH,
  untilAborted,
  workspaceArchiveFormat,
} from "./remote-workspace-archive-io.js";
import { logger } from "../middleware/logger.js";

export type RemoteWorkspaceTarget = Extract<AdapterExecutionTarget, { transport: "sandbox" }>
  | (Extract<AdapterExecutionTarget, { transport: "ssh" }> & { runner: CommandManagedRuntimeRunner });

async function transferArchive(target: RemoteWorkspaceTarget, direction: "syncIn" | "syncOut",
  operations: SandboxSyncOperation[], byteSize: number) {
  if (!Number.isSafeInteger(byteSize) || byteSize <= 0) throw new Error("remote_workspace_archive_size_invalid");
  return target.runner![direction]!(operations, { minimumTimeoutMs: sandboxSyncMinimumTimeoutMs(byteSize) });
}

// Fork: a branch the task worked on before is taken as the remote has it now. Without it there, nothing changes.
const checkoutPushedBranchScript = String.raw`if(input.pushedBranch){await git(['check-ref-format','--branch',input.pushedBranch]);
 if(await git(['rev-parse','--verify','--quiet','refs/remotes/origin/'+input.pushedBranch+'^{commit}']).then(()=>true,()=>false))
  await git(['checkout','-B',input.pushedBranch,'--track','refs/remotes/origin/'+input.pushedBranch]);}`;
const checkoutConfiguredRefScript = String.raw`if(input.ref){const remoteRef=input.ref.replace(/^refs\/heads\//,'');
 const selected=await git(['rev-parse','--verify','--end-of-options',input.ref+'^{commit}'])
   .catch(()=>git(['rev-parse','--verify','--end-of-options','refs/remotes/origin/'+remoteRef+'^{commit}']));
 await git(['checkout','--detach',selected.stdout.trim()]);}`;

export function requireRemoteWorkspaceTarget(target: AdapterExecutionTarget | null): RemoteWorkspaceTarget {
  if (target?.kind === "remote" && target.transport === "ssh") {
    return { ...target, runner: createSshCommandManagedRuntimeRunner({ spec: { ...target.spec, remoteCwd: target.remoteCwd }, fileSync: true }) };
  }
  if (target?.kind !== "remote" || target.transport !== "sandbox" || !target.runner || target.runnerTask
    || !target.runner.syncIn || !target.runner.syncOut) throw new Error("remote_workspace_transport_unsupported");
  return target;
}

export async function syncRemoteWorkspaceRecoveryDirectory(input: {
  target: RemoteWorkspaceTarget; sourcePath: string; targetPath: string;
}) {
  if (input.target.transport === "sandbox") {
    await input.target.runner!.syncIn!([{ operationId: randomUUID(), files: [{
      kind: "directory", sourcePath: input.sourcePath, targetPath: input.targetPath,
    }] }]);
    return;
  }
  const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-recovery-transfer-"));
  try {
    const archivePath = path.join(scratch, "recovery.pcws");
    const captured = await captureRemoteWorkspaceDirectory({ cwd: input.sourcePath, archivePath });
    const restorationIdentity = createHash("sha256").update(JSON.stringify([input.targetPath, captured.manifestDigest])).digest("hex");
    const restored = await restoreRemoteWorkspaceDirectory({ target: input.target, remoteCwd: input.targetPath,
      archivePath, manifestDigest: captured.manifestDigest, restorationIdentity });
    await cleanupRemoteWorkspaceArchive({ target: input.target, remoteCwd: restored.stagingRoot, operationId: restored.operationId });
  } finally { await removeTaskDirectoryTree(scratch); }
}

/** The workspace archive is built inside the sandbox, so a full sandbox disk stops the save. */
export const REMOTE_WORKSPACE_SANDBOX_DISK_FULL_CODE = "remote_workspace_sandbox_disk_full";
export const REMOTE_WORKSPACE_SANDBOX_DISK_FULL =
  `${REMOTE_WORKSPACE_SANDBOX_DISK_FULL_CODE}: the sandbox disk is full; free space in the sandbox before saving the workspace`;

/**
 * A resumed sandbox can serve its files from a lazy FUSE restore layer until the provider swaps in the real
 * disk, and a read there can change a file's metadata. A capture refused that way says so; the save then waits,
 * up to 120 s, for the workspace to leave FUSE and captures once more with the same checks.
 */
const REMOTE_WORKSPACE_RESTORE_PENDING = "remote_workspace_sandbox_restore_pending";
const REMOTE_WORKSPACE_SANDBOX_RESTORING = "remote_workspace_sandbox_restoring: the workspace disk was still restoring after 120 s; nothing was saved";
/** In-box: the mount that holds a path (the longest mount point in /proc/self/mountinfo), and whether it is FUSE. */
export const ROOT_MOUNT = String.raw`const rootMount=async root=>{const real=await require('node:fs/promises').realpath(root);let found;
 for(const line of (await require('node:fs/promises').readFile('/proc/self/mountinfo','utf8')).split('\n')){const f=line.split(' '),sep=f.indexOf('-'),point=(f[4]??'').replace(/\\([0-7]{3})/g,(_,o)=>String.fromCharCode(parseInt(o,8)));
  if(sep>4&&(real===point||real.startsWith(point==='/'?'/':point+'/'))&&(!found||point.length>=found.point.length))found={point,type:f[sep+1]};}return found;};
 const onFuse=mount=>/^fuse(?:blk|\.|$)/.test(mount?.type??'');`;
const RESTORE_WAIT_SCRIPT = String.raw`${ROOT_MOUNT}(async()=>{const started=Date.now();for(;;){const now=await rootMount(process.argv[1]).catch(()=>null);
 if(now&&!onFuse(now)&&Date.now()-started<120000)break;if(Date.now()-started>=120000){process.stderr.write(${JSON.stringify(REMOTE_WORKSPACE_SANDBOX_RESTORING)});process.exit(1);}
 await new Promise(done=>setTimeout(done,1000));}process.stdout.write(JSON.stringify({waitedMs:Date.now()-started}));})();`;

const SANDBOX_PREPARE_DISK_FULL =
  /(?:^|; )remote_workspace_(?:prepare|repository)_failed: stage=[a-z_]{1,32}(?: (?:reason|archive|disk|git|code|exit|signal|syscall|killed|program|name)=[A-Za-z0-9_]{1,64}){0,16}? disk=full(?: |$)/;

const SANDBOX_PREPARE_GIT_AUTH_FAILED =
  /(?:^|; )remote_workspace_(?:prepare|repository)_failed: stage=[a-z_]{1,32}(?: (?:reason|archive|disk|git|code|exit|signal|syscall|killed|program|name)=[A-Za-z0-9_]{1,64}){0,16}? git=auth_failed(?: |$)/;

const SANDBOX_PREPARE_GIT_REFUSED =
  /(?:^|; )remote_workspace_(?:prepare|repository)_failed: stage=clone(?: (?:reason|archive|disk|git|code|exit|signal|syscall|killed|program|name)=[A-Za-z0-9_]{1,64}){0,16}? git=(?:auth_failed|repository_not_found)(?: |$)/;

const SANDBOX_PREPARE_GIT_NETWORK_FAILED =
  /(?:^|; )remote_workspace_(?:prepare|repository)_failed: stage=[a-z_]{1,32}(?: (?:reason|archive|disk|git|code|exit|signal|syscall|killed|program|name)=[A-Za-z0-9_]{1,64}){0,16}? git=network(?: |$)/;

export function isRemoteWorkspaceSandboxDiskFullError(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if (current.message === REMOTE_WORKSPACE_SANDBOX_DISK_FULL) return true;
    if (current instanceof RemoteWorkspaceOperationError && SANDBOX_PREPARE_DISK_FULL.test(current.message)) return true;
    current = current.cause;
  }
  return false;
}

export function isRemoteWorkspaceGitAuthFailedError(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if (current instanceof RemoteWorkspaceOperationError && SANDBOX_PREPARE_GIT_AUTH_FAILED.test(current.message)) {
      return true;
    }
    current = current.cause;
  }
  return false;
}

/** Fork: the remote itself answered that it doesn't let this clone in, or doesn't have the repository. No network fault. */
export function isRemoteWorkspaceCloneRefusedError(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if (current instanceof RemoteWorkspaceOperationError && SANDBOX_PREPARE_GIT_REFUSED.test(current.message)) return true;
    current = current.cause;
  }
  return false;
}

/** Fork: a repository that the saved folder should hold isn't in it. */
export function isRepositoryNotInSaveError(error: unknown): boolean {
  return error instanceof RemoteWorkspaceOperationError && /; remote_workspace_repository_failed: stage=inspect reason=repository_missing(?: |$)/.test(error.message);
}

export function isRemoteWorkspaceGitNetworkFailedError(error: unknown): boolean {
  let current = error;
  for (let depth = 0; depth < 5 && current instanceof Error; depth++) {
    if (current instanceof RemoteWorkspaceOperationError && SANDBOX_PREPARE_GIT_NETWORK_FAILED.test(current.message)) {
      return true;
    }
    current = current.cause;
  }
  return false;
}
// Node reports ENOSPC or EDQUOT. Git, tar, and sandbox Git storage-guard child processes report the text.
const DISK_FULL_CHECK = String.raw`const diskFull=e=>['ENOSPC','EDQUOT'].includes(e?.code)||/No space left on device|Disk quota exceeded|paperclip_git_storage_limit:[^\n]*(?:too little free disk space|too few free inodes|stopped at its storage budget)/i.test(String(e?.stderr??'')+String(e?.message??''));`;
const CAPTURE_FAILURE_CHECK = `const captureFailure=${remoteWorkspaceCaptureFailureMessage.toString()};const failureDetail=${remoteWorkspaceFailureDetail.toString()};`;
// The only sandbox text a capture failure may add: a fixed stage plus bounded
// structured fields from remoteWorkspaceFailureDetail. Anything else is dropped.
const SANDBOX_CAPTURE_CAUSE = /^remote_workspace_capture_failed: stage=(?:helper|archive|publish)(?: (?:helper_)?(?:code|exit|signal|syscall|killed|program|name|reason)=[A-Za-z0-9_]{1,64}){0,16}$/;
// The sandbox inventory script's own refusal: a fixed token or an errno code.
const READONLY_INVENTORY_FAILURE = /^remote_workspace_readonly_capture_(?:unsafe|budget|git_storage_limit|git_storage_guard_unavailable|fs_e[a-z0-9]{2,15})$/;
// Setup scripts name the step they were in plus closed, structured fields. A
// reason is only a script's own snake_case refusal code; Git output selects a
// fixed label and is never copied. The server drops anything outside this grammar.
const SETUP_FAILURE_CHECK = String.raw`const setupFailure=(prefix,stage,error)=>{const fields=['stage='+stage];
 const message=typeof error?.message==='string'?error.message:'',stderr=typeof error?.stderr==='string'?error.stderr.trim():'';
 if(/^[a-z][a-z_]{2,47}$/.test(message))fields.push('reason='+message);
 const archive=/^remote_workspace_archive_([a-z_]{1,48})$/.exec(stderr)?.[1];if(archive)fields.push('archive='+archive);
 const errno=/^(E[A-Z0-9]{1,20}):/.exec(stderr)?.[1];if(errno)fields.push('code='+errno);
 if(diskFull(error))fields.push('disk=full');
 if(typeof error?.cmd==='string'&&error.cmd.startsWith('git ')){
  const git=[[/Authentication failed|could not read Username|Permission denied \(publickey\)|terminal prompts disabled|returned error: 40[13]/i,'auth_failed'],
   [/Repository not found|does not appear to be a git repository|returned error: 404/i,'repository_not_found'],
   [/Could not resolve host|Connection (?:timed out|refused|reset)|Failed to connect|unable to access|early EOF|RPC failed|remote end hung up unexpectedly|returned error: 5\d\d|Recv failure|SSL_ERROR_SYSCALL|GnuTLS recv error|HTTP\/2 stream \d+ was not closed cleanly/i,'network'],
   [/unknown revision|not a valid ref|Needed a single revision|invalid reference|did not match any|couldn't find remote ref/i,'ref_not_found'],
   [/paperclip_git_storage_limit:[^\n]*(?:too little free disk space|too few free inodes|stopped at its storage budget)/i,'storage_limit'],
   [/paperclip_git_storage_limit:/i,'storage_guard_unavailable']]
   .find(([pattern])=>pattern.test(stderr))?.[1];if(git)fields.push('git='+git);}
 for(const field of failureDetail(error).split(' ').filter(Boolean))if(!fields.some(value=>value.startsWith(field.split('=')[0]+'='))&&!(field==='reason=git_storage_guard_unavailable'&&fields.includes('git=storage_guard_unavailable')))fields.push(field);
 return prefix+': '+fields.join(' ');};`;
const SANDBOX_SETUP_CAUSE = /^remote_workspace_(prepare|repository|restore)_failed: stage=[a-z_]{1,32}(?: (?:reason|archive|disk|git|code|exit|signal|syscall|killed|program|name)=[A-Za-z0-9_]{1,64}){0,16}$/;
// A recovered-copy check names its own refusal or the filesystem errno; never a path.
const SANDBOX_RECOVERY_ATTACHMENT_CAUSE =
  /^remote_workspace_recovery_attachment_invalid: reason=(?:invalid_attachment|unsafe_attachment|missing_workspace|attachment_proof_changed|filesystem)(?: code=E[A-Z0-9]{1,20})?$/;

type RemoteWorkspaceOperation = "prepare" | "repository" | "archive_helper" | "capture" | "download" | "upload" | "restore" | "cleanup" | "recovery_attachment";

export class RemoteWorkspaceOperationTimeoutError extends Error {
  constructor(readonly operation: RemoteWorkspaceOperation, readonly timeoutMs: number) {
    super(`remote_workspace_operation_timed_out: ${operation} (configured timeout ${timeoutMs}ms)`);
    this.name = "RemoteWorkspaceOperationTimeoutError";
  }
}

/**
 * A failed remote workspace command. Its message names only server-validated
 * fields and an optional sandbox cause in a fixed grammar; never command output.
 */
export class RemoteWorkspaceOperationError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RemoteWorkspaceOperationError";
  }
}

/** Keep the setup decision, not a checkout path, original error chain or Git output. */
export function pendingRepositoryCause(error: unknown): Error | undefined {
  // Preserve the distinction run completion makes between a pre-send refusal
  // and a transient RPC response. Never carry the worker's message or payload.
  if (findPluginWorkerUnavailableError(error)) {
    return new PluginWorkerUnavailableError({ pluginId: "environment", workerStatus: null, message: "Plugin worker unavailable" });
  }
  const status = findTransientEnvironmentRpcUnavailableError(error)?.httpStatus;
  if (status != null) {
    return new JsonRpcCallError({ code: PLUGIN_RPC_ERROR_CODES.WORKER_ERROR,
      message: "Environment provider temporarily unavailable", data: { httpStatus: status } });
  }
  const reason = isRemoteWorkspaceGitAuthFailedError(error) ? "git=auth_failed"
    : isRemoteWorkspaceSandboxDiskFullError(error) || isSandboxProviderDiskFullError(error) ? "disk=full"
    : isRemoteWorkspaceGitNetworkFailedError(error) ? "git=network" : null;
  return reason ? new RemoteWorkspaceOperationError(`remote_workspace_repository_failed: stage=acquire ${reason}`) : undefined;
}

/**
 * The server-built diagnostic for a remote workspace failure, or null when the
 * error text is not one of these redacted forms and must stay off the record.
 */
const READONLY_CAPTURE_FAILURE_CAUSE =
  /^remote_workspace_readonly_capture_failed: stage=(?:inspect|transfer|verify|archive) reason=[a-z0-9_]{1,32} transport=[a-z_]{1,48}(?: code=[A-Z][A-Z0-9_]{1,31})?$/;

export function remoteWorkspaceFailureCause(error: unknown): string | null {
  if (error instanceof RemoteWorkspaceOperationError || error instanceof RemoteWorkspaceOperationTimeoutError
    || error instanceof RemoteWorkspaceRestoreError) return error.message;
  if (!(error instanceof Error)) return null;
  // A refused Git setting: the text that names the repository and the setting.
  const gitSetting = remoteWorkspaceGitSettingRefusal(error);
  if (gitSetting) return gitSetting;
  if (remoteWorkspaceCaptureFailureMessage({ message: error.message }) === error.message) {
    // A full disk keeps its exact message for retry and cache reclaim; the
    // record also names where the read-only fallback stopped.
    const fallback = error.message === REMOTE_WORKSPACE_SANDBOX_DISK_FULL && error.cause instanceof Error
      && READONLY_CAPTURE_FAILURE_CAUSE.test(error.cause.message) ? error.cause.message : null;
    return fallback ? `${error.message}; ${fallback}` : error.message;
  }
  // A read-only capture failure is server-built from closed fields.
  if (READONLY_CAPTURE_FAILURE_CAUSE.test(error.message)) return error.message;
  const operation = providerRefusals.get(error);
  return operation ? remoteWorkspaceProviderRefusalCause(operation, error) : null;
}

export const REMOTE_WORKSPACE_PREPARATION_TIMEOUT_CODE = "remote_workspace_prepare_timeout";

export class RemoteWorkspacePreparationTimeoutError extends RemoteWorkspaceOperationTimeoutError {
  readonly code = REMOTE_WORKSPACE_PREPARATION_TIMEOUT_CODE;

  constructor(error: RemoteWorkspaceOperationTimeoutError, message?: string) {
    super("prepare", error.timeoutMs);
    this.name = "RemoteWorkspacePreparationTimeoutError";
    this.cause = error;
    if (message) this.message = message;
  }
}

export const REMOTE_WORKSPACE_RESTORE_FAILED_CODE = "remote_workspace_restore_failed";

/** Where restoring a saved workspace into a new allocation stopped. */
export type RemoteWorkspaceRestoreStep = "snapshot_lookup" | "snapshot_download" | "sandbox_restore";

/**
 * A saved workspace that could not be restored before the agent started. The
 * saved version is never changed by a failed restore. The message names the
 * step and a redacted cause; provider or command text is never copied.
 * `retryable` is set only when the owner re-read the same writer, epoch, and
 * saved version with no unsaved work, so a bounded retry cannot overwrite work.
 */
export class RemoteWorkspaceRestoreError extends Error {
  readonly code = REMOTE_WORKSPACE_RESTORE_FAILED_CODE;

  constructor(readonly step: RemoteWorkspaceRestoreStep, readonly retryable: boolean, cause: unknown) {
    super(`${REMOTE_WORKSPACE_RESTORE_FAILED_CODE}: step=${step}; ${remoteWorkspaceRestoreFailureDetail(step, cause)}`);
    this.name = "RemoteWorkspaceRestoreError";
    this.cause = cause;
  }
}

function remoteWorkspaceRestoreFailureDetail(step: RemoteWorkspaceRestoreStep, cause: unknown) {
  const known = remoteWorkspaceFailureCause(cause);
  if (known) return known;
  // Server-side restore refusals are fixed snake_case codes.
  if (cause instanceof Error && /^remote_workspace_[a-z_]{3,64}$/.test(cause.message)) return cause.message;
  const { label, code, status } = sandboxProviderFailureLabel(cause);
  return `${step === "snapshot_download" ? "storage" : "transport"}=${label}${code ? ` code=${code}` : ""}${status ? ` status=${status}` : ""}`;
}

// A restore stage that reports a full sandbox disk, in the grammar of SANDBOX_SETUP_CAUSE.
const RESTORE_DISK_FULL = /(?:^|; )remote_workspace_restore_failed: stage=[a-z_]{1,32}(?: [a-z_]+=[A-Za-z0-9_]{1,64}){0,16}? reason=sandbox_disk_full(?: |$)/;

/** A sandbox restore refused because the sandbox disk is full, at any restore stage. */
export function isRemoteWorkspaceRestoreDiskFull(error: unknown): boolean {
  return error instanceof Error && RESTORE_DISK_FULL.test(error.message);
}

/** The restore failure carried by a setup error, through at most four causes. */
export function findRemoteWorkspaceRestoreError(error: unknown): RemoteWorkspaceRestoreError | null {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    if (cause instanceof RemoteWorkspaceRestoreError) return cause;
  }
  return null;
}

const TRANSPORT_FAILURE_LABELS: Array<[RegExp, string]> = [
  [/daytona_sandbox_not_found/i, "daytona_sandbox_not_found"],
  [/sandbox lease \S+ is no longer active/i, "sandbox_lease_inactive"],
  // The provider was still stopping, archiving, or starting the sandbox.
  [/state change in progress|\bis still [a-z_]+ at its start deadline\b|\bis still settling cancelled work\b/i, "sandbox_state_transition"],
  [/\b(?:EACCES|EPERM|permission denied)\b/i, "permission_denied"],
  [/\b(?:not (?:started|running)|is stopped|state[^A-Za-z]{1,4}stopped|stopped sandbox|failed to resolve container ip|is the sandbox started)\b/i, "sandbox_not_running"],
  [/\b(?:timed? ?out|timeout|ETIMEDOUT)\b/i, "transport_timeout"],
  [/\b(?:ECONNRESET|ECONNREFUSED|EPIPE|ENOTFOUND|EAI_AGAIN|socket hang up|fetch failed|channel lost|transport_closed|websocket)\b/i, "transport_closed"],
  [/\b(?:401|403|unauthori[sz]ed|forbidden)\b/i, "provider_access_denied"],
  [/\b(?:429|rate.?limit(?:ed)?)\b/i, "provider_rate_limited"],
  [/\b(?:5\d\d|service unavailable|bad gateway|internal server error)\b/i, "provider_unavailable"],
];

// Copy-back errors the provider threw before any exit status, by operation.
// The error itself is rethrown unchanged, so existing callers and classifiers
// keep their contracts; only the recorded cause is derived from this.
const providerRefusals = new WeakMap<object, RemoteWorkspaceOperation>();
function noteProviderRefusal(operation: RemoteWorkspaceOperation, error: unknown) {
  if (error && typeof error === "object" && !providerRefusals.has(error)) providerRefusals.set(error, operation);
}

/**
 * A copy-back command that never produced an exit status (the provider or its
 * transport threw) is named by a closed label and an optional errno-style code.
 * Provider text can carry sandbox paths or identifiers, so it is never copied.
 */
function remoteWorkspaceProviderRefusalCause(operation: RemoteWorkspaceOperation, error: unknown): string | null {
  // Archive-safety and Git-metadata refusals have their own exact diagnostics.
  if (["restore_unsafe_archive", "restore_invalid_metadata"].includes(classifyWorkspaceRestoreFailure(error))) return null;
  const { label, code } = sandboxProviderFailureLabel(error);
  return `remote_workspace_operation_failed: operation=${operation} transport=${label}${code ? ` code=${code}` : ""}`;
}

/**
 * Name a sandbox provider failure by a closed label, an errno-style code, and
 * an HTTP-style status. Provider text can carry sandbox paths or identifiers,
 * so it only selects the label and is never copied into the result.
 */
export function sandboxProviderFailureLabel(error: unknown): { label: string; code: string | null; status: number | null } {
  const texts: string[] = [];
  let code: string | null = null;
  let status: number | null = null;
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    if (cause instanceof Error) texts.push(cause.message);
    else if (typeof cause === "string") texts.push(cause);
    const candidate = (cause as { code?: unknown }).code;
    if (!code && typeof candidate === "string" && /^[A-Z][A-Z0-9_]{1,31}$/.test(candidate)) code = candidate;
    for (const key of ["status", "statusCode"] as const) {
      const value = (cause as Record<string, unknown>)[key];
      if (status === null && Number.isInteger(value) && (value as number) >= 100 && (value as number) <= 599) status = value as number;
    }
  }
  const text = texts.join("\n");
  const label = TRANSPORT_FAILURE_LABELS.find(([pattern]) => pattern.test(text) || (code !== null && pattern.test(code)))?.[1]
    ?? "provider_error";
  return { label, code, status };
}

const WORKSPACE_COMMAND_TIMEOUT_MS = 300_000;

/** Environment variable that sets the most time one workspace archive command (capture or restore) may take. */
export const REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_ENV = "PAPERCLIP_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS";
const DEFAULT_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS = 30 * 60_000;
const MAX_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS = 24 * 60 * 60_000;

/**
 * The budget for one workspace capture or restore command. The command walks, hashes and verifies
 * the whole tree, so its budget grows with the tree like the archive transfer's (60 s plus 1 s per
 * MiB), never below the fixed command budget, up to PAPERCLIP_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS
 * (default 30 minutes). An unknown size takes that ceiling.
 */
export function remoteWorkspaceArchiveTimeoutMs(byteSize: number | null, env: NodeJS.ProcessEnv = process.env): number {
  const raw = env[REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_ENV]?.trim();
  const configured = raw ? Number(raw) : Number.NaN;
  const ceiling = Number.isSafeInteger(configured) && configured >= WORKSPACE_COMMAND_TIMEOUT_MS
    && configured <= MAX_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS ? configured : DEFAULT_REMOTE_WORKSPACE_ARCHIVE_TIMEOUT_MS;
  if (byteSize === null || !Number.isSafeInteger(byteSize) || byteSize < 0) return ceiling;
  return Math.min(ceiling, Math.max(WORKSPACE_COMMAND_TIMEOUT_MS, 60_000 + Math.ceil(byteSize / 1024 ** 2) * 1_000));
}

/** Once the tree holds this many bytes, its archive budget is already the ceiling. */
function remoteWorkspaceTreeSizeLimit() {
  return Math.floor(Math.max(0, remoteWorkspaceArchiveTimeoutMs(null) - 60_000) / 1_000) * 1024 ** 2;
}

/**
 * The unchanged-tree record. After a full capture whose tree did not change while it ran, the sandbox keeps
 * the capture's receipt, its manifest, and a fingerprint of the tree's metadata: for every file and link below
 * the workspace except `.paperclip-runtime` and Git's FETCH_HEAD (never saved), its path, mode, size,
 * modification and change times (ns), device, inode, link count and link target; for a folder its path and
 * mode, which is all the archive keeps of it; for a repository's index what it says, without the times it
 * keeps of the checked-out files. Whether the tree changed while the capture ran is decided with
 * the folders' times as well: a folder moved away and back leaves its files as they were, but the capture
 * may have missed them. No record is written while a process has a file of the workspace mapped for shared
 * writing: its next change need not move the file's times. The fingerprint covers more than the capture reads (Git internals,
 * dependency trees), so it can only call a tree changed that the capture would call unchanged, never the
 * reverse. The record is kept only when no entry changed in the 2 s before the walk (as Git treats racily
 * clean index entries), because a change in the same clock tick could leave the times unchanged. A later
 * save whose fingerprint matches returns that receipt without reading the files; the server then accepts it
 * only if it names the committed parent snapshot exactly. Any other case runs the full capture. A save that needs a
 * base comes from the same whole archive, so it leaves the same record. The server asks for the base before it accepts it.
 */
const CAPTURE_FINGERPRINT_BOUND_MS = 60_000;
/** Exported for its own test. */
export const CAPTURE_FINGERPRINT = String.raw`const captureCacheDir=root=>path.join(root,'.paperclip-runtime','workspace-capture-cache');
const ensureCaptureCacheDir=async root=>{let p=root;for(const s of ['.paperclip-runtime','workspace-capture-cache']){p=path.join(p,s);
  await fs.mkdir(p,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});const st=await fs.lstat(p);if(st.isSymbolicLink()||!st.isDirectory())throw Error('unsafe_capture_cache');}return p;};
const treeFingerprint=async(root,ms)=>{const crypto=require('node:crypto'),hash=crypto.createHash('sha256'),whole=crypto.createHash('sha256'),until=Date.now()+ms;let entries=0,newest=0n;
  const add=(line,times)=>{hash.update(line.join('\0')+'\n');whole.update([...line,...times].join('\0')+'\n');};
  const top=await fs.lstat(root,{bigint:true});add(['.',top.mode,top.dev,top.ino],[]);const rootReal=await fs.realpath(root);
  const inside=async p=>{const real=await fs.realpath(p).catch(()=>null);return real!==null&&(real===rootReal||real.startsWith(rootReal+path.sep));};
  // Git state the capture reads but this walk cannot see (a linked worktree's admin directory, a shared common
  // directory or alternate objects elsewhere, a link inside Git storage) makes the tree uncoverable: no record, no reuse.
  const gitCovered=async(dir,name,s,abs)=>{if(s.isSymbolicLink())return false;
    if(name==='.git'&&s.isFile()){const m=/^gitdir:[ \t]*(.+?)[ \t]*$/m.exec(await fs.readFile(abs,'utf8'));return Boolean(m)&&await inside(path.resolve(dir,m[1]));}
    if(name==='commondir'&&s.isFile())return await inside(path.resolve(dir,(await fs.readFile(abs,'utf8')).trim()));
    if(name==='alternates'&&s.isFile()&&path.basename(dir)==='info'&&path.basename(path.dirname(dir))==='objects')return s.size===0n;
    return true;};
  // Git's index holds, beside what is staged, the time and inode of every checked-out file. After a restore none fits, and the next
  // "git status" writes it anew. So it counts by what it says: entries, stages and flags, and what is staged against HEAD.
  const indexSays=async repo=>{const git=args=>require('node:util').promisify(require('node:child_process').execFile)('git',
      ['-C',repo,'-c','core.fsmonitor=false','-c','core.hooksPath=/dev/null','-c','protocol.allow=never',...args],{encoding:'buffer',maxBuffer:268435456,
       timeout:Math.max(1,until-Date.now()),env:{PATH:process.env.PATH,GIT_OPTIONAL_LOCKS:'0',GIT_CONFIG_NOSYSTEM:'1',GIT_CONFIG_GLOBAL:'/dev/null',GIT_TERMINAL_PROMPT:'0',GIT_NO_LAZY_FETCH:'1'}});
    const says=crypto.createHash('sha256').update((await git(['ls-files','-s','-v','-t','-z'])).stdout);
    // Before the first commit that is the empty tree. Only this comparison tells a staged empty file from one that "git add -N" announced, which
    // it leaves out (--ita-invisible-in-index).
    const base=await git(['rev-parse','-q','--verify','HEAD^{commit}']).then(()=>'HEAD',async()=>(await git(['hash-object','-t','tree','/dev/null'])).stdout.toString().trim());
    says.update((await git(['diff-index','--cached','--ita-invisible-in-index','--raw','-z',base,'--'])).stdout);
    return says.digest('hex');};
  const walk=async rel=>{const dir=rel?path.join(root,rel):root;for(const name of (await fs.readdir(dir)).sort()){
    if(Date.now()>until)return false;if(!rel&&name==='.paperclip-runtime')continue;const r=rel?rel+'/'+name:name,abs=path.join(root,r);
    const s=await fs.lstat(abs,{bigint:true}),folder=s.isDirectory(),of=[s.size,s.mtimeNs,s.ctimeNs,s.dev,s.ino,s.nlink];entries++;for(const t of [s.mtimeNs,s.ctimeNs])if(t>newest)newest=t;
    // The digest counts a folder by its name and mode only, as the saved archive does: its times also move when a file in it comes
    // and goes (every "git status" does that in .git), and whatever is in it has its own line. The whole digest counts them.
    if(name==='FETCH_HEAD'&&s.isFile()&&r.split('/').includes('.git')&&!r.split('/').includes('refs'))continue;
    const says=name==='index'&&s.isFile()&&path.basename(dir)==='.git'?await indexSays(path.dirname(dir)).catch(()=>null):null;
    if(says)add([r,s.mode,'index',says],of);else if(folder)add([r,s.mode,'folder'],of);else add([r,s.mode,...of,s.isSymbolicLink()?await fs.readlink(abs):''],[]);
    if((name==='.git'||r.split('/').includes('.git'))&&!await gitCovered(dir,name,s,abs))return false;
    if(s.isDirectory()&&!await walk(r))return false;}return true;};
  if(!await walk(''))return null;const mark=path.join(await ensureCaptureCacheDir(root),'clock');await fs.writeFile(mark,'');
  const now=(await fs.lstat(mark,{bigint:true})).ctimeNs;return {digest:hash.digest('hex'),whole:whole.digest('hex'),entries,settled:newest<now-2000000000n};};
// A process that has a file of the workspace mapped shared and writable can go on changing it without a new time on the file.
const mappedForWriting=async root=>{const real=await fs.realpath(root);for(const pid of await fs.readdir('/proc').catch(()=>[])){if(!/^\d+$/.test(pid))continue;
  const maps=await fs.readFile('/proc/'+pid+'/maps','utf8').catch(()=>'');
  for(const line of maps.split('\n')){const m=/^\S+ .w.s \S+ \S+ \d+ +(\/.*)$/.exec(line);if(m&&m[1].startsWith(real+'/')&&!m[1].startsWith(real+'/.paperclip-runtime/'))return true;}}return false;};
const readCaptureCache=async root=>{const dir=captureCacheDir(root),record=path.join(dir,'record.json'),manifest=path.join(dir,'manifest.pcws');
  const st=await fs.lstat(dir).catch(()=>null);if(!st||st.isSymbolicLink()||!st.isDirectory())return null;
  const r=await fs.lstat(record).catch(()=>null),m=await fs.lstat(manifest).catch(()=>null);
  if(!r?.isFile()||r.isSymbolicLink()||r.size>16384||!m?.isFile()||m.isSymbolicLink())return null;
  const value=JSON.parse(await fs.readFile(record,'utf8'));if(value?.schema!=='paperclip.workspace-capture-cache.v1'||value.manifestBytes!==m.size)return null;
  return {...value,manifestPath:manifest};};
const writeCaptureCache=async(root,fingerprint,receipt,archive)=>{const dir=await ensureCaptureCacheDir(root),crypto=require('node:crypto');
  await fs.rm(path.join(dir,'record.json'),{force:true});const handle=await fs.open(archive,'r');let manifestBytes;
  try{const head=Buffer.alloc(10);if((await handle.read(head,0,10,0)).bytesRead!==10||!/^PCWS[12]\n$/.test(head.subarray(0,6).toString()))throw Error('invalid');
   const size=head.readUInt32BE(6);if(size>67108864)throw Error('too_large');const body=Buffer.alloc(size);if((await handle.read(body,0,size,10)).bytesRead!==size)throw Error('truncated');
   if(crypto.createHash('sha256').update(body).digest('hex')!==receipt.manifestDigest)throw Error('invalid');
   const temp=path.join(dir,'manifest.'+crypto.randomUUID()+'.tmp');await fs.writeFile(temp,Buffer.concat([head,body]),{mode:0o600,flag:'wx'});
   await fs.rename(temp,path.join(dir,'manifest.pcws'));manifestBytes=10+size;}finally{await handle.close();}
  const temp=path.join(dir,'record.'+crypto.randomUUID()+'.tmp');await fs.writeFile(temp,JSON.stringify({schema:'paperclip.workspace-capture-cache.v1',
   fingerprint:fingerprint.digest,manifestBytes,receipt:{manifestDigest:receipt.manifestDigest,sha256:receipt.sha256,byteSize:receipt.byteSize,entries:receipt.entries}}),{mode:0o600,flag:'wx'});
  await fs.rename(temp,path.join(dir,'record.json'));};`;

/**
 * Estimates the bytes the capture reads: the sizes of the workspace's regular files, without reading
 * them or following a link. Like the capture, it skips `.paperclip-runtime` and a dependency tree
 * (`node_modules` beside a `package.json`, or a Python virtual environment) unless Git tracks it; when
 * it cannot tell, it counts the tree. It checks its time and byte limits after every entry and stops
 * once the total reaches the limit. An entry it cannot read, or a walk longer than its own short bound,
 * makes the size unknown (null), so the capture takes the ceiling instead of a budget sized from part
 * of the tree. The bound is far below the helper-install command's budget, and the install then exits.
 */
const TREE_SIZE_BOUND_MS = 20_000;
const TREE_SIZE_SCRIPT = String.raw`const treeBytes=(root,limit,ms)=>new Promise(resolve=>{let bytes=0,stop=false;const pending=[[root,false]],until=Date.now()+ms;
 const timer=setTimeout(()=>{stop=true;resolve(null);},ms);const done=v=>{clearTimeout(timer);resolve(v);};
 const tracked=(dir,name)=>new Promise(ok=>require('node:child_process').execFile('git',['-C',dir,'ls-files','-z','--',name],
  {timeout:Math.max(1,until-Date.now()),maxBuffer:1048576,env:{...process.env,GIT_OPTIONAL_LOCKS:'0',GIT_TERMINAL_PROMPT:'0'}},
  (error,stdout)=>ok(error?true:stdout.length>0)));
 (async()=>{while(pending.length){if(stop)return;const [dir,parentRepository]=pending.pop(),entries=await fs.readdir(dir,{withFileTypes:true});
   const repository=parentRepository||entries.some(e=>e.name==='.git'),dependencies=entries.some(e=>e.name==='package.json'&&e.isFile());
   for(const entry of entries){if(stop)return;if(bytes>=limit)return done(limit);const file=path.join(dir,entry.name);
    if(dir===root&&entry.name==='.paperclip-runtime')continue;
    if(entry.isDirectory()){
     const dependency=entry.name==='node_modules'?dependencies:await fs.lstat(path.join(file,'pyvenv.cfg')).then(s=>s.isFile(),()=>false);
     if(dependency&&!(repository&&await tracked(dir,entry.name)))continue;pending.push([file,repository]);}
    else if(entry.isFile())bytes+=(await fs.lstat(file)).size;}}
  done(Math.min(bytes,limit));})().catch(()=>done(null));});`;

async function command(target: RemoteWorkspaceTarget, operation: RemoteWorkspaceOperation,
  args: string[], env?: Record<string, string>, timeoutMs = WORKSPACE_COMMAND_TIMEOUT_MS) {
  const execute = () => target.runner!.execute({ command: "node", args, cwd: target.remoteCwd,
    env: { NODE_OPTIONS: "", NODE_PATH: "", ...env, NODE_NO_WARNINGS: "1" }, timeoutMs, bypassSession: true });
  // Copy-back and restore record why the provider refused the command.
  const result = operation === "capture" || operation === "archive_helper" || operation === "restore"
    ? await execute().catch((error: unknown) => { noteProviderRefusal(operation, error); throw error; })
    : await execute();
  if (result.timedOut) throw new RemoteWorkspaceOperationTimeoutError(operation, timeoutMs);
  if (result.exitCode !== 0) {
    const gitOperation = "remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation before saving the workspace";
    // One-shot providers can return combined output in stdout. Keep the same
    // exact safe diagnostics; never forward arbitrary output from either stream.
    const output = [result.stderr.trim(), result.stdout.trim()];
    const reported = output.find(value => [gitOperation, REMOTE_WORKSPACE_SANDBOX_DISK_FULL].includes(value))
      ?? (operation === "capture" || operation === "archive_helper"
        ? output.find(value => remoteWorkspaceCaptureFailureMessage({ message: value }) === value || READONLY_INVENTORY_FAILURE.test(value))
        : undefined);
    if (reported) throw remoteWorkspaceArchiveError(reported);
    const cause = operation === "capture" || operation === "archive_helper"
      ? output.find(value => value.length <= 1024 && SANDBOX_CAPTURE_CAUSE.test(value))
      : operation === "recovery_attachment"
        ? output.find(value => value.length <= 1024 && SANDBOX_RECOVERY_ATTACHMENT_CAUSE.test(value))
        : output.find(value => value.length <= 1024 && SANDBOX_SETUP_CAUSE.exec(value)?.[1] === operation);
    const status = [`operation=${operation}`,
      Number.isSafeInteger(result.exitCode) ? `exit=${result.exitCode}` : null,
      typeof result.signal === "string" && /^SIG[A-Z0-9]{1,12}$/.test(result.signal) ? `signal=${result.signal}` : null,
    ].filter(Boolean).join(" ");
    throw new RemoteWorkspaceOperationError(`remote_workspace_operation_failed: ${status}${cause ? `; ${cause}` : ""}`);
  }
  return result.stdout;
}

const RECOVERY_ATTACHMENT = String.raw`
const fs=require('node:fs/promises'),path=require('node:path');
(async()=>{
 const [root,raw]=process.argv.slice(1),input=JSON.parse(raw);
 if(!path.isAbsolute(root)||!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(input.operationId)
  ||typeof input.provenance!=='string'||Buffer.byteLength(input.provenance)>16384)throw Error('invalid_attachment');
 const inspect=async p=>{try{return await fs.lstat(p)}catch(e){if(e.code==='ENOENT')return null;throw e}};
 const safeDirectory=async p=>{const s=await inspect(p);if(!s)return false;
  if(!s.isDirectory()||s.isSymbolicLink()||await fs.realpath(p)!==p)throw Error('unsafe_attachment');return true};
 if(!await safeDirectory(root))throw Error('missing_workspace');
 const parent=path.join(root,'.paperclip-recovered'),destination=path.join(parent,input.operationId);
 // Removal first renames a verified attachment here, so an interrupted delete
 // never leaves a proofless attachment behind; the next removal finishes it.
 const retiring=path.join(parent,'.retiring-'+input.operationId);
 const unlock=async p=>{const s=await fs.lstat(p);if(!s.isDirectory()||s.isSymbolicLink())return;
  await fs.chmod(p,0o700);for(const name of await fs.readdir(p))await unlock(path.join(p,name))};
 const discard=async()=>{await unlock(retiring);await fs.rm(retiring,{recursive:true});
  await fs.rmdir(parent).catch(e=>{if(e.code!=='ENOTEMPTY'&&e.code!=='EEXIST')throw e})};
 if(!await safeDirectory(parent)){process.stdout.write('missing');return}
 let resumed=false;
 if(input.remove===true&&await safeDirectory(retiring)){await discard();resumed=true}
 if(!await safeDirectory(destination)){process.stdout.write(resumed?'removed':'missing');return}
 const proof=path.join(destination,'provenance.json'),s=await inspect(proof);
 if(!s?.isFile()||s.isSymbolicLink()||s.nlink!==1||s.size>16384||await fs.readFile(proof,'utf8')!==input.provenance)
  throw Error('attachment_proof_changed');
 if(input.remove!==true){process.stdout.write('present');return}
 await fs.rename(destination,retiring);await discard();
 process.stdout.write('removed');
})().catch(e=>{const known=['invalid_attachment','unsafe_attachment','missing_workspace','attachment_proof_changed'];
 const code=typeof e?.code==='string'&&/^E[A-Z0-9]{1,20}$/.test(e.code)?' code='+e.code:'';
 process.stderr.write('remote_workspace_recovery_attachment_invalid: reason='+(known.includes(e?.message)?e.message:'filesystem')+code);
 process.exitCode=1});`;

/** Reuse a restored attachment only with its exact provenance. User edits to
 * its files remain intact; unknown destinations are never overwritten. */
export async function hasRemoteRecoveryAttachment(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; operationId: string; provenance: string;
}) {
  const output = await command(input.target, "recovery_attachment", ["-e", RECOVERY_ATTACHMENT,
    input.remoteCwd, JSON.stringify({ operationId: input.operationId, provenance: input.provenance })], undefined, 30_000);
  if (output !== "present" && output !== "missing") throw new Error("remote_workspace_recovery_attachment_invalid");
  return output === "present";
}

/** Remove a retired attachment, but only while its exact provenance is still
 * in place; anything else at that path is left alone. */
export async function removeRemoteRecoveryAttachment(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; operationId: string; provenance: string;
}) {
  const output = await command(input.target, "recovery_attachment", ["-e", RECOVERY_ATTACHMENT,
    input.remoteCwd, JSON.stringify({ operationId: input.operationId, provenance: input.provenance, remove: true })]);
  if (output !== "removed" && output !== "missing") throw new Error("remote_workspace_recovery_attachment_invalid");
  return output === "removed";
}

// The recovered-copy script exits 1 after writing one closed reason. Any other
// failure, such as an SSH connection error (exit 255) with no reason, is not a
// refusal by the script.
const RECOVERY_ATTACHMENT_REFUSAL = new RegExp(
  `^remote_workspace_operation_failed: operation=recovery_attachment exit=1; ${SANDBOX_RECOVERY_ATTACHMENT_CAUSE.source.slice(1)}`);

/** The sandbox ran the recovered-copy check and refused it with its closed
 * reason. Timeouts, provider transport failures and unexplained exits are not
 * refusals. */
export function isRemoteRecoveryAttachmentRefusal(error: unknown): error is RemoteWorkspaceOperationError {
  return error instanceof RemoteWorkspaceOperationError && RECOVERY_ATTACHMENT_REFUSAL.test(error.message);
}

// A fresh clone from a network remote is blobless (--filter=blob:none): it gets
// every commit and tree, but only the file contents a checkout needs. A full
// clone also downloads every historical blob, which alone can exceed a Cloud
// sandbox's per-command Git storage budget. Checkout of another revision can
// fetch missing blobs, so the staged checkout steps use the clone's credentials.
// A server without filter support ignores the filter and sends a full clone.
// A clone that a configured ref or an existing branch replaces at once skips its own
// checkout. With a server that filters, files that only the default branch has are
// then not fetched; a server without filter support still sends them. Without a ref
// or an existing branch, the clone's own checkout is the only one and stays.
// A local path or file:// origin is cloned in full: a saved workspace keeps
// only a promisor remote whose URL works on another machine.
function bloblessCloneSource(repoUrl: string): boolean {
  if (!repoUrl || /[\u0000-\x20\u007f\\]/u.test(repoUrl)) return false;
  if (/^[a-z][a-z0-9+.-]*:\/\//iu.test(repoUrl)) {
    try {
      const url = new URL(repoUrl);
      return ["http:", "https:", "ssh:", "git:"].includes(url.protocol) && Boolean(url.hostname);
    } catch { return false; }
  }
  return !/^[a-z]:[\/\\]/iu.test(repoUrl) && /^(?:[a-z0-9._-]+@)?(?:[a-z0-9._-]+|\[[a-f0-9:]+\]):[^\s]+$/iu.test(repoUrl);
}

/** The only file a new folder without repositories gets: it keeps Paperclip's runtime and repository folders out of Git. */
const EMPTY_WORKSPACE_GITIGNORE = "/.paperclip-runtime/\n/.paperclip-repositories/\n";

const PREPARE = String.raw`
const fs = require('node:fs/promises'), path = require('node:path'), cp = require('node:child_process');
const {promisify}=require('node:util'); const exec=promisify(cp.execFile);
${DISK_FULL_CHECK}${CAPTURE_FAILURE_CHECK}${SETUP_FAILURE_CHECK}let stage='validate';
(async()=>{
 const [root,raw]=process.argv.slice(1), input=JSON.parse(raw);
 if (!path.isAbsolute(root)||!/^[a-f0-9]{64}$/.test(input.preparationIdentity)) throw Error('invalid_root');
 const noConfig={GIT_TERMINAL_PROMPT:'0',GIT_CONFIG_NOSYSTEM:'1',GIT_CONFIG_GLOBAL:'/dev/null',GIT_CONFIG_SYSTEM:'/dev/null',GIT_CONFIG_COUNT:'0',GIT_CONFIG_PARAMETERS:'',GIT_TEMPLATE_DIR:'',GIT_ASKPASS:'',SSH_ASKPASS:''};
 const isolated={...process.env,...noConfig};for(const key of Object.keys(isolated))if(/^GIT_CONFIG_(KEY|VALUE)_\d+$/.test(key))delete isolated[key];
 const cloneEnv={...isolated};for(const key of input.authEnvKeys)if(/^GIT_CONFIG_(COUNT|(KEY|VALUE)_\d+)$/.test(key)&&process.env[key]!==undefined)cloneEnv[key]=process.env[key];
 stage='create_parent';let current='/'; for(const part of path.dirname(root).split('/').filter(Boolean)) {
  current=path.join(current,part); await fs.mkdir(current,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});
  const s=await fs.lstat(current); if(!s.isDirectory()||s.isSymbolicLink())throw Error('unsafe_root');
 }
 stage='inspect_existing';const prior=await fs.lstat(root).catch(e=>{if(e.code==='ENOENT')return null;throw e});
 if(prior){
  if(!prior.isDirectory()||prior.isSymbolicLink()||await fs.realpath(root)!==root)throw Error('unsafe_root');
  const runtime=path.join(root,'.paperclip-runtime'),marker=path.join(runtime,'workspace-ready.json');
  const dir=await fs.lstat(runtime);if(!dir.isDirectory()||dir.isSymbolicLink())throw Error('unsafe_receipt');
  const file=await fs.lstat(marker);if(!file.isFile()||file.isSymbolicLink()||file.nlink!==1||file.size>16384)throw Error('unsafe_receipt');
  if(JSON.parse(await fs.readFile(marker,'utf8')).preparationIdentity!==input.preparationIdentity)throw Error('workspace_owner_changed');
  process.stdout.write(JSON.stringify({cwd:root}));return;
 }
 if(input.probeOnly){process.stdout.write(JSON.stringify({cloneRequired:true}));return;}
 stage='stage';const staged=await fs.mkdtemp(root+'.preparing-');let published=false;
 try{
 if(input.kind==='git'){
  stage='clone';await exec('git',['-c','core.hooksPath=/dev/null','-c','init.templateDir=',...input.authArgs,'clone','--no-hardlinks',...(input.blobless?['--filter=blob:none']:[]),...(input.ref||input.branchMode==='existing'?['--no-checkout']:[]),'--',input.repoUrl,staged],{env:cloneEnv});
  const git=async args=>exec('git',['-c','core.hooksPath=/dev/null',...input.authArgs,'-C',staged,...args],{env:cloneEnv});
  if(input.branchMode==='existing'){
   stage='checkout_branch';if(!input.branchName)throw Error('existing_branch_required');
   await git(['check-ref-format','--branch',input.branchName]);
   const remoteRef='refs/remotes/origin/'+input.branchName;
   await git(['rev-parse','--verify','--quiet',remoteRef+'^{commit}']);
   const local=await git(['show-ref','--verify','--quiet','refs/heads/'+input.branchName]).then(()=>true,()=>false);
   await git(local?['checkout',input.branchName]:['checkout','-b',input.branchName,remoteRef]);
  }else{
   stage='checkout_ref';
   ${checkoutConfiguredRefScript}
   if(input.branchName)await git(['checkout','-B',input.branchName]);
   ${checkoutPushedBranchScript}
  }
  stage='configure';await fs.mkdir(path.join(staged,'.git','info'),{recursive:true,mode:0o700});
  await fs.appendFile(path.join(staged,'.git','info','exclude'),'\n/.paperclip-runtime/\n/.paperclip-repositories/\n');
 }else{
  stage='configure';await fs.writeFile(path.join(staged,'.gitignore'),${JSON.stringify(EMPTY_WORKSPACE_GITIGNORE)},{flag:'wx',mode:0o600});
 }
 stage='write_receipt';const runtime=path.join(staged,'.paperclip-runtime');await fs.mkdir(runtime,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});
 const runtimeStat=await fs.lstat(runtime);if(!runtimeStat.isDirectory()||runtimeStat.isSymbolicLink())throw Error('unsafe_receipt');
 await fs.writeFile(path.join(runtime,'workspace-ready.json'),JSON.stringify({preparationIdentity:input.preparationIdentity}),{flag:'wx',mode:0o600});
 // Asked only when the server may save this folder's known first version itself: true only if
 // this command made the standard folder (just the ignore file, mode 0600, and its own receipt).
 let standard=false;if(input.reportCreated&&input.kind==='empty'){
  const ignore=path.join(staged,'.gitignore'),file=await fs.lstat(ignore);
  standard=file.isFile()&&file.nlink===1&&(file.mode&0o777)===0o600&&await fs.readFile(ignore,'utf8')===${JSON.stringify(EMPTY_WORKSPACE_GITIGNORE)}
   &&(await fs.readdir(staged)).sort().join('/')==='.gitignore/.paperclip-runtime'&&(await fs.readdir(runtime)).join('/')==='workspace-ready.json';
 }
 stage='publish';if(await fs.realpath(path.dirname(root))!==path.dirname(root))throw Error('unsafe_root');
 await fs.rename(staged,root);published=true;
 const cwd=await fs.realpath(root);process.stdout.write(JSON.stringify(standard?{cwd,created:true}:{cwd}));
 }finally{if(!published)await fs.rm(staged,{recursive:true,force:true}).catch(()=>{});}
})().catch(error=>{process.stderr.write(setupFailure('remote_workspace_prepare_failed',stage,error));process.exitCode=1});`;

/**
 * Returns true only when `reportCreated` was asked and this call made the standard empty folder.
 * `onCloneRequired` runs once, right before a Git folder that is not there yet is cloned.
 */
export async function prepareRemoteWorkspaceDirectory(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; source: RemoteWorkspaceSource; resolveGitAuth: GitRemoteAuthProvider;
  preparationIdentity: string; reportCreated?: boolean; onCloneRequired?: () => void;
  /** Fork: the branch to stand on when the remote has it. */
  pushedBranch?: string;
}): Promise<true | undefined> {
  if (input.source.kind === "git") {
    const prior = JSON.parse(await command(input.target, "prepare", ["-e", PREPARE, input.remoteCwd,
      JSON.stringify({ ...input.source, preparationIdentity: input.preparationIdentity,
        authArgs: [], authEnvKeys: [], probeOnly: true })])) as { cwd?: string; cloneRequired?: boolean };
    if (prior.cwd === input.remoteCwd) return;
    if (prior.cloneRequired !== true) throw new Error("remote_workspace_root_changed");
    input.onCloneRequired?.();
  }
  const auth = input.source.kind === "git" ? await input.resolveGitAuth(input.source.repoUrl) : null;
  const output = await command(input.target, "prepare", ["-e", PREPARE, input.remoteCwd,
    JSON.stringify({ ...input.source, preparationIdentity: input.preparationIdentity,
      blobless: input.source.kind === "git" && bloblessCloneSource(input.source.repoUrl),
      authArgs: auth?.configArgs ?? [], authEnvKeys: Object.keys(auth?.env ?? {}),
      ...(input.pushedBranch ? { pushedBranch: input.pushedBranch } : {}),
      ...(input.reportCreated ? { reportCreated: true } : {}) })], auth?.env);
  const result = JSON.parse(output) as { cwd: string; created?: unknown };
  if (result.cwd !== input.remoteCwd) throw new Error("remote_workspace_root_changed");
  return input.reportCreated && input.source.kind === "empty" && result.created === true ? true : undefined;
}

export const INITIAL_WORKSPACE_SAVE_SETTING = "PAPERCLIP_EXPERIMENTAL_INITIAL_WORKSPACE_SAVE";
const INITIAL_SEED_SCHEMA = "paperclip.initial-workspace-seed.v1";
const INITIAL_SEED_MAX_BYTES = 1024;

/**
 * The first saved version of a folder `prepareRemoteWorkspaceDirectory` just made without repositories:
 * the archive of its one ignore file. The server makes it once per process from the same literal, so
 * an initial save of such a folder needs no capture, download or cleanup on the sandbox.
 */
export type InitialWorkspaceSeed = {
  schema: typeof INITIAL_SEED_SCHEMA; recipe: "empty-gitignore-v1"; archiveSchema: "paperclip.remote-workspace-archive.v1";
  sha256: string; byteSize: number; manifestDigest: string; entries: 1; pcwsBase64: string;
};

export function initialWorkspaceSeedEnabled() {
  return process.env[INITIAL_WORKSPACE_SAVE_SETTING] === "created-seed";
}

let initialSeed: { value: InitialWorkspaceSeed | null } | undefined;

/** Controller start-up starts the one build for this process; never waited on. A failed build leaves new saves stock. */
export function startStandardInitialSeed() {
  if (initialSeed || !initialWorkspaceSeedEnabled()) return;
  const state: { value: InitialWorkspaceSeed | null } = initialSeed = { value: null };
  void buildStandardInitialSeed().then(seed => { state.value = seed; },
    error => logger.warn({ err: error }, "Initial workspace seed unavailable; first saves capture the sandbox"));
}

/** The seed if it is ready now; null while it builds, after a failure, or when the setting is off. Never starts or waits. */
export function peekStandardInitialSeed(): InitialWorkspaceSeed | null {
  return initialWorkspaceSeedEnabled() ? initialSeed?.value ?? null : null;
}

async function buildStandardInitialSeed(): Promise<InitialWorkspaceSeed> {
  const scratch = await mkdtemp(path.join(os.tmpdir(), "pc-initial-workspace-seed-"));
  try {
    await chmod(scratch, 0o700);
    const source = path.join(scratch, "source"), ignore = path.join(source, ".gitignore");
    await mkdir(source, { mode: 0o700 });
    await writeFile(ignore, EMPTY_WORKSPACE_GITIGNORE, { flag: "wx", mode: 0o600 });
    if (((await lstat(ignore)).mode & 0o777) !== 0o600) throw new Error("remote_workspace_initial_seed_mode");
    const archivePath = path.join(scratch, "workspace.pcws");
    const receipt = await captureRemoteWorkspaceDirectory({ cwd: source, archivePath, exclude: [".paperclip-runtime"] });
    const bytes = await readFile(archivePath);
    if (bytes.length !== receipt.byteSize || createHash("sha256").update(bytes).digest("hex") !== receipt.sha256)
      throw new Error("remote_workspace_initial_seed_invalid");
    return readInitialWorkspaceSeed({ schema: INITIAL_SEED_SCHEMA, recipe: "empty-gitignore-v1", archiveSchema: receipt.schema,
      sha256: receipt.sha256, byteSize: receipt.byteSize, manifestDigest: receipt.manifestDigest, entries: receipt.entries,
      pcwsBase64: bytes.toString("base64") });
  } finally { await rm(scratch, { recursive: true, force: true }); }
}

/** Validates a seed read from an operation row (or just built); throws on anything but the exact recipe. */
export function readInitialWorkspaceSeed(value: unknown): InitialWorkspaceSeed {
  const seed = (value && typeof value === "object" ? value : {}) as Record<string, unknown>;
  const size = seed.byteSize, encoded = seed.pcwsBase64;
  if (seed.schema !== INITIAL_SEED_SCHEMA || seed.recipe !== "empty-gitignore-v1" || seed.archiveSchema !== "paperclip.remote-workspace-archive.v1"
    || seed.entries !== 1 || typeof size !== "number" || !Number.isSafeInteger(size) || size <= 10 || size > INITIAL_SEED_MAX_BYTES
    || typeof encoded !== "string" || encoded.length !== 4 * Math.ceil(size / 3)
    || typeof seed.sha256 !== "string" || !/^[a-f0-9]{64}$/.test(seed.sha256)
    || typeof seed.manifestDigest !== "string" || !/^[a-f0-9]{64}$/.test(seed.manifestDigest)) throw new Error("remote_workspace_initial_seed_invalid");
  const bytes = Buffer.from(encoded, "base64");
  if (bytes.length !== size || bytes.toString("base64") !== encoded || createHash("sha256").update(bytes).digest("hex") !== seed.sha256
    || bytes.subarray(0, 6).toString() !== "PCWS1\n") throw new Error("remote_workspace_initial_seed_invalid");
  const manifestSize = bytes.readUInt32BE(6);
  if (10 + manifestSize > size) throw new Error("remote_workspace_initial_seed_invalid");
  const manifest = bytes.subarray(10, 10 + manifestSize);
  if (createHash("sha256").update(manifest).digest("hex") !== seed.manifestDigest) throw new Error("remote_workspace_initial_seed_invalid");
  const parsed = JSON.parse(manifest.toString()) as { schema?: unknown; entries?: Array<{ type?: unknown; path?: unknown }> };
  if (parsed.schema !== "paperclip.remote-workspace-archive.v1" || !Array.isArray(parsed.entries) || parsed.entries.length !== 1
    || parsed.entries[0]?.type !== "file" || parsed.entries[0]?.path !== ".gitignore") throw new Error("remote_workspace_initial_seed_invalid");
  return { schema: INITIAL_SEED_SCHEMA, recipe: "empty-gitignore-v1", archiveSchema: "paperclip.remote-workspace-archive.v1",
    sha256: seed.sha256, byteSize: size, manifestDigest: seed.manifestDigest, entries: 1, pcwsBase64: encoded };
}

/** Writes an elected seed's bytes where an upload reads a captured archive; cleanup removes only that local copy. */
export async function materializeInitialWorkspaceSeed(seed: InitialWorkspaceSeed) {
  const checked = readInitialWorkspaceSeed(seed);
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-workspace-upload-"));
  try {
    const archivePath = path.join(root, "workspace.pcws");
    await writeFile(archivePath, Buffer.from(checked.pcwsBase64, "base64"), { flag: "wx", mode: 0o600 });
    const written = await readFile(archivePath);
    if (written.length !== checked.byteSize || createHash("sha256").update(written).digest("hex") !== checked.sha256)
      throw new Error("remote_workspace_initial_seed_invalid");
    return { schema: checked.archiveSchema, manifestDigest: checked.manifestDigest, sha256: checked.sha256, byteSize: checked.byteSize,
      entries: checked.entries, archivePath, cleanup: () => rm(root, { recursive: true, force: true }), usedReadOnlyFallback: false as const };
  } catch (error) {
    await rm(root, { recursive: true, force: true });
    throw error;
  }
}

export function remoteWorkspaceRepositoryPath(remoteRoot: string, repository: {
  id: string; relativePath: string; readOnly?: boolean;
}) {
  if (!/^[a-zA-Z0-9_-]+$/.test(repository.id) || path.posix.isAbsolute(repository.relativePath)
    || repository.relativePath.split("/").some(part => !part || part === "." || part === "..")
    || /[\\\u0000-\u001f]/u.test(repository.relativePath)) throw new Error("remote_workspace_repository_path_invalid");
  return repository.readOnly
    ? path.posix.join(path.posix.dirname(remoteRoot), ".paperclip-referenced", path.posix.basename(remoteRoot), repository.id)
    : path.posix.join(remoteRoot, repository.relativePath);
}

/**
 * `stagedClone` is a finished clone of this repository that the caller made itself: it is moved into place
 * instead of cloning, only where nothing is there yet, and gets the same checks. A missing one is an error,
 * never a reason to clone again. `beforeClone` runs after the login is resolved and right before the clone.
 */
export async function prepareRemoteRepository(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; repoUrl: string; ref: string | null;
  pinnedCommit?: string; restoreBranch?: string | null; verifyOnly?: boolean; savedArchive?: boolean; resolveGitAuth: GitRemoteAuthProvider;
  /** Fork: the branch to stand on when the remote has it. */
  pushedBranch?: string;
  stagedClone?: string; beforeClone?: () => Promise<void>;
}) {
  const script = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),cp=require('node:child_process');const {promisify}=require('node:util');const exec=promisify(cp.execFile);
  ${DISK_FULL_CHECK}${CAPTURE_FAILURE_CHECK}${SETUP_FAILURE_CHECK}let stage='validate';
  (async()=>{const [root,raw]=process.argv.slice(1),input=JSON.parse(raw);const noConfig={GIT_TERMINAL_PROMPT:'0',GIT_CONFIG_NOSYSTEM:'1',GIT_CONFIG_GLOBAL:'/dev/null',GIT_CONFIG_SYSTEM:'/dev/null',GIT_CONFIG_COUNT:'0',GIT_CONFIG_PARAMETERS:'',GIT_TEMPLATE_DIR:'',GIT_ASKPASS:'',SSH_ASKPASS:''};
  const env={...process.env,...noConfig};for(const key of Object.keys(env))if(/^GIT_CONFIG_(KEY|VALUE)_\d+$/.test(key))delete env[key];
  const cloneEnv={...env};for(const key of input.authEnvKeys)if(/^GIT_CONFIG_(COUNT|(KEY|VALUE)_\d+)$/.test(key)&&process.env[key]!==undefined)cloneEnv[key]=process.env[key];
  const localEnv={...env};for(const key of input.authEnvKeys)delete localEnv[key];Object.assign(localEnv,noConfig);const opts={env:localEnv};
  stage='create_parent';let parent='/';for(const part of path.dirname(root).split('/').filter(Boolean)){parent=path.join(parent,part);
   await fs.mkdir(parent,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});const entry=await fs.lstat(parent);
   if(!entry.isDirectory()||entry.isSymbolicLink()||await fs.realpath(parent)!==parent)throw Error('unsafe_repository_parent');}
  stage='inspect';const existing=await fs.lstat(root).catch(e=>{if(e.code==='ENOENT')return null;throw e});
  if(existing){if(input.stagedClone)throw Error('repository_place_taken');
   if(!existing.isDirectory()||existing.isSymbolicLink())throw Error('unsafe_repository')}
  else if(input.stagedClone){stage='publish';const staged=await fs.lstat(input.stagedClone);
   if(!staged.isDirectory()||staged.isSymbolicLink()||await fs.realpath(input.stagedClone)!==input.stagedClone)throw Error('unsafe_repository');
   await fs.rename(input.stagedClone,root);}
  else{if(input.verifyOnly||input.savedArchive)throw Error('repository_missing');if(input.probeOnly){process.stdout.write(JSON.stringify({cloneRequired:true}));return;}
   stage='stage';const staged=await fs.mkdtemp(root+'.preparing-');try{
    stage='clone';await exec('git',['-c','core.hooksPath=/dev/null','-c','init.templateDir=',...input.authArgs,'clone','--no-hardlinks',...(input.blobless?['--filter=blob:none']:[]),...(input.ref?['--no-checkout']:[]),'--',input.repoUrl,staged],{env:cloneEnv});
    const git=async args=>exec('git',['-c','core.hooksPath=/dev/null',...input.authArgs,'-C',staged,...args],{env:cloneEnv});
    stage='checkout_ref';
    ${checkoutConfiguredRefScript}
    if(input.restoreBranch){
      if(!input.pinnedCommit||input.ref!==input.pinnedCommit)throw Error('missing_branch_pin');
      await git(['check-ref-format','--branch',input.restoreBranch]);
      await git(['checkout','-B',input.restoreBranch,input.pinnedCommit]);
    }
    ${checkoutPushedBranchScript}
    stage='publish';await fs.rename(staged,root);
   }finally{await fs.rm(staged,{recursive:true,force:true});}}
  const git=async args=>(await exec('git',['-c','core.hooksPath=/dev/null','-C',root,...args],opts)).stdout.trim();
  stage='verify_origin';if(await fs.realpath(root)!==root)throw Error('unsafe_repository');
  const hasOrigin=(await git(['remote'])).split('\n').includes('origin');
  const origin=hasOrigin?await git(['remote','get-url','origin']):null;
  if(origin!==input.repoUrl&&!(input.savedArchive&&origin===null))throw Error('repository_origin_changed');
  stage='verify_commit';const head=await git(['rev-parse','HEAD']);if(input.pinnedCommit)await git(['cat-file','-e',input.pinnedCommit+'^{commit}']);
  const branch=await git(['symbolic-ref','--short','-q','HEAD']).catch(()=>null);process.stdout.write(JSON.stringify({cwd:root,pinnedCommit:input.pinnedCommit||head,branchName:branch}));
  })().catch(error=>{process.stderr.write(setupFailure('remote_workspace_repository_failed',stage,error));process.exitCode=1});`;
  const payload = { ...input, target: undefined, resolveGitAuth: undefined, beforeClone: undefined };
  const prior = JSON.parse(await command(input.target, "repository", ["-e", script, input.remoteCwd,
    JSON.stringify({ ...payload, authArgs: [], authEnvKeys: [], probeOnly: true })])) as {
      cwd?: string; pinnedCommit?: string; branchName?: string | null; cloneRequired?: boolean;
    };
  if (prior.cloneRequired !== true) {
    if (prior.cwd !== input.remoteCwd || !/^[a-f0-9]{40,64}$/.test(prior.pinnedCommit ?? "")) throw new Error("remote_workspace_repository_receipt_invalid");
    return { cwd: prior.cwd, pinnedCommit: prior.pinnedCommit!, branchName: prior.branchName ?? null };
  }
  const auth = await input.resolveGitAuth(input.repoUrl);
  await input.beforeClone?.();
  const output = await command(input.target, "repository", ["-e", script, input.remoteCwd,
    JSON.stringify({ ...payload, blobless: bloblessCloneSource(input.repoUrl),
      authArgs: auth?.configArgs ?? [], authEnvKeys: Object.keys(auth?.env ?? {}) })], auth?.env);
  const value = JSON.parse(output) as { cwd: string; pinnedCommit: string; branchName: string | null };
  if (value.cwd !== input.remoteCwd || !/^[a-f0-9]{40,64}$/.test(value.pinnedCommit)) throw new Error("remote_workspace_repository_receipt_invalid");
  return value;
}

/** Removes one attempt's own staging folder, named by its exact path. A command that timed out may still write there. */
export async function removeRemoteRepositoryStaging(target: RemoteWorkspaceTarget, stagingRoot: string) {
  const script = String.raw`const fs=require('node:fs/promises');(async()=>{const root=process.argv[1];
   const entry=await fs.lstat(root).catch(e=>{if(e.code==='ENOENT')return null;throw e});if(!entry)return;
   if(!entry.isDirectory()||entry.isSymbolicLink()||await fs.realpath(root)!==root)throw Error('unsafe');
   await fs.rm(root,{recursive:true,force:true});
  })().catch(()=>{process.stderr.write('remote_workspace_repository_staging_cleanup_failed');process.exitCode=1});`;
  await command(target, "cleanup", ["-e", script, stagingRoot], undefined, 30_000);
}

/** Stage only. The writer may change the tree; the actual boundary always reinstalls and verifies it. */
export async function stageInitialWorkspaceCapture(target: RemoteWorkspaceTarget, remoteCwd: string, operationId: string) {
  const { treeBytes } = await installArchiveHelper(target, remoteCwd, operationId, { measureTree: true });
  return treeBytes;
}

// The helper travels in the command itself, and many providers send a command as one shell string. Linux takes at
// most 131,071 bytes there, and the built helper alone would pass that as base64: the build keeps its comments, which
// the test loader drops. So the helper is sent as a small program that unpacks itself and then runs as it is.
let archiveHelperProgram: string | undefined;
const packedArchiveHelper = () => archiveHelperProgram ??= Buffer.from(packedNodeProgram(remoteWorkspaceArchiveScript())).toString("base64");
async function installArchiveHelper(target: RemoteWorkspaceTarget, remoteCwd: string, operationId: string,
  options: { measureTree?: boolean } = {}) {
  if (!/^[a-f0-9-]{36}$/.test(operationId)) throw new Error("remote_workspace_operation_identity_invalid");
  const directory = path.posix.join(remoteCwd, ".paperclip-runtime", "workspace-snapshots", operationId);
  const helper = path.posix.join(directory, "archive.cjs");
  const install = String.raw`const fs=require('node:fs/promises'),path=require('node:path');${DISK_FULL_CHECK}${CAPTURE_FAILURE_CHECK}${TREE_SIZE_SCRIPT}(async()=>{
   const [root,dir,file,body,limitText]=process.argv.slice(1);let p='/';
   for(const s of root.split('/').filter(Boolean)){p=path.join(p,s);await fs.mkdir(p,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});const st=await fs.lstat(p);if(st.isSymbolicLink()||!st.isDirectory())throw Error('unsafe');}
   for(const s of path.relative(root,dir).split('/')){p=path.join(p,s);await fs.mkdir(p,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});const st=await fs.lstat(p);if(st.isSymbolicLink()||!st.isDirectory())throw Error('unsafe');}
   const existing=await fs.lstat(file).catch(e=>{if(e.code==='ENOENT')return null;throw e});if(existing&&(!existing.isFile()||existing.isSymbolicLink()))throw Error('unsafe');
   const temp=file+'.'+require('node:crypto').randomUUID()+'.tmp';
   // A failed write can leave partial bytes. Remove only the temporary file this run created.
   try{await fs.writeFile(temp,Buffer.from(body,'base64'),{mode:0o600,flag:'wx'});await fs.rename(temp,file);}
   catch(e){if(e?.code!=='EEXIST')await fs.rm(temp,{force:true}).catch(()=>{});throw e;}
   if(limitText){const treeSize=await treeBytes(root,Number(limitText),${TREE_SIZE_BOUND_MS});
    await new Promise(done=>process.stdout.write(JSON.stringify({treeBytes:treeSize}),done));process.exit(0);}
  })().catch(error=>{const detail=failureDetail(error),message=diskFull(error)?${JSON.stringify(REMOTE_WORKSPACE_SANDBOX_DISK_FULL)}
   :captureFailure(error)??'remote_workspace_capture_failed: stage=helper'+(detail?' '+detail:'');process.stderr.write(message);process.exitCode=1});`;
  const installed = await command(target, "archive_helper", ["-e", install, remoteCwd, directory, helper, packedArchiveHelper(),
    ...(options.measureTree ? [String(remoteWorkspaceTreeSizeLimit())] : [])]);
  let treeBytes: number | null = null;
  if (options.measureTree) {
    try {
      const value = (JSON.parse(installed) as { treeBytes?: unknown }).treeBytes;
      treeBytes = typeof value === "number" && Number.isSafeInteger(value) && value >= 0 ? value : null;
    } catch { treeBytes = null; }
    if (treeBytes === null) logger.warn({ cause: "remote_workspace_tree_size_unknown" }, "Workspace capture takes the archive ceiling");
  }
  return { directory, helper, archive: path.posix.join(directory, "workspace.pcws"), receipt: path.posix.join(directory, "receipt.json"), treeBytes };
}

/** Only immutable operation staging is removed; working files are never a target. */
export async function cleanupRemoteWorkspaceArchive(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; operationId: string;
}) {
  if (!/^[a-f0-9-]{36}$/.test(input.operationId)) throw new Error("remote_workspace_operation_identity_invalid");
  const script = String.raw`const fs=require('node:fs/promises'),path=require('node:path');(async()=>{
   const [root,id]=process.argv.slice(1);if(!path.isAbsolute(root)||!/^[a-f0-9-]{36}$/.test(id))throw Error('invalid');
   const dir=path.join(root,'.paperclip-runtime','workspace-snapshots',id);let current='/';
   for(const part of dir.split('/').filter(Boolean)){current=path.join(current,part);
    const entry=await fs.lstat(current).catch(e=>{if(e.code==='ENOENT')return null;throw e});if(!entry)return;
    if(!entry.isDirectory()||entry.isSymbolicLink())throw Error('unsafe');}
   await fs.rm(dir,{recursive:true,force:true});
  })().catch(()=>{process.stderr.write('remote_workspace_export_cleanup_failed');process.exitCode=1});`;
  await command(input.target, "cleanup", ["-e", script, input.remoteCwd, input.operationId], undefined, 10_000);
}

/**
 * Wall-clock milliseconds for each save phase, filled in as each phase ends so a
 * failed save still reports the phases it finished. It holds only durations and
 * archive counts, never paths or provider text.
 */
export type RemoteWorkspaceSavePhaseTiming = {
  /** Archive helper install plus in-sandbox capture. */
  captureMs?: number;
  /** Provider download of the captured archive. */
  transferMs?: number;
  /** The tree's metadata matched the last full capture, so its receipt was reused without reading the files. */
  unchangedTree?: boolean;
  /** Git repositories in the capture, and how many of their histories and packs had to be checked, not known from the parent save. */
  gitCheckRuns?: WorkspaceGitCheckRuns;
  /** A refused capture waited this long for a resumed sandbox's restored disk; restoreRetried says whether it then ran once more. */
  restoreWaitMs?: number; restoreRetried?: boolean;
  byteSize?: number;
  entries?: number;
};

const elapsedSince = (started: number) => Math.max(0, Math.round(performance.now() - started));

export type CapturedWorkspaceReceipt = { manifestDigest: string; sha256: string; byteSize: number; entries: number };

// Ours: transient read-only fallback failures of a save whose own capture met a full sandbox disk.
const readOnlyFallbackAfterDiskFull = new WeakSet<Error>();

/**
 * Ours: the save met a full sandbox disk, even when the error it ends with is the read-only fallback's
 * transient transport failure (which keeps the bounded retry). Finalization uses it to name the full disk.
 */
export function remoteWorkspaceSaveMetFullDisk(error: unknown): boolean {
  for (let current = error, depth = 0; current instanceof Error && depth < 6; current = current.cause, depth += 1) {
    if (readOnlyFallbackAfterDiskFull.has(current) || current.message === REMOTE_WORKSPACE_SANDBOX_DISK_FULL) return true;
  }
  return false;
}

export async function captureRemoteWorkspaceArchive(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; operationId: string; timing?: RemoteWorkspaceSavePhaseTiming;
  /** What the parent save's capture checked in its Git repositories (savedWorkspaceGitCheck). Without it everything is checked. */
  checkedGit?: WorkspaceGitCheck | null;
  /**
   * Called with the sandbox's immutable capture receipt before the archive is downloaded. When it
   * returns true the caller has proven these exact bytes are already saved, so only the archive's
   * manifest is fetched (`archiveBodySkipped`); the returned archive then holds no file bodies.
   */
  reusesSavedArchive?: (receipt: CapturedWorkspaceReceipt) => Promise<boolean>;
  /**
   * Only new captures in the sandbox may compress. A retry keeps its existing archive;
   * the server's read-only fallback always writes v1.
   */
  compressFiles?: boolean;
  /**
   * Have the sandbox make a delta of the archive it has captured, against `base`. The folder is read once for both. The delta
   * is what comes back, and `whole` gets the whole archive if the delta is refused; with `beside` it is the other way round.
   * When the sandbox makes none, the whole archive comes back alone, and `noDelta` says why, if it tried. Without a base it only keeps the
   * list of this save, `saveId`. All of it takes the sandbox `limitMs` at most.
   */
  delta?: { saveId: string; base: { snapshotId: string; manifestDigest: string } | null; beside: boolean; limitMs: number };
}) {
  try { return await captureSandboxWorkspaceArchive(input); }
  catch (error) {
    if (!(error instanceof Error) || error.message !== REMOTE_WORKSPACE_SANDBOX_DISK_FULL) throw error;
    // Disk exhaustion cannot be repaired by writing another archive to the
    // same sandbox. Transfer a verified standalone source without writing to
    // it, then normalize and seal it on the controller. Failed verification
    // retains the original disk-full failure and never permits source cleanup.
    try { return { ...(await captureReadOnlyWorkspaceArchive(input)), usedReadOnlyFallback: true as const }; }
    catch (cause) {
      // The read-only copy writes nothing to the sandbox. When only its
      // connection dropped or timed out, a later copy-back can succeed, so
      // finalization keeps its bounded retry. Any other fallback failure keeps
      // the disk-full code, which finalization does not retry.
      // Ours: the error stays the transient one, so the retry policy is unchanged; it is remembered as met
      // after a full disk (remoteWorkspaceSaveMetFullDisk).
      if (isTransientReadOnlyCaptureFailure(cause)) { readOnlyFallbackAfterDiskFull.add(cause as Error); throw cause; }
      throw new Error(error.message, { cause });
    }
  }
}

type SaveCapture = Parameters<typeof captureRemoteWorkspaceArchive>[0];
/** How long the end of a turn can wait for the sandbox to make a delta, the count of Git's objects included. Past it the save is whole. */
export const DELTA_LIMIT_MS = 30_000;
/** What the sandbox spent on a delta, in milliseconds, and why there is none if it failed. */
type DeltaWork = { deltaMs?: number; noDelta?: "too_slow" | "sandbox" };
/** A smaller folder is saved whole, and so is one that is larger than a server puts together. */
export const DELTA_OVER_BYTES = 1_000_000;

const TRANSIENT_READONLY_CAPTURE_FAILURE =
  /^remote_workspace_readonly_capture_failed: stage=[a-z]+ reason=(?:operation_failed|timed_out) transport=(?:transport_closed|transport_timeout|provider_unavailable|provider_rate_limited|sandbox_state_transition)(?: |$)/;
const READONLY_CAPTURE_TIMEOUT_FAILURE =
  /^remote_workspace_readonly_capture_failed: stage=[a-z]+ reason=(?:operation_failed|timed_out) transport=transport_timeout(?: |$)/;
export function isTransientReadOnlyCaptureFailure(error: unknown) {
  return error instanceof Error && TRANSIENT_READONLY_CAPTURE_FAILURE.test(error.message);
}
export function isReadOnlyCaptureTimeout(error: unknown) {
  return error instanceof Error && READONLY_CAPTURE_TIMEOUT_FAILURE.test(error.message);
}

function readonlyCaptureStageTimeoutMs(inventory: { byteSize: number; entries: number }) {
  const bySize = sandboxSyncTimeoutMsForBytes(Math.max(0, inventory.byteSize));
  const byEntries = 60_000 + Math.ceil(Math.max(0, inventory.entries) / 250) * 1_000;
  return Math.min(
    MAX_SANDBOX_SYNC_TIMEOUT_MS,
    Math.max(WORKSPACE_COMMAND_TIMEOUT_MS, bySize, byEntries),
  );
}

function isReadOnlyCaptureStageTimeoutError(error: unknown): boolean {
  if (error instanceof RemoteWorkspaceOperationTimeoutError) return true;
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    if (cause instanceof Error && cause.name === "TimeoutError") return true;
  }
  return false;
}

const READONLY_VERIFY_MAX_ATTEMPTS = 3;

/** Captures a sandbox directory without writing to the sandbox. The copy is
 * verified against an inventory taken before and after the transfer. */
export async function captureReadOnlyWorkspaceArchive(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; operationId: string;
}) {
  if (!/^[a-f0-9-]{36}$/.test(input.operationId)) throw new Error("remote_workspace_operation_identity_invalid");
  const inspect = async (timeoutMs = WORKSPACE_COMMAND_TIMEOUT_MS) => {
    const value = JSON.parse(await command(input.target, "capture", ["-e", readonlyWorkspaceInventoryScript(), input.remoteCwd], undefined, timeoutMs)) as Awaited<ReturnType<typeof readWorkspaceInventory>>;
    if (!/^[a-f0-9]{64}$/.test(value.sha256) || !Number.isSafeInteger(value.byteSize) || value.byteSize < 0
      || !Number.isSafeInteger(value.entries) || value.entries < 0 || !Array.isArray(value.exclude)
      || value.exclude.length > 4096 || !value.exclude.every(item => typeof item === "string" && item.length > 0
        && !/[\\\u0000-\u001f\u007f]/u.test(item) && !path.posix.isAbsolute(item)
        && item.split("/").every(part => part !== "" && part !== "." && part !== ".."))
      || !value.exclude.includes(".paperclip-runtime")) throw new Error("remote_workspace_readonly_capture_unsafe");
    return value;
  };
  let root: string | undefined;
  let stage: "inspect" | "transfer" | "verify" | "archive" = "inspect";
  try {
    const before = await inspect();
    const stageTimeoutMs = readonlyCaptureStageTimeoutMs(before);
    const inspectForVerify = async () => {
      for (let attempt = 1; ; attempt++) {
        try {
          return await inspect(stageTimeoutMs);
        } catch (error) {
          const retryableTimeout = isReadOnlyCaptureStageTimeoutError(error)
            || sandboxProviderFailureLabel(error).label === "transport_timeout";
          if (!retryableTimeout || attempt >= READONLY_VERIFY_MAX_ATTEMPTS) throw error;
        }
      }
    };
    root = await mkdtemp(path.join(os.tmpdir(), "paperclip-workspace-readonly-"));
    root = await realpath(root);
    const copy = path.join(root, "source"), archivePath = path.join(root, "workspace.pcws");
    stage = "transfer";
    await transferArchive(input.target, "syncOut", [{ operationId: input.operationId,
      files: [{ kind: "directory", sourcePath: input.remoteCwd, targetPath: copy,
        followSymlinks: false, preserveSourceEntries: true, exclude: before.exclude }] }], Math.max(1, before.byteSize));
    stage = "verify";
    const copyVerificationSignal = AbortSignal.timeout(stageTimeoutMs);
    const received = await readWorkspaceInventory(copy, true, copyVerificationSignal);
    const same = (observed: typeof before) => observed.sha256 === before.sha256
      && observed.byteSize === before.byteSize && observed.entries === before.entries;
    if (!same(received) || !same(await inspectForVerify())) throw new Error("remote_workspace_readonly_capture_changed");
    stage = "archive";
    const captureSignal = AbortSignal.timeout(stageTimeoutMs);
    const receipt = await captureRemoteWorkspaceDirectory({ cwd: copy, archivePath, exclude: before.exclude, signal: captureSignal });
    captureSignal.throwIfAborted();
    stage = "verify";
    if (!same(await inspectForVerify())) throw new Error("remote_workspace_readonly_capture_changed");
    // Only the sealed portable archive remains a candidate for durable upload.
    await removeTaskDirectoryTree(copy);
    const savedRoot = root;
    return { ...receipt, archivePath, cleanup: () => removeTaskDirectoryTree(savedRoot) };
  } catch (error) {
    if (root) await removeTaskDirectoryTree(root);
    const message = error instanceof Error ? error.message : "";
    const { label, code } = sandboxProviderFailureLabel(error);
    const timedOut = isReadOnlyCaptureStageTimeoutError(error)
      || (stage !== "transfer" && label === "transport_timeout");
    const reason = message === "remote_workspace_readonly_capture_unsafe" ? "unsafe_source"
      : message === "remote_workspace_readonly_capture_changed" ? "source_changed"
        : message === "remote_workspace_readonly_capture_budget" ? "budget_exceeded"
          : message === REMOTE_WORKSPACE_SANDBOX_DISK_FULL ? "disk_full"
            : /^remote_workspace_readonly_capture_(git_storage_limit|git_storage_guard_unavailable)$/.exec(message)?.[1]
              ?? /^remote_workspace_(?:readonly_capture|archive)_(fs_e[a-z0-9]{2,15})$/.exec(message)?.[1]
              ?? (timedOut ? "timed_out" : "operation_failed");
    throw new Error(`remote_workspace_readonly_capture_failed: stage=${stage} reason=${reason} transport=${label}${code ? ` code=${code}` : ""}`);
  }
}

async function captureSandboxWorkspaceArchive(given: SaveCapture) {
  // Nothing in the sandbox begins on a delta that has no time left. What is captured then is what a server without the setting captures.
  const late = given.delta !== undefined && given.delta.limitMs <= 0, input = late ? { ...given, delta: undefined } : given;
  const timing = input.timing ?? {};
  const captureStarted = performance.now();
  // A tree whose metadata still matches the last full capture's record reuses that capture's receipt
  // without reading its files, but only when the caller proves those bytes are the saved parent.
  if (input.reusesSavedArchive) {
    // The manifest is fetched and verified first: the caller's reuse decision is asked for last, only for a
    // receipt this call then returns, so a failed transfer never leaves a decision for a different archive.
    const recorded = await readUnchangedWorkspaceCapture(input.target, input.remoteCwd).catch(() => null);
    const manifest = recorded ? await downloadVerifiedManifest(input.target, input.operationId, recorded.manifestPath,
      recorded.manifestBytes, recorded.receipt.manifestDigest).catch(() => null) : null;
    if (recorded && manifest) {
      if (await input.reusesSavedArchive(recorded.receipt)) {
        timing.captureMs = elapsedSince(captureStarted); timing.byteSize = recorded.receipt.byteSize;
        timing.entries = recorded.receipt.entries; timing.unchangedTree = true;
        return { ...recorded.receipt, ...manifest, archiveBodySkipped: true as const, usedReadOnlyFallback: false as const,
          ...(recorded.availableBytes !== undefined ? { sandboxAvailableBytes: recorded.availableBytes } : {}) };
      }
      await manifest.cleanup();
    }
  }
  const staged = await installArchiveHelper(input.target, input.remoteCwd, input.operationId, { measureTree: true });
  // Publish the archive and receipt as one immutable directory. Concurrent
  // invocations own separate attempts; no invocation unlinks another's archive.
  const capture = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),cp=require('node:child_process');const {promisify}=require('node:util');${DISK_FULL_CHECK}${CAPTURE_FAILURE_CHECK}${CAPTURE_FINGERPRINT}${ROOT_MOUNT}(async()=>{
   const [helper,root,directory,budget${input.delta ? ",delta" : ""}]=process.argv.slice(1),canonical=path.join(directory,'captured');
   const readPair=async(dir,layout,required)=>{
    const st=await fs.lstat(dir).catch(e=>{if(e.code==='ENOENT')return null;throw e});if(!st)return null;
    if(!st.isDirectory()||st.isSymbolicLink()||await fs.realpath(dir)!==dir)throw Error('unsafe_capture');
    const receipt=path.join(dir,'receipt.json'),archive=path.join(dir,'workspace.pcws');
    const receiptStat=await fs.lstat(receipt).catch(e=>{if(!required&&e.code==='ENOENT')return null;throw e});if(!receiptStat)return null;
    const archiveStat=await fs.lstat(archive);
    if(!receiptStat.isFile()||receiptStat.isSymbolicLink()||receiptStat.nlink!==1||receiptStat.size>16384
     ||!archiveStat.isFile()||archiveStat.isSymbolicLink()||archiveStat.nlink!==1)throw Error('unsafe_capture');
    const result=JSON.parse(await fs.readFile(receipt,'utf8'));if(archiveStat.size!==result.byteSize)throw Error('invalid_capture');
    return {...result,layout};
   };
   let result=await readPair(canonical,'captured',true)??await readPair(directory,'legacy',false),attempt;
   try{if(!result){
    attempt=await fs.mkdtemp(path.join(directory,'capture-'));
    const archive=path.join(attempt,'workspace.pcws'),receipt=path.join(attempt,'receipt.json');
    const before=await treeFingerprint(root,${CAPTURE_FINGERPRINT_BOUND_MS}).catch(()=>null),mounted=await rootMount(root).catch(()=>null);
    const captured=await promisify(cp.execFile)(process.execPath,[helper,'capture',root,archive,...process.argv.slice(${input.delta ? 6 : 5})],{maxBuffer:1048576,env:{...process.env,PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS:budget??''${input.delta?.base ? ",PAPERCLIP_WORKSPACE_GIT_COUNTS:path.join(attempt,'git.json'),PAPERCLIP_WORKSPACE_GIT_COUNTS_MS:String(JSON.parse(delta).limitMs)" : ""}}}).catch(error=>{
     // A refusal on a lazy FUSE restore layer: the caller waits for the real disk and captures once more.
     if(onFuse(mounted)&&/^remote_workspace_archive_changed: check=file_(?:open|read) /.test(String(error?.stderr??'').trim()))throw Error(${JSON.stringify(REMOTE_WORKSPACE_RESTORE_PENDING)});
     throw error;});
    await fs.writeFile(receipt,JSON.stringify(JSON.parse(captured.stdout)),{mode:0o600,flag:'wx'});
    await readPair(attempt,'captured',true);
    try{await fs.rename(attempt,canonical);attempt=undefined}catch(e){if(!['EEXIST','ENOTEMPTY'].includes(e.code))throw e;}
    result=await readPair(canonical,'captured',true);if(!result)throw Error('capture_missing');
    // Keep this receipt for a later save of the same, unchanged tree. Failing to keep it costs nothing.
    if(before?.settled){const after=await treeFingerprint(root,${CAPTURE_FINGERPRINT_BOUND_MS}).catch(()=>null);
     if(after?.whole===before.whole&&!await mappedForWriting(root).catch(()=>true))await writeCaptureCache(root,before,result,path.join(canonical,'workspace.pcws')).catch(()=>{});}
   }
   const stfs=typeof fs.statfs==='function'?await fs.statfs(root).catch(()=>null):null;
   const availableBytes=stfs&&Number.isFinite(stfs.bavail)&&Number.isFinite(stfs.bsize)?Math.floor(stfs.bavail*stfs.bsize):undefined;
${!input.delta ? "" : String.raw`   // The whole archive is finished and stays as it is, whatever happens here.
   const {limitMs,...wanted}=JSON.parse(delta),from=result.layout==='captured'?canonical:directory,countsPath=path.join(from,'git.json'),began=Date.now();
   const counted=await fs.readFile(countsPath,'utf8').then(JSON.parse).catch(()=>null),spent=()=>(counted?.ms??0)+Date.now()-began;
   try{const name='delta-'+require('node:crypto').randomUUID()+'.pcws',left=limitMs-spent();if(left<=0)throw Object.assign(Error(),{killed:true});
    const {stdout}=await promisify(cp.execFile)(process.execPath,[helper,'delta',path.join(from,'workspace.pcws'),path.join(directory,name),result.manifestDigest,
     JSON.stringify({...wanted,countsPath})],{maxBuffer:1048576,timeout:left,killSignal:'SIGKILL'});
    const {sha256,byteSize}=JSON.parse(stdout);result.delta=byteSize?{name,sha256,byteSize,ms:spent()}:{ms:spent()};
   }catch(e){result.delta={failed:e?.killed?'too_slow':String(e?.stderr??'').trim()||failureDetail(e)||'unknown',ms:spent()};}
`}   process.stdout.write(JSON.stringify(Number.isSafeInteger(availableBytes)&&availableBytes>=0?{...result,availableBytes}:result));}finally{if(attempt)await fs.rm(attempt,{recursive:true,force:true});}
  })().catch(error=>{
   const gitOperation='remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation before saving the workspace';
   process.stderr.write(typeof error?.stderr==='string'&&error.stderr.trim()===gitOperation?gitOperation
    :diskFull(error)?${JSON.stringify(REMOTE_WORKSPACE_SANDBOX_DISK_FULL)}
    :captureFailure({message:typeof error?.stderr==='string'?error.stderr.trim():null})??captureFailure(error)??(()=>{
     // The archive child reports its own bounded detail; this process adds the child's exit.
     const helper=typeof error?.cmd==='string',own=failureDetail(error);
     const child=helper&&typeof error.stderr==='string'?/^remote_workspace_archive_failed: ([A-Za-z0-9_= ]{1,512})$/.exec(error.stderr.trim())?.[1]:undefined;
     return 'remote_workspace_capture_failed: stage='+(helper?'archive':'publish')+(child?' '+child:'')
      +(own?' '+(helper?own.split(' ').map(field=>'helper_'+field).join(' '):own):'');
    })());process.exitCode=1;
  });`;
  // The capture walks, hashes and verifies the whole tree, Git history included: its budget follows the tree.
  const captureTimeoutMs = remoteWorkspaceArchiveTimeoutMs(staged.treeBytes);
  // The helper reads the size bounds for compression and then the parent save's Git record by their place. "0" bounds compress nothing.
  const args = ["-e", capture, staged.helper, input.remoteCwd, staged.directory, String(captureTimeoutMs)];
  if (input.delta) args.push(JSON.stringify({ saveId: input.delta.saveId, base: input.delta.base,
    listPath: path.posix.join(input.remoteCwd, ".paperclip-runtime", "workspace-save-base", "list.json"),
    overBytes: DELTA_OVER_BYTES, upToBytes: COMPRESSED_WORKSPACE_ARCHIVE_MAX_EXPANDED_BYTES, limitMs: input.delta.limitMs }));
  if (input.compressFiles) args.push(String(COMPRESSED_WORKSPACE_ARCHIVE_MAX_EXPANDED_BYTES), String(COMPRESSED_WORKSPACE_ARCHIVE_MIN_EXPANDED_BYTES));
  else if (input.checkedGit) args.push("0", "0");
  if (input.checkedGit) args.push(JSON.stringify({ states: input.checkedGit.states, packs: input.checkedGit.packs }));
  const runCapture = () => command(input.target, "capture", args, undefined, captureTimeoutMs + (input.delta?.limitMs ?? 0));
  let output: string;
  try { output = await runCapture(); }
  catch (error) {
    if (!(error instanceof Error) || error.message !== REMOTE_WORKSPACE_RESTORE_PENDING) throw error;
    // Each step keeps its own limit: the wait polls the sandbox's mount table for up to 120 s, then the capture runs once more.
    const waitStarted = performance.now();
    const waited = JSON.parse(await command(input.target, "capture", ["-e", RESTORE_WAIT_SCRIPT, input.remoteCwd], undefined, 150_000)
      .catch((error: unknown) => { Object.assign(timing, { restoreWaitMs: elapsedSince(waitStarted), restoreRetried: false }); throw error; })) as { waitedMs?: unknown };
    if (Number.isSafeInteger(waited.waitedMs) && (waited.waitedMs as number) >= 0) Object.assign(timing, { restoreWaitMs: waited.waitedMs, restoreRetried: true });
    output = await runCapture().catch((retry: unknown) => {
      throw retry instanceof Error && retry.message === REMOTE_WORKSPACE_RESTORE_PENDING ? new Error(REMOTE_WORKSPACE_SANDBOX_RESTORING) : retry;
    });
  }
  const { layout, availableBytes, delta, gitCheck: reportedGitCheck, gitCheckRuns: reportedGitCheckRuns, ...receipt } = JSON.parse(output) as {
    manifestDigest: string; sha256: string; byteSize: number; entries: number; layout: "legacy" | "captured"; availableBytes?: number;
    gitCheck?: unknown; gitCheckRuns?: unknown;
    delta?: { name?: string; sha256?: string; byteSize?: number; failed?: unknown; ms?: number };
  };
  const gitCheck = readWorkspaceGitCheck(reportedGitCheck), gitCheckRuns = readWorkspaceGitCheckRuns(reportedGitCheckRuns);
  const sandboxAvailableBytes = typeof availableBytes === "number" && Number.isSafeInteger(availableBytes) && availableBytes >= 0
    ? availableBytes : undefined;
  if (!["legacy", "captured"].includes(layout) || !/^[a-f0-9]{64}$/.test(receipt.manifestDigest) || !/^[a-f0-9]{64}$/.test(receipt.sha256)
    || !Number.isSafeInteger(receipt.byteSize) || receipt.byteSize <= 0) throw new Error("remote_workspace_capture_receipt_invalid");
  timing.captureMs = elapsedSince(captureStarted); timing.byteSize = receipt.byteSize;
  if (Number.isSafeInteger(receipt.entries) && receipt.entries >= 0) timing.entries = receipt.entries;
  if (gitCheckRuns) timing.gitCheckRuns = gitCheckRuns;
  const sandboxArchive = layout === "captured" ? path.posix.join(staged.directory, "captured", "workspace.pcws") : staged.archive;
  // These exact bytes are already saved: publication needs only the manifest, which the
  // receipt's digest proves. If the manifest cannot be fetched, download the archive as usual.
  if (input.reusesSavedArchive && await input.reusesSavedArchive(receipt)) {
    const manifest = await transferCapturedManifest(input.target, input.operationId, staged.directory, sandboxArchive,
      receipt.manifestDigest).catch(() => null);
    if (manifest) return { ...receipt, ...manifest, ...(gitCheck ? { gitCheck } : {}), archiveBodySkipped: true as const, usedReadOnlyFallback: false as const,
      ...(sandboxAvailableBytes !== undefined ? { sandboxAvailableBytes } : {}) };
  }
  const whole = () => fetchCapturedArchive(input, sandboxArchive, receipt, gitCheck, sandboxAvailableBytes);
  if (delta?.failed !== undefined) logger.warn({ operationId: input.operationId, cause: /^[\w= ]{1,300}$/.test(String(delta.failed)) ? delta.failed : "unknown" },
    "The sandbox made no delta of a workspace save, so there is only the whole one");
  const work: DeltaWork = { ...(Number.isSafeInteger(delta?.ms) && delta!.ms! >= 0 ? { deltaMs: delta!.ms } : {}),
    ...(late ? { noDelta: "too_slow" } : delta?.failed === undefined ? {} : { noDelta: delta.failed === "too_slow" ? "too_slow" : "sandbox" }) };
  if (!input.delta?.base || !delta?.name || !/^delta-[a-f0-9-]{36}\.pcws$/.test(delta.name) || !delta.sha256 || !/^[a-f0-9]{64}$/.test(delta.sha256)
    || !Number.isSafeInteger(delta.byteSize) || delta.byteSize! <= 0) return { ...await whole(), ...work };
  const { name, sha256, byteSize } = delta as { name: string; sha256: string; byteSize: number };
  const small = (signal?: AbortSignal) => fetchCapturedArchive({ ...input, timing: input.delta!.beside ? {} : timing }, path.posix.join(staged.directory, name),
    { ...receipt, sha256, byteSize }, gitCheck, sandboxAvailableBytes, signal);
  return input.delta.beside ? { ...await whole(), ...work, beside: small } : { ...await small(), ...work, whole };
}

async function fetchCapturedArchive(input: SaveCapture, sandboxArchive: string, receipt: CapturedWorkspaceReceipt, gitCheck: WorkspaceGitCheck | null,
  sandboxAvailableBytes: number | undefined, signal?: AbortSignal) {
  signal?.throwIfAborted();
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-workspace-upload-"));
  const archivePath = path.join(root, "workspace.pcws");
  let transfer: Promise<unknown> | undefined;
  try {
    const transferStarted = performance.now();
    transfer = transferArchive(input.target, "syncOut", [{ operationId: input.operationId,
      files: [{ kind: "file", sourcePath: sandboxArchive, targetPath: archivePath }],
    }], receipt.byteSize);
    await untilAborted(transfer, signal);
    if (input.timing) Object.assign(input.timing, { transferMs: (input.timing.transferMs ?? 0) + elapsedSince(transferStarted), byteSize: receipt.byteSize });
    const transferred = await lstat(archivePath);
    if (!transferred.isFile() || transferred.size !== receipt.byteSize) throw new Error(REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH);
    return {
      ...receipt,
      ...(gitCheck ? { gitCheck } : {}),
      archivePath,
      cleanup: () => rm(root, { recursive: true, force: true }),
      usedReadOnlyFallback: false as const,
      ...(sandboxAvailableBytes !== undefined ? { sandboxAvailableBytes } : {}),
    };
  } catch (error) {
    await rm(root, { recursive: true, force: true });
    // A provider can't be told to stop a transfer. Nobody waits for it any more, and what it still brings is removed once it's through.
    if (signal?.aborted) void transfer?.catch(() => undefined).then(() => rm(root, { recursive: true, force: true })).catch(() => undefined);
    else if (!(error instanceof Error && error.message === REMOTE_WORKSPACE_CAPTURE_TRANSFER_MISMATCH)) noteProviderRefusal("download", error);
    throw error;
  }
}

/**
 * Copies only the archive's header and manifest out of the sandbox, and checks the manifest's digest.
 * Each immutable capture publishes one manifest copy at a fixed path, so a retried save reuses it.
 */
/**
 * Reads the unchanged-tree record (see CAPTURE_FINGERPRINT) and fingerprints the tree again, without reading any
 * file's contents. It returns the recorded receipt only on an exact match; any doubt is a miss, never a failure.
 */
async function readUnchangedWorkspaceCapture(target: RemoteWorkspaceTarget, remoteCwd: string) {
  const script = String.raw`const fs=require('node:fs/promises'),path=require('node:path');${CAPTURE_FINGERPRINT}(async()=>{
   const [root]=process.argv.slice(1);const miss=()=>process.stdout.write('{"hit":false}');
   const cache=await readCaptureCache(root);if(!cache)return miss();
   const now=await treeFingerprint(root,${CAPTURE_FINGERPRINT_BOUND_MS});if(!now||now.digest!==cache.fingerprint)return miss();
   const stfs=typeof fs.statfs==='function'?await fs.statfs(root).catch(()=>null):null;
   const availableBytes=stfs&&Number.isFinite(stfs.bavail)&&Number.isFinite(stfs.bsize)?Math.floor(stfs.bavail*stfs.bsize):undefined;
   process.stdout.write(JSON.stringify({hit:true,receipt:cache.receipt,manifestBytes:cache.manifestBytes,availableBytes}));
  })().catch(()=>process.stdout.write('{"hit":false}'));`;
  const value = JSON.parse(await command(target, "capture", ["-e", script, remoteCwd], undefined,
    CAPTURE_FINGERPRINT_BOUND_MS + 30_000)) as { hit: boolean; receipt?: CapturedWorkspaceReceipt; manifestBytes?: number; availableBytes?: number };
  const receipt = value.receipt;
  if (value.hit !== true || !receipt || !/^[a-f0-9]{64}$/.test(receipt.manifestDigest) || !/^[a-f0-9]{64}$/.test(receipt.sha256)
    || !Number.isSafeInteger(receipt.byteSize) || receipt.byteSize <= 0 || !Number.isSafeInteger(receipt.entries) || receipt.entries < 0
    || !Number.isSafeInteger(value.manifestBytes)) return null;
  return { receipt: { manifestDigest: receipt.manifestDigest, sha256: receipt.sha256, byteSize: receipt.byteSize, entries: receipt.entries },
    manifestBytes: value.manifestBytes!,
    ...(typeof value.availableBytes === "number" && Number.isSafeInteger(value.availableBytes) && value.availableBytes >= 0
      ? { availableBytes: value.availableBytes } : {}),
    manifestPath: path.posix.join(remoteCwd, ".paperclip-runtime", "workspace-capture-cache", "manifest.pcws") };
}

async function transferCapturedManifest(target: RemoteWorkspaceTarget, operationId: string, directory: string,
  sandboxArchive: string, manifestDigest: string) {
  const manifestPath = path.posix.join(directory, `manifest-${manifestDigest}`, "workspace.pcws");
  const extract = String.raw`const fs=require('node:fs/promises'),path=require('node:path');(async()=>{
   const [archive,file]=process.argv.slice(1),handle=await fs.open(archive,'r');let temp;
   try{const head=Buffer.alloc(10);if((await handle.read(head,0,10,0)).bytesRead!==10||!/^PCWS[12]\n$/.test(head.subarray(0,6).toString()))throw Error('invalid');
    const size=head.readUInt32BE(6);if(size>67108864)throw Error('too_large');
    await fs.mkdir(path.dirname(file),{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});
    const dir=await fs.lstat(path.dirname(file)),existing=await fs.lstat(file).catch(e=>{if(e.code==='ENOENT')return null;throw e});
    if(!dir.isDirectory()||dir.isSymbolicLink())throw Error('unsafe');
    if(!existing?.isFile()||existing.size!==10+size){
     const manifest=Buffer.alloc(size);if((await handle.read(manifest,0,size,10)).bytesRead!==size)throw Error('truncated');
     temp=file+'.'+require('node:crypto').randomUUID()+'.tmp';
     await fs.writeFile(temp,Buffer.concat([head,manifest]),{mode:0o600,flag:'wx'});await fs.rename(temp,file);temp=undefined;}
    process.stdout.write(JSON.stringify({byteSize:10+size}));
   }finally{await handle.close();if(temp)await fs.rm(temp,{force:true}).catch(()=>{});}
  })().catch(()=>{process.stderr.write('remote_workspace_manifest_capture_failed');process.exitCode=1});`;
  const copied = JSON.parse(await command(target, "capture", ["-e", extract, sandboxArchive, manifestPath])) as { byteSize: number };
  return downloadVerifiedManifest(target, operationId, manifestPath, copied.byteSize, manifestDigest);
}

/** Downloads a manifest-only archive and accepts it only if its manifest has the expected digest. */
async function downloadVerifiedManifest(target: RemoteWorkspaceTarget, operationId: string, manifestPath: string,
  byteSize: number, manifestDigest: string) {
  if (!Number.isSafeInteger(byteSize) || byteSize < 10 || byteSize > 10 + 64 * 1024 * 1024) {
    throw new Error("remote_workspace_manifest_capture_invalid");
  }
  const copied = { byteSize };
  const root = await mkdtemp(path.join(os.tmpdir(), "paperclip-workspace-manifest-"));
  const archivePath = path.join(root, "workspace.pcws");
  try {
    await transferArchive(target, "syncOut", [{ operationId, files: [{ kind: "file", sourcePath: manifestPath, targetPath: archivePath }] }],
      copied.byteSize);
    const bytes = await readFile(archivePath);
    if (bytes.length !== copied.byteSize || !workspaceArchiveFormat(bytes) || bytes.readUInt32BE(6) !== bytes.length - 10
      || createHash("sha256").update(bytes.subarray(10)).digest("hex") !== manifestDigest) {
      throw new Error("remote_workspace_manifest_capture_invalid");
    }
    return { archivePath, cleanup: () => rm(root, { recursive: true, force: true }) };
  } catch (error) {
    await rm(root, { recursive: true, force: true });
    throw error;
  }
}

/** A full sandbox disk repeats on every retry of the same restore, so it names a refusal reason. */
function restoreDiskFull(operation: RemoteWorkspaceOperation, stage: "helper" | "upload") {
  return new RemoteWorkspaceOperationError(
    `remote_workspace_operation_failed: operation=${operation}; remote_workspace_restore_failed: stage=${stage} reason=sandbox_disk_full`);
}

/** Provider text only selects this answer; it is never copied. */
function sandboxDiskFull(error: unknown) {
  for (let cause = error, depth = 0; cause && depth < 4; cause = (cause as { cause?: unknown }).cause, depth++) {
    const { code, message } = cause as { code?: unknown; message?: unknown };
    if (code === "ENOSPC" || code === "EDQUOT"
      || (typeof message === "string" && /\bENOSPC\b|\bEDQUOT\b|No space left on device|Disk quota exceeded/i.test(message))) return true;
  }
  return false;
}

export async function restoreRemoteWorkspaceDirectory(input: {
  target: RemoteWorkspaceTarget; remoteCwd: string; archivePath: string; manifestDigest: string; restorationIdentity: string; restorationEpoch?: number; allowEmptyRoot?: boolean;
  allocationFiles?: Array<{ relativePath: string; sha256: string }>;
  /** The server proved this sandbox's root is the workspace's own earlier allocation, fully saved. */
  replaceRetiredRoot?: boolean;
}) {
  if (input.replaceRetiredRoot && input.allowEmptyRoot) throw new Error("remote_workspace_restore_mode_invalid");
  if (input.restorationEpoch !== undefined && (!Number.isSafeInteger(input.restorationEpoch) || input.restorationEpoch < 1))
    throw new Error("remote_workspace_restore_epoch_invalid");
  if (!/^[a-f0-9]{64}$/.test(input.restorationIdentity)) throw new Error("remote_workspace_restore_identity_invalid");
  if (!/^[a-f0-9]{64}$/.test(input.manifestDigest)) throw new Error("remote_workspace_restore_manifest_invalid");
  const id = input.restorationIdentity;
  const operationId = `${id.slice(0, 8)}-${id.slice(8, 12)}-${id.slice(12, 16)}-${id.slice(16, 20)}-${id.slice(20, 32)}`;
  // Stage outside the destination; the restore validator requires an empty target.
  const parent = path.posix.dirname(input.remoteCwd);
  // Publish the restored folder and its identity together. A lost successful
  // reply can then adopt the same files without repeating a destructive restore.
  const restore = String.raw`const fs=require('node:fs/promises'),path=require('node:path'),cp=require('node:child_process'),crypto=require('node:crypto');
  ${DISK_FULL_CHECK}${CAPTURE_FAILURE_CHECK}${SETUP_FAILURE_CHECK}let stage='validate';
  (async()=>{const [helper,archive,root,digest,identity,allowEmpty,rawFiles,replaceRetired,rawEpoch,budget,phase]=process.argv.slice(1),files=JSON.parse(rawFiles);
   // The reclaim phase runs before the upload: it frees what this root's
   // earlier attempts and proven retired files hold, then stops before extraction.
   const reclaimOnly=phase==='reclaim';
   const validEpoch=value=>Number.isSafeInteger(value)&&value>0,restorationEpoch=rawEpoch===undefined||rawEpoch===''?null:Number(rawEpoch);
   if(restorationEpoch!==null&&!validEpoch(restorationEpoch))throw Error('invalid_epoch');
   const completedReceipt=(id,manifestDigest,epoch)=>epoch===null?{identity:id,manifestDigest}
    :{schema:'paperclip.workspace-restored.v1',root,restorationEpoch:epoch,identity:id,manifestDigest};
   if(!/^[a-f0-9]{64}$/.test(identity)||!/^[a-f0-9]{64}$/.test(digest)||!Array.isArray(files)||files.length>8)throw Error('invalid_identity');
   for(const file of files)if(!/^\.paperclip-runtime\/[a-zA-Z0-9_-]+\.json$/.test(file.relativePath)
     ||file.relativePath==='.paperclip-runtime/workspace-restored.json'||!/^[a-f0-9]{64}$/.test(file.sha256))throw Error('invalid_allocation');
   if(new Set(files.map(file=>file.relativePath)).size!==files.length)throw Error('invalid_allocation');
   const stat=async p=>fs.lstat(p).catch(e=>{if(e.code==='ENOENT')return null;throw e});
   const directory=async p=>{const s=await fs.lstat(p);if(!s.isDirectory()||s.isSymbolicLink()||await fs.realpath(p)!==p)throw Error('unsafe_root')};
   const readJson=async(file,reason)=>{const body=await fs.readFile(file,'utf8');try{return JSON.parse(body)}catch{throw Error(reason)}};
   const allocation=async p=>{
    await directory(p);const names=await fs.readdir(p);
    if(names.length===0&&files.length===0)return [];
    if(names.length!==1||names[0]!=='.paperclip-runtime'||!files.length)throw Error('occupied_root');
    const runtime=path.join(p,'.paperclip-runtime');await directory(runtime);
    const contents=await fs.readdir(runtime),expected=files.map(file=>path.basename(file.relativePath));
    if(contents.length!==expected.length||contents.some(name=>!expected.includes(name)))throw Error('occupied_root');
    return Promise.all(files.map(async file=>{const name=path.join(p,file.relativePath),s=await fs.lstat(name);
     if(!s.isFile()||s.isSymbolicLink()||s.nlink!==1||s.size>16384)throw Error('unsafe_allocation');
     const content=await fs.readFile(name);if(crypto.createHash('sha256').update(content).digest('hex')!==file.sha256)throw Error('allocation_changed');
     return {name:path.basename(name),content};}));
   };
   // A retired root holds a Paperclip preparation or restore receipt; anything else is unknown.
   const ownReceipt=async p=>{
    const runtime=path.join(p,'.paperclip-runtime');if(!await stat(runtime))return false;await directory(runtime);
    for(const [name,key] of [['workspace-restored.json','identity'],['workspace-ready.json','preparationIdentity']]){
     const file=path.join(runtime,name),s=await stat(file);if(!s)continue;
     if(!s.isFile()||s.isSymbolicLink()||s.nlink!==1||s.size>16384)throw Error('unsafe_receipt');
     if(/^[a-f0-9]{64}$/.test(String((await readJson(file,'unsafe_receipt'))?.[key])))return true;}
    return false;
   };
   const parked=root+'.allocation-'+identity,retired=root+'.retired-'+identity;
   // Runtime state beside the files (for example a retained runner session) is
   // never saved; it belongs to this sandbox. Move it into the restored root
   // before removing the retired one. Its old receipts and export staging stay behind.
   // Only an authorized replace with this identity creates that path, so a repeat
   // of the same restore finishes an interrupted carry without a new proof.
   // Saved directory modes can be read-only. Make the parked tree's own directories
   // owner-writable without following symlinks, then remove it.
   const open=async d=>{const s=await fs.lstat(d);if(!s.isDirectory()||s.isSymbolicLink())return;
    await fs.chmod(d,(s.mode&0o7777)|0o700);for(const name of await fs.readdir(d))await open(path.join(d,name));};
   const removeRetired=async()=>{if(!await stat(retired))return;
    stage='carry_runtime';const from=path.join(retired,'.paperclip-runtime'),to=path.join(root,'.paperclip-runtime');
    if(await stat(from)){await directory(from);await directory(to);
     for(const name of await fs.readdir(from)){
      if(['workspace-ready.json','workspace-restored.json','workspace-snapshots'].includes(name)||await stat(path.join(to,name)))continue;
      await fs.rename(path.join(from,name),path.join(to,name));}}
    stage='cleanup_parked';await open(retired);await fs.rm(retired,{recursive:true,force:true});};
   const pendingInPlace=receipt=>receipt.schema==='paperclip.workspace-restore-pending.v1'&&receipt.root===root&&validEpoch(receipt.restorationEpoch)
    &&typeof receipt.pendingIdentity==='string'&&/^[a-f0-9]{64}$/.test(receipt.pendingIdentity)
    &&typeof receipt.manifestDigest==='string'&&/^[a-f0-9]{64}$/.test(receipt.manifestDigest)
    &&Number.isSafeInteger(receipt.inPlaceMode)&&receipt.inPlaceMode>=0&&receipt.inPlaceMode<=0o7777;
   const finishInPlace=async receipt=>{
    if(!pendingInPlace(receipt))throw Error('unsafe_receipt');
    stage='cleanup_replaced';await fs.rm(path.join(root,'.paperclip-runtime','workspace-ready.json'),{force:true});
    await fs.chmod(root,receipt.inPlaceMode);
    stage='commit_replaced';const marker=path.join(root,'.paperclip-runtime','workspace-restored.json'),pending=marker+'.'+crypto.randomUUID()+'.tmp';
    const completed=completedReceipt(receipt.pendingIdentity,receipt.manifestDigest,receipt.restorationEpoch);
    try{await fs.writeFile(pending,JSON.stringify(completed),{flag:'wx',mode:0o600});await fs.rename(pending,marker);return completed;}
    finally{await fs.rm(pending,{force:true});}
   };
   const replaceInPlace=async staged=>{stage='replace_in_place';const runtime=path.join(root,'.paperclip-runtime');
    const s=await fs.lstat(root);await fs.chmod(root,(s.mode&0o7777)|0o700);
    for(const name of await fs.readdir(root))if(name!=='.paperclip-runtime'){await open(path.join(root,name));await fs.rm(path.join(root,name),{recursive:true,force:true});}
    if(await stat(path.join(runtime,'workspace-snapshots'))){await open(path.join(runtime,'workspace-snapshots'));
     await fs.rm(path.join(runtime,'workspace-snapshots'),{recursive:true,force:true});}
    for(const name of await fs.readdir(staged))if(name!=='.paperclip-runtime')await fs.rename(path.join(staged,name),path.join(root,name));
    const receiptFile=path.join(staged,'.paperclip-runtime','workspace-restored.json'),receipt={schema:'paperclip.workspace-restore-pending.v1',
     root,pendingIdentity:identity,manifestDigest:digest,restorationEpoch,inPlaceMode:(await fs.lstat(staged)).mode&0o7777};
    await fs.writeFile(receiptFile,JSON.stringify(receipt),{mode:0o600});
    await fs.rename(path.join(staged,'.paperclip-runtime','workspace-restored.json'),path.join(runtime,'workspace-restored.json'));
    await finishInPlace(receipt);};
   // The reclaim phase runs before the helper install, so it creates the
   // operation's staging folder itself without following a symlink.
   if(reclaimOnly){stage='create_parent';let current='/';
    for(const part of path.dirname(archive).split('/').filter(Boolean)){current=path.join(current,part);
     await fs.mkdir(current,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});
     const s=await fs.lstat(current);if(!s.isDirectory()||s.isSymbolicLink())throw Error('unsafe_root');}}
   stage='restore_lock';await directory(path.dirname(root));
   const lockRoot=path.join(path.dirname(root),'.paperclip-runtime','workspace-restore-locks');
   await directory(path.dirname(lockRoot));
   for(const parent of [path.dirname(root),path.dirname(lockRoot)]){const s=await fs.lstat(parent);
    if(s.uid!==process.getuid()||(s.mode&0o022)!==0)throw Error('unsafe_restore_lock');}
   await fs.mkdir(lockRoot,{mode:0o700}).catch(e=>{if(e.code!=='EEXIST')throw e});
   await directory(lockRoot);const lockDirectory=await fs.lstat(lockRoot);
   if(lockDirectory.uid!==process.getuid()||(lockDirectory.mode&0o077)!==0)throw Error('unsafe_restore_lock');
   const lockPath=path.join(lockRoot,crypto.createHash('sha256').update(root).digest('hex')+'.sqlite'),lockStat=await stat(lockPath);
   if(lockStat&&(!lockStat.isFile()||lockStat.isSymbolicLink()||lockStat.nlink!==1||lockStat.uid!==process.getuid()||lockStat.size>65536))throw Error('unsafe_restore_lock');
   const lock=new(require('node:sqlite').DatabaseSync)(lockPath,{allowExtension:false});
   try{
    await fs.chmod(lockPath,0o600);lock.exec('PRAGMA busy_timeout=0');const deadline=performance.now()+120000;
    while(true){try{lock.exec('BEGIN IMMEDIATE');break}catch(e){if(typeof e.errcode!=='number'||(e.errcode&255)!==5)throw e;
     if(performance.now()>=deadline)throw Error('restore_lock_busy');await new Promise(resolve=>setTimeout(resolve,50));}}
   stage='restore_fence';const fencePath=lockPath.slice(0,-7)+'.fence.json';
   const checkedJson=async file=>{const s=await stat(file);if(!s)return null;
    if(!s.isFile()||s.isSymbolicLink()||s.nlink!==1||s.uid!==process.getuid()||s.size>16384)throw Error('unsafe_restore_fence');
    const value=await readJson(file,'unsafe_restore_fence');if(!value||typeof value!=='object'||Array.isArray(value))throw Error('unsafe_restore_fence');return value;};
   const validFence=value=>value.schema==='paperclip.workspace-restore-fence.v1'&&value.root===root&&validEpoch(value.epoch)
    &&typeof value.identity==='string'&&/^[a-f0-9]{64}$/.test(value.identity)
    &&typeof value.manifestDigest==='string'&&/^[a-f0-9]{64}$/.test(value.manifestDigest);
   const persisted=await checkedJson(fencePath);if(persisted&&!validFence(persisted))throw Error('unsafe_restore_fence');
   let latest=persisted;
   for(const location of [root,parked,retired]){
    if(!await stat(location))continue;await directory(location);const runtime=path.join(location,'.paperclip-runtime');
    if(!await stat(runtime))continue;await directory(runtime);const receipt=await checkedJson(path.join(runtime,'workspace-restored.json'));
    if(!receipt)continue;
    if(receipt.restorationEpoch===undefined){if(receipt.schema!==undefined)throw Error('unsafe_restore_fence');continue;}
    const pending=receipt.schema==='paperclip.workspace-restore-pending.v1';
    if(receipt.root!==root||!validEpoch(receipt.restorationEpoch)||!(pending?pendingInPlace(receipt)
      :receipt.schema==='paperclip.workspace-restored.v1'&&typeof receipt.identity==='string'&&/^[a-f0-9]{64}$/.test(receipt.identity)
       &&typeof receipt.manifestDigest==='string'&&/^[a-f0-9]{64}$/.test(receipt.manifestDigest)))throw Error('unsafe_restore_fence');
    const observed={schema:'paperclip.workspace-restore-fence.v1',root,epoch:receipt.restorationEpoch,
     identity:pending?receipt.pendingIdentity:receipt.identity,manifestDigest:receipt.manifestDigest};
    if(latest&&observed.epoch===latest.epoch&&(observed.identity!==latest.identity||observed.manifestDigest!==latest.manifestDigest))throw Error('unsafe_restore_fence');
    if(!latest||observed.epoch>latest.epoch)latest=observed;
   }
   if(latest&&restorationEpoch===null)throw Error('restore_fence_required');
   if(latest&&(restorationEpoch<latest.epoch||restorationEpoch===latest.epoch&&(identity!==latest.identity||digest!==latest.manifestDigest)))throw Error('workspace_owner_changed');
   if(restorationEpoch!==null&&(!persisted||persisted.epoch!==restorationEpoch||persisted.identity!==identity||persisted.manifestDigest!==digest)){
    const pending=fencePath+'.'+crypto.randomUUID()+'.tmp';
    try{await fs.writeFile(pending,JSON.stringify({schema:'paperclip.workspace-restore-fence.v1',root,epoch:restorationEpoch,identity,manifestDigest:digest}),{flag:'wx',mode:0o600,flush:true});
     await fs.rename(pending,fencePath);const directory=await fs.open(lockRoot,'r');try{await directory.sync();}finally{await directory.close();}}
    finally{await fs.rm(pending,{force:true});}
   }
   // Only a restore of this root, under this lock, creates its staging folders
   // and binds its archive staging to the root. While the lock is held, any
   // such leftover is from an attempt that died, and its bytes are disposable:
   // the saved version in control-plane storage is the source of truth.
   stage='reclaim';const stagingRoot=path.dirname(archive),snapshotsRoot=path.dirname(stagingRoot);
   const discard=async p=>{await open(p);await fs.rm(p,{recursive:true,force:true});};
   // Uploads are named by the attempt's start time. An older attempt's upload is
   // abandoned once a newer attempt holds the lock; a newer one is left alone.
   const attemptOf=name=>name==='workspace.pcws'?0:Number(/^workspace-([0-9]{16})-[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}\.pcws$/.exec(name)?.[1]??NaN);
   const ownAttempt=attemptOf(path.basename(archive));if(!Number.isSafeInteger(ownAttempt)||ownAttempt<1)throw Error('invalid_attempt');
   for(const name of await fs.readdir(stagingRoot))
    if(/\.pcws\.[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}\.consuming$/.test(name)||attemptOf(name)<ownAttempt)
     await fs.rm(path.join(stagingRoot,name),{force:true});
   const stagingPrefix=path.basename(root)+'.restoring-';
   for(const name of await fs.readdir(path.dirname(root))){
    if(!name.startsWith(stagingPrefix)||!/^[A-Za-z0-9]{6}$/.test(name.slice(stagingPrefix.length)))continue;
    const s=await fs.lstat(path.join(path.dirname(root),name));if(s.isDirectory()&&!s.isSymbolicLink())await discard(path.join(path.dirname(root),name));}
   for(const name of await fs.readdir(snapshotsRoot)){
    if(name===path.basename(stagingRoot)||!/^[a-f0-9]{8}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{4}-[a-f0-9]{12}$/.test(name))continue;
    const directory=path.join(snapshotsRoot,name),s=await fs.lstat(directory);if(!s.isDirectory()||s.isSymbolicLink())continue;
    const bound=await stat(path.join(directory,'restore-target.json'));if(!bound||!bound.isFile()||bound.nlink!==1||bound.size>16384)continue;
    const value=await readJson(path.join(directory,'restore-target.json'),'unsafe_staging').catch(()=>null);
    if(value?.schema==='paperclip.workspace-restore-staging.v1'&&value.root===root)await discard(directory);}
   // Bind this attempt's staging only after the space is reclaimed.
   const binding=path.join(stagingRoot,'restore-target.json'),bindingTemp=binding+'.'+crypto.randomUUID()+'.tmp';
   try{await fs.writeFile(bindingTemp,JSON.stringify({schema:'paperclip.workspace-restore-staging.v1',root}),{flag:'wx',mode:0o600});
    await fs.rename(bindingTemp,binding);}finally{await fs.rm(bindingTemp,{force:true});}
   stage='allocation';if(await stat(parked)){if(allowEmpty!=='true')throw Error('unexpected_allocation');await allocation(parked);if(!await stat(root))await fs.rename(parked,root);}
   stage='inspect_root';const prior=await stat(root);if(prior)await directory(root);
   const marker=path.join(root,'.paperclip-runtime','workspace-restored.json');
   if(prior&&await stat(marker)){
    stage='existing_receipt';await directory(path.dirname(marker));const file=await fs.lstat(marker);
    if(!file.isFile()||file.isSymbolicLink()||file.nlink!==1||file.size>16384)throw Error('unsafe_receipt');
    let receipt=await readJson(marker,'unsafe_receipt');
    if(receipt.schema==='paperclip.workspace-restore-pending.v1'){
     if(!pendingInPlace(receipt))throw Error('unsafe_receipt');
     if(receipt.pendingIdentity===identity?receipt.manifestDigest!==digest:replaceRetired!=='true')throw Error('workspace_owner_changed');
     receipt=await finishInPlace(receipt);
    }
    if(receipt.identity===identity&&receipt.manifestDigest===digest){
     if(await stat(parked)){await allocation(parked);await fs.rm(parked,{recursive:true});}
     await removeRetired();if(reclaimOnly)process.stdout.write('already_restored');return;}
    if(replaceRetired!=='true')throw Error('workspace_owner_changed');
   }
   stage='inspect_root';
   // Replacing is allowed only for a root the server proved is this workspace's
   // own earlier allocation whose last use ended in a completed final save.
   const retire=Boolean(prior)&&replaceRetired==='true'&&await ownReceipt(root);
   if(retire&&restorationEpoch===null)throw Error('restore_fence_required');
   if(prior&&!retire&&allowEmpty!=='true')throw Error('occupied_root');
   stage='allocation';const retained=prior&&!retire?await allocation(root):[];
   if(!prior&&files.length)throw Error('allocation_missing');
   // The server proved this root's files are already in the saved lineage being
   // restored, so they are removed before extraction instead of after it. Its
   // receipt and runtime state stay, so an interrupted restore repeats this step.
   if(retire){stage='reclaim_retired';const s=await fs.lstat(root);await fs.chmod(root,(s.mode&0o7777)|0o700);
    for(const name of await fs.readdir(root))if(name!=='.paperclip-runtime')await discard(path.join(root,name));
    if(await stat(path.join(root,'.paperclip-runtime','workspace-snapshots')))await discard(path.join(root,'.paperclip-runtime','workspace-snapshots'));}
   if(reclaimOnly)return;
   stage='extract';const staging=await fs.mkdtemp(root+'.restoring-'),staged=path.join(staging,'tree');
   // A private name keeps a later upload to the same path out of this extraction.
   const consuming=archive+'.'+crypto.randomUUID()+'.consuming';
   try{
    await fs.rename(archive,consuming);
    await require('node:util').promisify(cp.execFile)(process.execPath,[helper,'restore',consuming,staged,digest,'consume'],{maxBuffer:1048576,env:{...process.env,PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS:budget??''}});
    stage='write_receipt';const runtime=path.join(staged,'.paperclip-runtime');await fs.mkdir(runtime,{mode:0o700});
    for(const file of retained)await fs.writeFile(path.join(runtime,file.name),file.content,{flag:'wx',mode:0o600});
    await fs.writeFile(path.join(runtime,'workspace-restored.json'),JSON.stringify(completedReceipt(identity,digest,restorationEpoch)),{flag:'wx',mode:0o600});
    stage='publish';if(await fs.realpath(path.dirname(root))!==path.dirname(root))throw Error('unsafe_root');
    const holding=retire?retired:parked;
    if(prior){if(retire){if(!await ownReceipt(root))throw Error('occupied_root');}else await allocation(root);
     if(await stat(holding))throw Error('occupied_parking');
     try{await fs.rename(root,holding);}catch(e){if(!retire||e?.code!=='EXDEV')throw e;await replaceInPlace(staged);return;}}
    try{await fs.rename(staged,root);}catch(e){if(prior&&!await stat(root))await fs.rename(holding,root);throw e;}
    stage='cleanup_parked';if(prior&&!retire){await allocation(parked);await fs.rm(parked,{recursive:true});}
    await removeRetired();
   }finally{await fs.rm(consuming,{force:true});await open(staging).catch(()=>{});await fs.rm(staging,{recursive:true,force:true});}
   }finally{lock.close();}
  })().catch(error=>{process.stderr.write(setupFailure('remote_workspace_restore_failed',stage,diskFull(error)?Error('sandbox_disk_full'):error));process.exitCode=1});`;
  // Each attempt uploads to its own name, so a delayed command of an earlier
  // attempt with the same identity never removes or consumes this upload.
  const directory = path.posix.join(parent, ".paperclip-runtime", "workspace-snapshots", operationId);
  const archive = path.posix.join(directory, `workspace-${String(Date.now()).padStart(16, "0")}-${randomUUID()}.pcws`);
  const args = (phase: "reclaim" | "extract", budgetMs?: number) => ["-e", restore, path.posix.join(directory, "archive.cjs"), archive, input.remoteCwd,
    input.manifestDigest, input.restorationIdentity, String(input.allowEmptyRoot === true), JSON.stringify(input.allocationFiles ?? []),
    String(input.replaceRetiredRoot === true), input.restorationEpoch === undefined ? "" : String(input.restorationEpoch),
    budgetMs === undefined ? "" : String(budgetMs), phase];
  // Free what this root's earlier attempts left before anything new needs space.
  const reclaimOutput = await command(input.target, "restore", args("reclaim"));
  if (reclaimOutput.trim() === "already_restored") {
    return { operationId, stagingRoot: parent, cleanupPending: true };
  }
  let expandedBytes: number | null = null;
  const [helperResult, uploadResult] = await Promise.allSettled([
    installArchiveHelper(input.target, parent, operationId).catch((error: unknown) => {
      throw error instanceof Error && error.message === REMOTE_WORKSPACE_SANDBOX_DISK_FULL ? restoreDiskFull("archive_helper", "helper") : error;
    }),
    measureRunPhase("workspace.snapshot.sandbox_upload", () => inspectWorkspaceArchiveFile(input.archivePath).then(source => {
      expandedBytes = source.expandedBytes;
      return transferArchive(input.target, "syncIn", [{ operationId,
        files: [{ kind: "file", sourcePath: input.archivePath, targetPath: archive }],
      }], source.byteSize);
    })).catch((error: unknown) => {
      if (sandboxDiskFull(error)) throw restoreDiskFull("upload", "upload");
      noteProviderRefusal("upload", error); throw error;
    }),
  ]);
  if (helperResult.status === "rejected") throw helperResult.reason;
  if (helperResult.value.directory !== directory) throw new Error("remote_workspace_operation_identity_invalid");
  if (uploadResult.status === "rejected") throw uploadResult.reason;
  // Extraction writes and verifies every file of the archive: its budget follows the archive's expanded size.
  const extractTimeoutMs = remoteWorkspaceArchiveTimeoutMs(expandedBytes);
  await measureRunPhase("workspace.snapshot.sandbox_extract", () => command(input.target, "restore", args("extract", extractTimeoutMs),
    undefined, extractTimeoutMs)).catch((error: unknown) => {
    // The box counted the Git objects before it put the folder in place, and some are missing.
    throw error instanceof Error && / archive=git_objects_missing(?: |$)/.test(error.message)
      ? new Error("remote_workspace_snapshot_delta_invalid", { cause: error }) : error;
  });
  // Publish the restored location before cleanup can fail, stall, or lose its
  // reply. The owner journals this receipt and then reclaims disposable staging.
  return { operationId, stagingRoot: parent, cleanupPending: true };
}
