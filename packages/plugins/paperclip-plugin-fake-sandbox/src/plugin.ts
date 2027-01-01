import { randomUUID } from "node:crypto";
import { chmodSync, lstatSync, mkdirSync, readdirSync, readFileSync, realpathSync, rmSync, writeFileSync } from "node:fs";
import { mkdir, mkdtemp } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { execFileSync, spawn } from "node:child_process";
import { definePlugin } from "@paperclipai/plugin-sdk";
import type {
  PluginEnvironmentAcquireLeaseParams,
  PluginEnvironmentCancelInteractiveSetupParams,
  PluginEnvironmentCancelInteractiveSetupResult,
  PluginEnvironmentCaptureTemplateParams,
  PluginEnvironmentCaptureTemplateResult,
  PluginEnvironmentDeleteTemplateParams,
  PluginEnvironmentDeleteTemplateResult,
  PluginEnvironmentDestroyLeaseParams,
  PluginEnvironmentInspectLeaseParams,
  PluginEnvironmentLeaseObservation,
  PluginEnvironmentExecuteParams,
  PluginEnvironmentExecuteResult,
  PluginEnvironmentGetInteractiveSetupParams,
  PluginEnvironmentInteractiveSetupSession,
  PluginEnvironmentLease,
  PluginEnvironmentProbeParams,
  PluginEnvironmentProbeResult,
  PluginEnvironmentRealizeWorkspaceParams,
  PluginEnvironmentRealizeWorkspaceResult,
  PluginEnvironmentReleaseLeaseParams,
  PluginEnvironmentResumeLeaseParams,
  PluginEnvironmentStartInteractiveSetupParams,
  PluginEnvironmentValidateConfigParams,
  PluginEnvironmentValidationResult,
} from "@paperclipai/plugin-sdk";

interface FakeDriverConfig {
  image: string;
  timeoutMs: number;
  reuseLease: boolean;
}

interface FakeLeaseState {
  providerLeaseId: string;
  companyId: string;
  rootDir: string;
  remoteCwd: string;
  image: string;
  reuseLease: boolean;
}

interface FakeSetupState {
  providerLeaseId: string;
  environmentId: string;
  sessionId: string;
  image: string;
  sourceTemplateRef: string | null;
  expiresAt: string | null;
  status: "waiting_for_user" | "capturing" | "promoted" | "cancelled" | "timed_out" | "failed";
  capturedTemplateRef: string | null;
}

interface FakeTemplateState {
  templateRef: string;
  environmentId: string;
  sessionId: string;
  image: string;
  sourceTemplateRef: string | null;
  previousTemplateRef: string | null;
  deleted: boolean;
}

const leases = new Map<string, FakeLeaseState>();
const setupSessions = new Map<string, FakeSetupState>();
const templates = new Map<string, FakeTemplateState>();
const ROOT_DIR_PREFIX = "paperclip-fake-sandbox-";
/** In each sandbox's root, beside the workspace: the lease and company it belongs to, and whether it was destroyed. */
const LEASE_FILE = "lease.json";
const RUNNER_DIRECTORY = ["workspace", ".paperclip-runtime", "paperclip-runner"];
// Session files and logs can be the only record of an agent's run. The plugin never deletes them, and nobody should
// before they are saved outside this computer and that save is checked.
const RECORD_DIRECTORIES = ["sessions", "diagnostics"];
// What Paperclip stages again on the next run. Everything else in the sandbox may be the only copy.
const RESTAGED_RUNTIME_FILES = ["provider-pack", "bin/paperclip-runnerd", "disk-reserve", "disk-reserve.partial"];
const DEFAULT_FAKE_SANDBOX_PATH = "/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin";
const FAKE_SANDBOX_SIGKILL_GRACE_MS = 250;
const SERVER_STOP_GRACE_MS = 30_000;
const REDACTED_FAKE_SSH_COMMAND = "ssh sandbox@[fake-setup-host-redacted] -p [fake-port-redacted]";

function parseConfig(raw: Record<string, unknown>): FakeDriverConfig {
  return {
    image: typeof raw.image === "string" && raw.image.trim().length > 0 ? raw.image.trim() : "fake:latest",
    timeoutMs: typeof raw.timeoutMs === "number" && Number.isFinite(raw.timeoutMs) ? raw.timeoutMs : 300_000,
    reuseLease: raw.reuseLease === true,
  };
}

async function createLeaseState(input: Omit<FakeLeaseState, "rootDir" | "remoteCwd">): Promise<FakeLeaseState> {
  const rootDir = await mkdtemp(path.join(os.tmpdir(), ROOT_DIR_PREFIX));
  const state = { ...input, rootDir, remoteCwd: path.join(rootDir, "workspace") };
  await mkdir(state.remoteCwd, { recursive: true });
  writeLeaseFile(state, false);
  leases.set(state.providerLeaseId, state);
  return state;
}

function writeLeaseFile(state: FakeLeaseState, destroyed: boolean): void {
  const { providerLeaseId, companyId } = state;
  writeFileSync(path.join(state.rootDir, LEASE_FILE), `${JSON.stringify({ providerLeaseId, companyId, destroyed })}\n`);
}

function leaseMetadata(state: FakeLeaseState) {
  return {
    provider: "fake-plugin",
    image: state.image,
    reuseLease: state.reuseLease,
    remoteCwd: state.remoteCwd,
    fakeRootDir: state.rootDir,
  };
}

function encodeRefPart(value: string): string {
  return encodeURIComponent(value).replace(/%/g, "_");
}

function buildSetupProviderLeaseId(environmentId: string, sessionId: string): string {
  return `fake-plugin-setup://${encodeRefPart(environmentId)}/${encodeRefPart(sessionId)}`;
}

function buildTemplateRef(environmentId: string, sessionId: string): string {
  return `fake-template:${encodeRefPart(environmentId)}:${encodeRefPart(sessionId)}`;
}

function setupMetadata(state: FakeSetupState): Record<string, unknown> {
  return {
    provider: "fake-plugin",
    image: state.image,
    sourceTemplateRefRedacted: Boolean(state.sourceTemplateRef),
    setupSessionId: state.sessionId,
    redactedConnectionOnly: true,
    capturedTemplateRefRedacted: Boolean(state.capturedTemplateRef),
  };
}

function setupConnectionSummary(): PluginEnvironmentInteractiveSetupSession["connectionSummary"] {
  return {
    type: "ssh",
    username: "sandbox",
    hostRedacted: true,
    portRedacted: true,
    commandRedacted: true,
    metadata: {
      placeholderOnly: true,
    },
  };
}

function setupConnectionPayload(expiresAt: string | null): PluginEnvironmentInteractiveSetupSession["connectionPayload"] {
  return {
    type: "ssh",
    command: REDACTED_FAKE_SSH_COMMAND,
    expiresAt,
    metadata: {
      placeholderOnly: true,
    },
  };
}

function presentSetupSession(
  state: FakeSetupState,
  options: { includeConnectionPayload: boolean },
): PluginEnvironmentInteractiveSetupSession {
  const canConnect = state.status === "waiting_for_user";
  return {
    providerLeaseId: state.providerLeaseId,
    status: state.status,
    connectionSummary: canConnect ? setupConnectionSummary() : null,
    connectionPayload: canConnect && options.includeConnectionPayload ? setupConnectionPayload(state.expiresAt) : null,
    expiresAt: state.expiresAt,
    metadata: setupMetadata(state),
  };
}

function cancelStatusFromReason(
  reason: string | null | undefined,
): Extract<FakeSetupState["status"], "cancelled" | "timed_out" | "failed"> {
  if (reason === "timed_out") return "timed_out";
  if (reason === "failed") return "failed";
  return "cancelled";
}

/** The folder a lease names, only when it is a fake sandbox directly in the temporary folder. */
function recordedRootDir(metadata: Record<string, unknown> | undefined): string | null {
  const rootDir = metadata?.fakeRootDir;
  if (typeof rootDir !== "string") return null;
  const name = path.basename(rootDir);
  if (!name.startsWith(ROOT_DIR_PREFIX) || rootDir !== path.join(os.tmpdir(), name)) return null;
  return lstatSync(rootDir, { throwIfNoEntry: false })?.isDirectory() ? rootDir : null;
}

interface LeaseRequest {
  providerLeaseId: string | null;
  companyId: string;
  leaseMetadata?: Record<string, unknown>;
  config: Record<string, unknown>;
}

function assertOwner(owner: { providerLeaseId?: unknown; companyId?: unknown }, params: LeaseRequest): void {
  if (owner.companyId !== params.companyId || owner.providerLeaseId !== params.providerLeaseId) {
    throw new Error("This fake sandbox belongs to another lease.");
  }
}

/**
 * The sandbox that a lease names, or null when it is gone or destroyed. Only looks: it changes nothing for a later call.
 * A restarted worker has an empty `leases`; the lease's own metadata still names the folder, and the folder its owner.
 */
function findLease(params: LeaseRequest): FakeLeaseState | null {
  if (!params.providerLeaseId) return null;
  const named = params.leaseMetadata?.fakeRootDir;
  const known = leases.get(params.providerLeaseId);
  if (known && (named === undefined || named === known.rootDir)) {
    assertOwner(known, params);
    return known;
  }
  const rootDir = recordedRootDir(params.leaseMetadata);
  const leaseFile = rootDir && path.join(rootDir, LEASE_FILE);
  // A folder without the file is from an older version of this plugin: nothing says whose it is, so it is left alone.
  if (!leaseFile || !lstatSync(leaseFile, { throwIfNoEntry: false })?.isFile()) return null;
  const recorded = JSON.parse(readFileSync(leaseFile, "utf8")) as Record<string, unknown>;
  assertOwner(recorded, params);
  if (recorded.destroyed) return null;
  const { image, reuseLease } = parseConfig(params.config);
  const { providerLeaseId, companyId } = params;
  return { providerLeaseId, companyId, rootDir, remoteCwd: path.join(rootDir, "workspace"), image, reuseLease };
}

/** Takes up a sandbox again. Its workspace has to be a real folder inside it. */
function adoptLease(state: FakeLeaseState): FakeLeaseState {
  if (!lstatSync(state.remoteCwd, { throwIfNoEntry: false })) mkdirSync(state.remoteCwd);
  if (!lstatSync(state.remoteCwd).isDirectory()) throw new Error("The workspace of this fake sandbox is not a folder.");
  leases.set(state.providerLeaseId, state);
  return state;
}

function makeDirectoriesWritable(directory: string): void {
  chmodSync(directory, 0o700);
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    if (entry.isDirectory()) makeDirectoriesWritable(path.join(directory, entry.name));
  }
}

function removeTree(target: string): void {
  // Paperclip leaves read-only directories in a sandbox, and `rm` cannot empty those.
  if (lstatSync(target, { throwIfNoEntry: false })?.isDirectory()) makeDirectoriesWritable(target);
  rmSync(target, { recursive: true, force: true });
}

function holdsFile(directory: string): boolean {
  return readdirSync(directory, { withFileTypes: true })
    .some((entry) => !entry.isDirectory() || holdsFile(path.join(directory, entry.name)));
}

/** Empties `directory` but for the records at the end of `way`, and says whether there are any. Follows no link. */
function removeAllButRecords(directory: string, way: string[]): boolean {
  chmodSync(directory, 0o700);
  let recordsLeft = false;
  for (const entry of readdirSync(directory, { withFileTypes: true })) {
    const target = path.join(directory, entry.name);
    const holdsRecords = entry.isDirectory() && (way.length === 0
      ? RECORD_DIRECTORIES.includes(entry.name) && holdsFile(target)
      : entry.name === way[0] && removeAllButRecords(target, way.slice(1)));
    if (holdsRecords) recordsLeft = true;
    else if (way !== RUNNER_DIRECTORY || entry.name !== LEASE_FILE) removeTree(target);
  }
  return recordsLeft;
}

function removeLease(state: FakeLeaseState | null | undefined): void {
  if (!state) return;
  // The lease file goes last or stays, so that a removal that failed half way can be tried again.
  if (removeAllButRecords(state.rootDir, RUNNER_DIRECTORY)) writeLeaseFile(state, true);
  else removeTree(state.rootDir);
  if (leases.get(state.providerLeaseId)?.rootDir === state.rootDir) leases.delete(state.providerLeaseId);
}

/** The program path of every process. The Runner is started by its absolute path inside the sandbox. */
function runningPrograms(): string[] {
  if (process.platform !== "linux") {
    return execFileSync("ps", ["-A", "-ww", "-o", "args="], { encoding: "utf8", maxBuffer: 64 * 1024 * 1024 }).split("\n");
  }
  return readdirSync("/proc").filter((name) => /^\d+$/.test(name)).map((pid) => {
    try {
      return readFileSync(`/proc/${pid}/cmdline`, "utf8").split("\0", 1)[0]!;
    } catch {
      return ""; // The process ended.
    }
  });
}

/** Runs as the worker exits, so it is synchronous. Session files, logs and the workspace stay. */
function removeRestagedRuntimeFiles(): void {
  const programs = runningPrograms();
  const tmpDir = realpathSync(os.tmpdir());
  for (const { rootDir, remoteCwd } of leases.values()) {
    // A Runner in the middle of a turn outlives the server, which adopts it after the restart.
    if (programs.some((program) => program.startsWith(`${rootDir}/`))) continue;
    for (const file of RESTAGED_RUNTIME_FILES) {
      const target = path.join(remoteCwd, ".paperclip-runtime", "paperclip-runner", file);
      try {
        // A sandboxed command can replace a directory with a link to one outside.
        const directory = realpathSync(path.dirname(target));
        if (directory === path.join(tmpDir, path.relative(os.tmpdir(), path.dirname(target)))) removeTree(target);
      } catch {
        // Not staged, or not removable: the next file and the next sandbox still get their turn.
      }
    }
  }
}

function buildCommandLine(command: string, args: string[] | undefined): string {
  return [command, ...(args ?? [])].join(" ");
}

function buildCommandEnvironment(explicitEnv: Record<string, string> | undefined): Record<string, string> {
  return {
    PATH: explicitEnv?.PATH ?? DEFAULT_FAKE_SANDBOX_PATH,
    ...(explicitEnv ?? {}),
  };
}

async function runCommand(params: PluginEnvironmentExecuteParams, timeoutMs: number): Promise<PluginEnvironmentExecuteResult> {
  const cwd = typeof params.cwd === "string" && params.cwd.length > 0 ? params.cwd : process.cwd();
  const startedAt = new Date().toISOString();

  return await new Promise((resolve, reject) => {
    const child = spawn(params.command, params.args ?? [], {
      cwd,
      env: buildCommandEnvironment(params.env),
      shell: false,
      stdio: [params.stdin != null ? "pipe" : "ignore", "pipe", "pipe"],
    });
    let stdout = "";
    let stderr = "";
    let timedOut = false;
    let killTimer: NodeJS.Timeout | null = null;
    const timer = timeoutMs > 0
      ? setTimeout(() => {
          timedOut = true;
          child.kill("SIGTERM");
          killTimer = setTimeout(() => {
            child.kill("SIGKILL");
          }, FAKE_SANDBOX_SIGKILL_GRACE_MS);
        }, timeoutMs)
      : null;

    child.stdout?.on("data", (chunk) => {
      stdout += String(chunk);
    });
    child.stderr?.on("data", (chunk) => {
      stderr += String(chunk);
    });
    child.on("error", (error) => {
      if (timer) clearTimeout(timer);
      if (killTimer) clearTimeout(killTimer);
      reject(error);
    });
    child.on("close", (code, signal) => {
      if (timer) clearTimeout(timer);
      if (killTimer) clearTimeout(killTimer);
      resolve({
        exitCode: timedOut ? null : code,
        signal,
        timedOut,
        stdout,
        stderr,
        metadata: {
          startedAt,
          commandLine: buildCommandLine(params.command, params.args),
        },
      });
    });

    if (params.stdin != null && child.stdin) {
      child.stdin.write(params.stdin);
      child.stdin.end();
    }
  });
}

const plugin = definePlugin({
  async setup(ctx) {
    // A stopping server sends its workers no shutdown request. It closes their input, and the worker exits.
    process.once("exit", removeRestagedRuntimeFiles);
    // A signal to the server's process group reaches this worker too. The server still needs it to close its Runners.
    for (const signal of ["SIGINT", "SIGTERM"] as const) {
      process.once(signal, () => setTimeout(() => process.exit(0), SERVER_STOP_GRACE_MS));
    }
    ctx.logger.info("Fake sandbox provider plugin ready");
  },

  async onHealth() {
    return { status: "ok", message: "Fake sandbox provider plugin healthy" };
  },

  async onEnvironmentValidateConfig(
    params: PluginEnvironmentValidateConfigParams,
  ): Promise<PluginEnvironmentValidationResult> {
    const config = parseConfig(params.config);
    return {
      ok: true,
      normalizedConfig: { ...config },
    };
  },

  async onEnvironmentProbe(
    params: PluginEnvironmentProbeParams,
  ): Promise<PluginEnvironmentProbeResult> {
    const config = parseConfig(params.config);
    return {
      ok: true,
      summary: `Fake sandbox provider is ready for image ${config.image}.`,
      metadata: {
        provider: "fake-plugin",
        image: config.image,
        timeoutMs: config.timeoutMs,
        reuseLease: config.reuseLease,
      },
    };
  },

  async onEnvironmentAcquireLease(
    params: PluginEnvironmentAcquireLeaseParams,
  ): Promise<PluginEnvironmentLease> {
    const config = parseConfig(params.config);
    const providerLeaseId = config.reuseLease
      ? `fake-plugin://${params.companyId}/${params.environmentId}`
      : `fake-plugin://${params.runId}/${randomUUID()}`;
    const existing = leases.get(providerLeaseId);
    const state = existing ?? await createLeaseState({
      providerLeaseId,
      companyId: params.companyId,
      image: config.image,
      reuseLease: config.reuseLease,
    });

    return {
      providerLeaseId,
      metadata: {
        ...leaseMetadata(state),
        resumedLease: Boolean(existing),
      },
    };
  },

  async onEnvironmentResumeLease(
    params: PluginEnvironmentResumeLeaseParams,
  ): Promise<PluginEnvironmentLease> {
    const config = parseConfig(params.config);
    // Without the folder it names, a lease goes on in the one that now has its id: reuse is by company and environment.
    const found = findLease(params) ?? findLease({ ...params, leaseMetadata: undefined });
    const state = found ? adoptLease(found) : await createLeaseState({
      providerLeaseId: params.providerLeaseId,
      companyId: params.companyId,
      image: config.image,
      reuseLease: config.reuseLease,
    });

    return {
      providerLeaseId: state.providerLeaseId,
      metadata: {
        ...leaseMetadata(state),
        resumedLease: true,
      },
    };
  },

  async onEnvironmentReleaseLease(
    params: PluginEnvironmentReleaseLeaseParams,
  ): Promise<void> {
    const config = parseConfig(params.config);
    if (!config.reuseLease) {
      removeLease(findLease(params));
    }
  },

  async onEnvironmentInspectLease(params: PluginEnvironmentInspectLeaseParams): Promise<PluginEnvironmentLeaseObservation> {
    return { providerLeaseId: params.providerLeaseId, state: findLease(params) ? "active" : "destroyed" };
  },

  async onEnvironmentDestroyLease(
    params: PluginEnvironmentDestroyLeaseParams,
  ): Promise<void> {
    removeLease(findLease(params));
  },

  async onEnvironmentRealizeWorkspace(
    params: PluginEnvironmentRealizeWorkspaceParams,
  ): Promise<PluginEnvironmentRealizeWorkspaceResult> {
    const state = findLease({ ...params, ...params.lease, leaseMetadata: params.lease.metadata });
    const remoteCwd =
      state?.remoteCwd ??
      (typeof params.lease.metadata?.remoteCwd === "string" ? params.lease.metadata.remoteCwd : null) ??
      params.workspace.remotePath ??
      params.workspace.localPath ??
      path.join(os.tmpdir(), "paperclip-fake-sandbox-workspace");

    await mkdir(remoteCwd, { recursive: true });

    return {
      cwd: remoteCwd,
      metadata: {
        provider: "fake-plugin",
        remoteCwd,
      },
    };
  },

  async onEnvironmentExecute(
    params: PluginEnvironmentExecuteParams,
  ): Promise<PluginEnvironmentExecuteResult> {
    const config = parseConfig(params.config);
    return await runCommand(params, params.timeoutMs ?? config.timeoutMs);
  },

  async onEnvironmentStartInteractiveSetup(
    params: PluginEnvironmentStartInteractiveSetupParams,
  ): Promise<PluginEnvironmentInteractiveSetupSession> {
    const config = parseConfig(params.config);
    const providerLeaseId = buildSetupProviderLeaseId(params.environmentId, params.sessionId);
    const state = setupSessions.get(providerLeaseId) ?? {
      providerLeaseId,
      environmentId: params.environmentId,
      sessionId: params.sessionId,
      image: config.image,
      sourceTemplateRef: params.sourceTemplateRef ?? null,
      expiresAt: params.expiresAt ?? null,
      status: "waiting_for_user" as const,
      capturedTemplateRef: null,
    };
    setupSessions.set(providerLeaseId, state);
    return presentSetupSession(state, { includeConnectionPayload: true });
  },

  async onEnvironmentGetInteractiveSetup(
    params: PluginEnvironmentGetInteractiveSetupParams,
  ): Promise<PluginEnvironmentInteractiveSetupSession> {
    const state = params.providerLeaseId ? setupSessions.get(params.providerLeaseId) : undefined;
    if (!state) {
      return {
        providerLeaseId: params.providerLeaseId,
        status: "missing",
        connectionSummary: null,
        connectionPayload: null,
        metadata: {
          provider: "fake-plugin",
          found: false,
        },
      };
    }
    return presentSetupSession(state, { includeConnectionPayload: params.includeConnectionPayload === true });
  },

  async onEnvironmentCaptureTemplate(
    params: PluginEnvironmentCaptureTemplateParams,
  ): Promise<PluginEnvironmentCaptureTemplateResult> {
    const config = parseConfig(params.config);
    const state = params.providerLeaseId ? setupSessions.get(params.providerLeaseId) : undefined;
    if (!state) {
      throw new Error("Fake setup session not found.");
    }
    if (state.status === "cancelled" || state.status === "timed_out" || state.status === "failed") {
      throw new Error(`Fake setup session cannot be captured from status ${state.status}.`);
    }

    state.status = "capturing";
    const templateRef = buildTemplateRef(state.environmentId, state.sessionId);
    const template: FakeTemplateState = {
      templateRef,
      environmentId: state.environmentId,
      sessionId: state.sessionId,
      image: config.image,
      sourceTemplateRef: params.sourceTemplateRef ?? state.sourceTemplateRef,
      previousTemplateRef: params.previousTemplateRef ?? null,
      deleted: false,
    };
    templates.set(templateRef, template);
    state.status = "promoted";
    state.capturedTemplateRef = templateRef;
    removeLease(leases.get(state.providerLeaseId));

    return {
      templateRef,
      templateKind: "snapshot",
      metadata: {
        provider: "fake-plugin",
        image: template.image,
        sourceTemplateRefRedacted: Boolean(template.sourceTemplateRef),
        previousTemplateRefRedacted: Boolean(template.previousTemplateRef),
        setupSessionId: state.sessionId,
        promoted: true,
      },
    };
  },

  async onEnvironmentCancelInteractiveSetup(
    params: PluginEnvironmentCancelInteractiveSetupParams,
  ): Promise<PluginEnvironmentCancelInteractiveSetupResult> {
    const status = cancelStatusFromReason(params.reason);
    const state = params.providerLeaseId ? setupSessions.get(params.providerLeaseId) : undefined;
    if (state) {
      state.status = status;
      removeLease(leases.get(state.providerLeaseId));
    }
    return {
      status,
      metadata: {
        provider: "fake-plugin",
        found: Boolean(state),
      },
    };
  },

  async onEnvironmentDeleteTemplate(
    params: PluginEnvironmentDeleteTemplateParams,
  ): Promise<PluginEnvironmentDeleteTemplateResult> {
    const template = templates.get(params.templateRef);
    if (template) {
      template.deleted = true;
    }
    return {
      deleted: Boolean(template),
      metadata: {
        provider: "fake-plugin",
        templateRef: params.templateRef,
        templateKind: params.templateKind ?? "snapshot",
      },
    };
  },
});

export default plugin;
