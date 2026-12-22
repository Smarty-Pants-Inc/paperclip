import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { canonicalProviderPackJson, providerPackProxy, type AdmittedProviderPackReceipt, type ProviderPackIdentity,
  type ProviderPackInstallation } from "./provider-pack-compatibility.js";
import { providerPackPathForEnvironment } from "./provider-pack-path.js";
import { verifiedProviderPackAdmissionReceipt } from "./remote-provider-pack.js";
import type { ProviderPackBinding } from "./remote-provider-pack-authority.js";

export type PiPackPredecessor = { runId: string; providerPackDigest: string; successorDigest: string };
export type ColdPiLaunch<T> = { runId: string; sourceRunId: string; receipt: AdmittedProviderPackReceipt; candidate: T };

/** The driver a run's Pi provider was launched with. `insideAdmittedPack: false` says that the admitted pack's own driver is not
 * the one that ran: an older runnerd keeps the command of the conversation's first pack. */
export type PiPackDriver = { command: string; packRoot: string; insideAdmittedPack: boolean };

/** runnerd's build metadata says whether a fresh run.attach may name a new driver command for a stopped Pi session. */
export function readPiDriverCommandCapability(metadata: Record<string, unknown>): boolean {
  return Array.isArray(metadata.piRunAttachCapabilities) && metadata.piRunAttachCapabilities.includes("driver_command");
}

/** A Pi driver's place in every pack. */
export const PI_PACK_DRIVER_PATH = "dist/cli/pi-rpc-command.sh";

// Prints two fields, never the file: a provider state can be large and can hold a provider's credentials. An error of the
// parser quotes the file, so a failed read says only that it failed. The size limit is the one of the common reader.
const SAVED_PI_DRIVER_SCRIPT = `try{const f=require("node:fs"),d=f.openSync(process.argv[1],f.constants.O_RDONLY|f.constants.O_NOFOLLOW),t=f.fstatSync(d);
if(!t.isFile()||t.size>16777216)throw 0;const s=JSON.parse(f.readFileSync(d,"utf8"));
const c=s&&s.schema==="paperclip.runner.codex-provider-state.v1"&&s.config&&s.config.provider==="pi_rpc"?s.config:{};
process.stdout.write(JSON.stringify({command:c.command??null,model:c.model??null}))}catch{process.stderr.write("saved_pi_driver_unreadable");process.exitCode=1}`;

/** The pack roots whose driver this launch may start: the one it admitted, and a sealed pack in a place that the checked
 * Runner reports as protected (the box image's: root's, no link, not writable), as admission asks of an installed pack. The
 * box can write the uploaded root, so that one counts only when this launch admitted the pack in it. */
export function trustedPiPackRoots(admittedRoot: string, inventory: readonly ProviderPackInstallation[]): string[] {
  const sealed = ({ manifest }: ProviderPackInstallation) => {
    const pack = manifest as Partial<ProviderPackIdentity> | null;
    return !!pack?.payload?.pi_rpc && pack.digest === `sha256:${createHash("sha256").update(canonicalProviderPackJson(pack.payload)).digest("hex")}`;
  };
  return [admittedRoot, ...inventory.filter(pack => pack.immutable && sealed(pack)).map(({ root }) => root)];
}

/** The driver command and the model in a stopped Runner's own provider state on its box: what a Runner accepted last. Null
 * when the state can't be read, or names anything but the driver of a pack in one of `packRoots`: the box can write that
 * file, and the Runner starts what the attachment names. */
export async function readRemotePiDriver(runner: Pick<CommandManagedRuntimeRunner, "execute">, statePath: string,
  packRoots: readonly string[]): Promise<{ command: string; model: string | null } | null> {
  const read = await runner.execute({ command: "node", args: ["-e", SAVED_PI_DRIVER_SCRIPT, statePath], bypassSession: true, timeoutMs: 10_000 });
  if (read.exitCode !== 0 || read.timedOut) return null;
  const { command, model } = JSON.parse(read.stdout) as { command: unknown; model: unknown };
  return typeof command === "string" && packRoots.some(root => command === posix.join(root, PI_PACK_DRIVER_PATH))
    ? { command, model: typeof model === "string" ? model : null } : null;
}

/** From the attachment runnerd accepted, and the root of the pack this run was admitted on. */
export function piPackDriver(attachment: Record<string, unknown> | null | undefined, packRoot: string | null): PiPackDriver | undefined {
  const provider = attachment?.provider as Record<string, unknown> | null | undefined;
  const command = provider?.kind === "pi_rpc" ? provider.command : undefined;
  if (typeof command !== "string" || !command || !packRoot) return undefined;
  const path = posix.relative(packRoot, command);
  return { command, packRoot, insideAdmittedPack: posix.isAbsolute(command) && path !== "" && path !== ".." && !path.startsWith("../") };
}

/** A driver record read back from a run's profile. */
export function savedPiPackDriver(value: unknown): PiPackDriver | undefined {
  const driver = value as Partial<PiPackDriver> | null | undefined;
  return driver && typeof driver === "object" && typeof driver.command === "string" && typeof driver.packRoot === "string"
    && typeof driver.insideAdmittedPack === "boolean"
    ? { command: driver.command, packRoot: driver.packRoot, insideAdmittedPack: driver.insideAdmittedPack } : undefined;
}

/** The mapped pack, not the saved workspace, must declare this exact predecessor.
 * A bad optional declaration must not invalidate an otherwise usable saved pack. */
export function declaresPiPredecessor(candidate: ProviderPackIdentity, priorDigest: string): boolean {
  const payload = candidate.payload;
  const entries = (payload as { predecessors?: unknown }).predecessors;
  const runtime = payload.pi_rpc?.runtime.sha256;
  if (!runtime || !Array.isArray(entries) || !entries.length || candidate.digest === priorDigest) return false;
  const seen = new Set<string>();
  for (const entry of entries) {
    if (!entry || typeof entry !== "object" || Object.keys(entry).sort().join() !== "digest,piRuntimeSha256" ||
        typeof entry.digest !== "string" || !/^sha256:[a-f0-9]{64}$/.test(entry.digest) || entry.piRuntimeSha256 !== runtime ||
        seen.has(entry.digest)) return false;
    seen.add(entry.digest);
  }
  return seen.has(priorDigest);
}

/** The original authority has already passed the saved binding and digest checks. */
export function piPredecessorLink(previous: ProviderPackIdentity, launch: ColdPiLaunch<ProviderPackIdentity>): PiPackPredecessor | undefined {
  const { candidate, sourceRunId, runId, receipt } = launch;
  const proxy = providerPackProxy(previous.payload);
  if (sourceRunId === runId || !sourceRunId || !runId || !proxy || previous.digest !== receipt.providerPackDigest ||
      previous.payload.runnerSourceRevision !== receipt.sourceRevision ||
      canonicalProviderPackJson({ ...proxy, providerPackDigest: previous.digest, sourceRevision: previous.payload.runnerSourceRevision }) !== canonicalProviderPackJson(receipt) ||
      !declaresPiPredecessor(candidate, previous.digest) || previous.schema !== candidate.schema ||
      canonicalProviderPackJson(previous.payload.target) !== canonicalProviderPackJson(candidate.payload.target) ||
      previous.payload.pi_rpc?.runtime.sha256 !== candidate.payload.pi_rpc?.runtime.sha256) return undefined;
  return { runId: sourceRunId, providerPackDigest: previous.digest, successorDigest: candidate.digest };
}

/** Never consult the task's environment or take a default pack as an upgrade request. */
export async function readColdPiLaunch<T extends ProviderPackIdentity>(input: {
  db: Db; binding: ProviderPackBinding; runId: string; sourceRunId: string; issueId: string;
  environmentId?: string | null; configuredRoot?: string | null;
  current: () => T; verify: (root: string) => Promise<T>;
}): Promise<ColdPiLaunch<T> | undefined> {
  const { binding, runId, sourceRunId, configuredRoot } = input;
  if (!configuredRoot || !input.environmentId || runId === sourceRunId) return;
  try {
    const mapped = providerPackPathForEnvironment(input.environmentId, {
      PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT: process.env.PAPERCLIP_RUNNER_REMOTE_PROVIDER_PACK_PATH_BY_ENVIRONMENT,
    });
    if (mapped !== configuredRoot) return;
    const candidate = input.current();
    if (!Object.hasOwn(candidate.payload, "predecessors")) return;
    const [prior] = await input.db.select({ receipt: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmission'`,
      state: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'nativeProviderPackAdmissionState'` }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, binding.companyId), eq(heartbeatRuns.id, sourceRunId), eq(heartbeatRuns.agentId, binding.agentId),
      eq(heartbeatRuns.nativeIssueId, input.issueId), eq(heartbeatRuns.nativeSessionId, binding.sessionId),
      eq(heartbeatRuns.runtimeMode, "native"), eq(heartbeatRuns.driverKind, "pi_rpc")));
    if (!prior) return;
    const receipt = verifiedProviderPackAdmissionReceipt({ ...binding, runId: sourceRunId, ...prior });
    if (!receipt || !declaresPiPredecessor(candidate, receipt.providerPackDigest)) return;
    const verified = await input.verify(mapped);
    if (verified.digest !== candidate.digest) return;
    return { runId, sourceRunId, receipt, candidate: verified };
  } catch {
    // This is an optional successor, not an alternative to the retained launch's own verification.
    return;
  }
}
