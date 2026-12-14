import { randomUUID } from "node:crypto";
import { and, eq, gt, isNotNull, or, sql } from "drizzle-orm";
import { checkpointDb, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { AdapterExecutionTarget, SandboxLeaseAcquisition } from "@paperclipai/adapter-utils/execution-target";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";

export const NATIVE_RUNNER_RETIREMENT_SCHEMA = "paperclip.native-runner-retirement.v1";

/** One Runner process: the launch marker's nonce, the Runner instance id and the
 * pid the marker names, with the process-start fingerprint when the sandbox has one. */
export type NativeRunnerIncarnation = {
  runnerInstanceId: string;
  nonce: string;
  pid: number;
  processStartFingerprint: string | null;
  markerPath: string;
};

/** The current owner of a run's coordinator row, as its journal writer holds it. */
export type NativeRunnerRetirementOwner = {
  companyId: string;
  issueId: string;
  authorityRunId: string;
  bootId: string;
  generation: number;
  leaseOwner: string;
};

// A sandbox Runner's incarnation is known where it was launched or verified for
// reattachment. Keyed by the execution target those steps and the transport share.
const incarnations = new WeakMap<AdapterExecutionTarget, NativeRunnerIncarnation>();

export function rememberNativeRunnerIncarnation(target: AdapterExecutionTarget, incarnation: NativeRunnerIncarnation) {
  if (target.kind === "remote") incarnations.set(target, { ...incarnation });
}

export function nativeRunnerIncarnation(target: AdapterExecutionTarget | null | undefined): NativeRunnerIncarnation | null {
  return target ? incarnations.get(target) ?? null : null;
}

/**
 * The owner commits that it stops this Runner incarnation. One statement on the
 * coordinator row and nothing else; its own WHERE names the owner's boot,
 * generation and lease owner, and the lease is judged by the database clock.
 * A run that already has its result, still at this owner's boot and
 * generation, needs no lease: no restart claim can take it over, and its warm
 * Runner is closed after the lease was released. False (zero rows) means this
 * controller no longer owns the run: it must not signal the Runner.
 */
export async function retireNativeRunnerIncarnation(db: Db, owner: NativeRunnerRetirementOwner,
  runnerInstanceId: string, incarnation: NativeRunnerIncarnation | null): Promise<boolean> {
  const decision = {
    schema: NATIVE_RUNNER_RETIREMENT_SCHEMA,
    disposition: "retire",
    commandId: randomUUID(),
    runnerInstanceId,
    incarnation: incarnation && { nonce: incarnation.nonce, pid: incarnation.pid,
      processStartFingerprint: incarnation.processStartFingerprint, markerPath: incarnation.markerPath },
    controllerBootId: owner.bootId,
    controllerGeneration: owner.generation,
    leaseOwner: owner.leaseOwner,
  };
  const retired = await checkpointDb(db).update(nativeRunFinalizations)
    .set({ runnerRetirement: sql`jsonb_build_object('retiredAt', clock_timestamp()) || ${JSON.stringify(decision)}::jsonb` })
    .where(and(
      eq(nativeRunFinalizations.companyId, owner.companyId),
      eq(nativeRunFinalizations.issueId, owner.issueId),
      eq(nativeRunFinalizations.runId, owner.authorityRunId),
      eq(nativeRunFinalizations.controllerBootId, owner.bootId),
      eq(nativeRunFinalizations.controllerGeneration, owner.generation),
      or(
        and(eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner), gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`)),
        isNotNull(nativeRunFinalizations.resultId),
      ),
    ))
    .returning({ runId: nativeRunFinalizations.runId });
  return retired.length === 1;
}

/** An owner's retirement of the run's current Runner incarnation. A recorded
 * exit stays with it until a new incarnation is bound to the run. */
export type NativeRetiredRunner = {
  commandId: string;
  runnerInstanceId: string;
  incarnation: Omit<NativeRunnerIncarnation, "runnerInstanceId"> | null;
  /** A successor already proved this incarnation exited; nothing is stopped again. */
  stopEvidence?: NativeRetiredRunnerStopEvidence;
};

/** Reads the retirement of this Runner instance from a coordinator row, with its recorded exit if any. */
export function readNativeRunnerRetirement(value: unknown, runnerInstanceId: string | null | undefined): NativeRetiredRunner | null {
  const retirement = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : null;
  if (!retirement || retirement.schema !== NATIVE_RUNNER_RETIREMENT_SCHEMA || retirement.disposition !== "retire"
    || typeof retirement.commandId !== "string"
    || typeof retirement.runnerInstanceId !== "string" || retirement.runnerInstanceId !== runnerInstanceId) return null;
  // A stop time without readable evidence proves nothing: that incarnation is stopped again.
  const stopEvidence = retirement.stoppedAt != null && retirement.stopEvidence && typeof retirement.stopEvidence === "object"
    && typeof (retirement.stopEvidence as Record<string, unknown>).kind === "string"
    ? retirement.stopEvidence as NativeRetiredRunnerStopEvidence : undefined;
  const incarnation = retirement.incarnation && typeof retirement.incarnation === "object"
    ? retirement.incarnation as Record<string, unknown> : null;
  return {
    commandId: retirement.commandId,
    runnerInstanceId: retirement.runnerInstanceId,
    incarnation: incarnation && typeof incarnation.nonce === "string" && Number.isSafeInteger(incarnation.pid)
      && typeof incarnation.markerPath === "string" ? {
        nonce: incarnation.nonce, pid: incarnation.pid as number, markerPath: incarnation.markerPath,
        processStartFingerprint: typeof incarnation.processStartFingerprint === "string" ? incarnation.processStartFingerprint : null,
      } : null,
    ...(stopEvidence ? { stopEvidence } : {}),
  };
}

/**
 * Runs in the sandbox with node: argv is marker path, nonce, Runner id, pid and
 * the process-start fingerprint (may be empty). It acts only on that exact
 * process: the fingerprint (boot id and start ticks) when there is one, else the
 * marker and the command line must still name it. Prints `not_running` or
 * `stopped` and exits 0 once that process is gone; exits 5 when it outlived
 * SIGKILL, 46 when its identity cannot be read.
 */
const RETIRED_REMOTE_RUNNER_STOP_SCRIPT = String.raw`
const fs = require("node:fs");
const [marker, nonce, runnerId, pidText, fingerprint] = process.argv.slice(1);
if (!/^[1-9][0-9]*$/.test(pidText || "")) process.exit(46);
const pid = Number(pidText);
const pause = new Int32Array(new SharedArrayBuffer(4));
function generation() {
  let stat;
  try { stat = fs.readFileSync("/proc/" + pid + "/stat", "utf8"); }
  catch (error) { return error.code === "ENOENT" ? "gone" : null; }
  const end = stat.lastIndexOf(") ");
  const fields = stat.slice(end + 2).trim().split(/\s+/);
  if (end < 0 || ["Z", "X", "x"].includes(fields[0])) return "gone";
  try { return "linux:" + fs.readFileSync("/proc/sys/kernel/random/boot_id", "utf8").trim() + ":" + fields[19]; }
  catch { return null; }
}
function namedByMarker() {
  try { const [n, p, , r] = fs.readFileSync(marker, "utf8").split("\n"); return n === nonce && p === pidText && r === runnerId; }
  catch { return false; }
}
function namedByCommand() {
  try { const args = fs.readFileSync("/proc/" + pid + "/cmdline", "utf8").split("\0"); return args.includes("--runner-id") && args.includes(runnerId); }
  catch { return false; }
}
function running() {
  const current = generation();
  if (current === "gone") return false;
  if (fingerprint) return current === null ? null : current === fingerprint;
  try { process.kill(pid, 0); } catch (error) { return error.code === "ESRCH" ? false : null; }
  return namedByMarker() && namedByCommand() ? true : null;
}
let state = running();
if (state === false) { process.stdout.write("not_running"); process.exit(0); }
if (state === null) process.exit(46);
try { process.kill(pid, "SIGKILL"); } catch (error) { if (error.code !== "ESRCH") process.exit(46); }
const until = Date.now() + 10000;
for (;;) {
  state = running();
  if (state === false) { process.stdout.write("stopped"); process.exit(0); }
  if (Date.now() >= until) process.exit(state === null ? 46 : 5);
  Atomics.wait(pause, 0, 0, 100);
}
`;

/**
 * Runs in the sandbox with node: argv is the Runner id. For a retirement that names
 * no incarnation (its launch never reported the Runner's identity), it finds every
 * process whose command line carries `--runner-id <that id>`, as each Runner is
 * launched. Prints `not_running` when there is none, or `stopped` once every one
 * it found is gone after SIGKILL, and exits 0; exits 5 when one survived,
 * 46 when the process table cannot be read.
 */
const RETIRED_REMOTE_RUNNER_INSTANCE_STOP_SCRIPT = String.raw`
const fs = require("node:fs");
const runnerId = process.argv[1] || "";
if (!runnerId) process.exit(46);
const pause = new Int32Array(new SharedArrayBuffer(4));
function named() {
  let entries;
  try { entries = fs.readdirSync("/proc"); } catch { return null; }
  const pids = [];
  for (const entry of entries) {
    if (!/^[1-9][0-9]*$/.test(entry) || Number(entry) === process.pid) continue;
    let args;
    try { args = fs.readFileSync("/proc/" + entry + "/cmdline", "utf8").split("\0"); } catch { continue; }
    const at = args.indexOf("--runner-id");
    if (at >= 0 && args[at + 1] === runnerId) pids.push(Number(entry));
  }
  return pids;
}
let pids = named();
if (pids === null) process.exit(46);
if (pids.length === 0) { process.stdout.write("not_running"); process.exit(0); }
for (const pid of pids) { try { process.kill(pid, "SIGKILL"); } catch (error) { if (error.code !== "ESRCH") process.exit(46); } }
const until = Date.now() + 10000;
for (;;) {
  pids = named();
  if (pids === null) process.exit(46);
  if (pids.length === 0) { process.stdout.write("stopped"); process.exit(0); }
  if (Date.now() >= until) process.exit(5);
  Atomics.wait(pause, 0, 0, 100);
}
`;

export type NativeRetiredRunnerStopEvidence =
  | { kind: "process_exit"; observed: "not_running" | "stopped"; nonce: string; pid: number }
  | { kind: "instance_exit"; observed: "not_running" | "stopped"; runnerInstanceId: string }
  | { kind: "sandbox_restarted"; restartKey: string }
  | { kind: "sandbox_replaced"; previousProviderLeaseId: string | null; reason: string }
  | { kind: "sandbox_terminated"; providerLeaseId: string; state: "stopped" | "destroyed" };

/**
 * Evidence that a retired incarnation can no longer run. The product's own
 * proofs come first: an unhandled sandbox restart (the receipt that sends a
 * reattachment to the dead-Runner path) or a replacement for a sandbox that is
 * gone. Otherwise the exact process is stopped in the sandbox and its exit read.
 */
export async function stopRetiredRemoteRunner(input: {
  runner: CommandManagedRuntimeRunner | undefined;
  retired: NativeRetiredRunner;
  sandboxRestartKey?: string;
  sandboxLeaseAcquisition?: SandboxLeaseAcquisition | null;
}): Promise<NativeRetiredRunnerStopEvidence | null> {
  if (input.sandboxRestartKey) return { kind: "sandbox_restarted", restartKey: input.sandboxRestartKey };
  const acquisition = input.sandboxLeaseAcquisition;
  if (acquisition?.outcome === "replacement" && (acquisition.reason === "not_found" || acquisition.reason === "expired")) {
    return { kind: "sandbox_replaced", previousProviderLeaseId: acquisition.previousProviderLeaseId ?? null, reason: acquisition.reason };
  }
  const incarnation = input.retired.incarnation;
  if (!input.runner || !incarnation) return null;
  const result = await input.runner.execute({
    command: "sh",
    args: ["-c", 'exec node -e "$1" "$2" "$3" "$4" "$5" "$6"', "paperclip-runner-retired-stop",
      RETIRED_REMOTE_RUNNER_STOP_SCRIPT, incarnation.markerPath, incarnation.nonce, input.retired.runnerInstanceId,
      String(incarnation.pid), incarnation.processStartFingerprint ?? ""],
    bypassSession: true,
    timeoutMs: 20_000,
  }).catch(() => null);
  const observed = result?.stdout.trim();
  if (result?.exitCode !== 0 || result.timedOut || (observed !== "not_running" && observed !== "stopped")) return null;
  return { kind: "process_exit", observed, nonce: incarnation.nonce, pid: incarnation.pid };
}

/**
 * Evidence for a retirement that names no incarnation: its launch failed before the
 * controller read the Runner's identity (for example a launch refused before it
 * reached the sandbox), so no exact process can be named. Every process launched as
 * that Runner instance is stopped, or none exists. Only for that case: a retirement
 * with an incarnation is stopped by its exact process.
 */
export async function stopRetiredRemoteRunnerInstance(input: {
  runner: CommandManagedRuntimeRunner;
  retired: NativeRetiredRunner;
}): Promise<NativeRetiredRunnerStopEvidence | null> {
  if (input.retired.incarnation) return null;
  const result = await input.runner.execute({
    command: "sh",
    args: ["-c", 'exec node -e "$1" "$2"', "paperclip-runner-retired-instance-stop",
      RETIRED_REMOTE_RUNNER_INSTANCE_STOP_SCRIPT, input.retired.runnerInstanceId],
    bypassSession: true,
    timeoutMs: 20_000,
  }).catch(() => null);
  const observed = result?.stdout.trim();
  if (result?.exitCode !== 0 || result.timedOut || (observed !== "not_running" && observed !== "stopped")) return null;
  return { kind: "instance_exit", observed, runnerInstanceId: input.retired.runnerInstanceId };
}

/** A new incarnation is bound to the run: the retirement of the old one has served its purpose.
 * Ends only that exact, exit-proven retirement under the current claim. */
export async function supersedeNativeRunnerRetirement(db: Db, owner: Omit<NativeRunnerRetirementOwner, "authorityRunId"> & { runId: string },
  commandId: string): Promise<boolean> {
  const cleared = await db.update(nativeRunFinalizations).set({ runnerRetirement: null }).where(and(
    eq(nativeRunFinalizations.companyId, owner.companyId),
    eq(nativeRunFinalizations.issueId, owner.issueId),
    eq(nativeRunFinalizations.runId, owner.runId),
    eq(nativeRunFinalizations.controllerBootId, owner.bootId),
    eq(nativeRunFinalizations.controllerGeneration, owner.generation),
    eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner),
    gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
    sql`${nativeRunFinalizations.runnerRetirement}->>'commandId' = ${commandId}`,
    sql`${nativeRunFinalizations.runnerRetirement}->'stoppedAt' is not null`,
  )).returning({ runId: nativeRunFinalizations.runId });
  return cleared.length === 1;
}

/**
 * The provider observed that the exact sandbox of a reattach claim has stopped or
 * been destroyed, so its retired Runner cannot run. Record that as the exit under
 * the claim before the reattachment fails as before; the next claim carries it.
 */
export async function recordRetiredRunnerSandboxTerminated(db: Db, input: {
  claim: { leaseOwner: string; controllerGeneration: number; retiredRunner?: NativeRetiredRunner };
  bootId: string; companyId: string; issueId: string; runId: string;
  terminated: { providerLeaseId: string; state: "stopped" | "destroyed" };
}): Promise<boolean> {
  const retired = input.claim.retiredRunner;
  if (!retired || retired.stopEvidence) return false;
  return recordNativeRunnerRetirementStopped(db, { companyId: input.companyId, issueId: input.issueId, runId: input.runId,
    bootId: input.bootId, generation: input.claim.controllerGeneration, leaseOwner: input.claim.leaseOwner },
  retired.commandId, { kind: "sandbox_terminated", providerLeaseId: input.terminated.providerLeaseId, state: input.terminated.state });
}

/** The successor records the exit under its own claim; zero rows means it lost the run. */
export async function recordNativeRunnerRetirementStopped(db: Db, owner: Omit<NativeRunnerRetirementOwner, "authorityRunId"> & { runId: string },
  commandId: string, evidence: NativeRetiredRunnerStopEvidence): Promise<boolean> {
  const stopped = await db.update(nativeRunFinalizations)
    .set({ runnerRetirement: sql`${nativeRunFinalizations.runnerRetirement} || jsonb_build_object('stoppedAt', clock_timestamp())
      || ${JSON.stringify({ stopEvidence: evidence, stoppedBy: { controllerBootId: owner.bootId,
        controllerGeneration: owner.generation, leaseOwner: owner.leaseOwner } })}::jsonb` })
    .where(and(
      eq(nativeRunFinalizations.companyId, owner.companyId),
      eq(nativeRunFinalizations.issueId, owner.issueId),
      eq(nativeRunFinalizations.runId, owner.runId),
      eq(nativeRunFinalizations.controllerBootId, owner.bootId),
      eq(nativeRunFinalizations.controllerGeneration, owner.generation),
      eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`),
      sql`${nativeRunFinalizations.runnerRetirement}->>'commandId' = ${commandId}`,
      sql`${nativeRunFinalizations.runnerRetirement}->'stoppedAt' is null`,
    ))
    .returning({ runId: nativeRunFinalizations.runId });
  return stopped.length === 1;
}
