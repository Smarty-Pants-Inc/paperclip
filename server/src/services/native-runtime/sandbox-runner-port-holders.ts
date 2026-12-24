import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import { activityLog, environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";
import { persistActivity } from "../activity-log.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { NativePredecessorRetirementUnprovenError } from "./predecessor-retirement.js";
import { REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT } from "./remote-runner-recovery-diagnostics.js";

export const SANDBOX_RUNNER_HOLDER_LIST_SCRIPT = [
  "set -eu",
  'root=$1; own=$2; shift 2',
  'if test -d "$root/sessions" && test ! -L "$root/sessions"; then',
  'for session in "$root"/sessions/*; do',
  '  test -d "$session" && test ! -L "$session" || continue',
  '  case "${session##*/}" in *.*) continue;; esac',
  '  test "$session" = "$own" && continue',
  '  identity="$session/runner/runner-process.identity"',
  '  test -f "$identity" && test ! -L "$identity" || continue',
  '  set -- "$@" "$identity"',
  "done",
  "fi",
  // One Node process; the holder check and session inspection already require Node in the sandbox.
  "exec node -e '",
  'const fs=require("fs"),path=require("path"),hash=require("crypto").createHash("sha256");let count=0;',
  'for(const identity of process.argv.slice(1)){',
  'let rawIdentity="",encodedIdentity="";try{const bytes=fs.readFileSync(identity);rawIdentity=bytes.toString("utf8");encodedIdentity=bytes.toString("base64")}catch{}',
  'const identityParts=rawIdentity.trim().split("\\n");const pid=Number(identityParts[1]||"0");let program="unknown";',
  'if(Number.isSafeInteger(pid)&&pid>0){for(const source of ["/proc/"+pid+"/cmdline","/proc/"+pid+"/comm"]){try{',
  'const raw=source.endsWith("cmdline")?fs.readFileSync(source).toString("utf8").split("\\0")[0]:fs.readFileSync(source).toString("utf8").trim();',
  'const base=path.basename(raw||"");if(/^[A-Za-z0-9._-]{1,64}$/.test(base)){program=base;break}}catch{}}}',
  'const statePath=path.join(path.dirname(identity),"runner-state.json");let raw,state=null;',
  'try{if(fs.lstatSync(statePath).isFile())raw=fs.readFileSync(statePath)}catch{}',
  'try{const v=JSON.parse(raw?.toString("utf8")||"");if(v&&typeof v==="object"&&!Array.isArray(v))state=v}catch{}',
  'const compact=state&&{runId:typeof state.runId==="string"?(state.runId.length<=36?state.runId:"invalid-run-id"):undefined,',
  'runnerInstanceId:typeof state.runnerInstanceId==="string"?state.runnerInstanceId:undefined,',
  'environmentLeaseId:typeof state.environmentLeaseId==="string"&&state.environmentLeaseId.length<=64?state.environmentLeaseId:undefined,',
  'outbox:Array.isArray(state.outbox)?(state.outbox.length?[true]:[]):undefined,',
  'pendingTerminalDelivery:state.pendingTerminalDelivery===null?null:true,',
  'pendingProviderCleanup:state.pendingProviderCleanup==null?undefined:true,warmTransition:state.warmTransition==null?undefined:true};',
  'const encodedState=compact?Buffer.from(JSON.stringify(compact)).toString("base64"):"";',
  'const row=identity+"\\t"+encodedIdentity+"\\t"+encodedState+"\\t"+program+"\\n";hash.update(row);process.stdout.write(row);count++;',
  '}',
  'process.stdout.write("END\\t"+count+"\\t"+hash.digest("hex")+"\\n");',
  "' -- \"$@\"",
].join("\n");

const RETIRABLE_HOLDER_RUN_STATUSES = new Set(["succeeded", "failed", "cancelled", "timed_out", "interrupted"]);
const RUN_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export type SandboxRunnerHolder = {
  identityPath: string;
  nonce: string;
  pid: number;
  runnerInstanceId: string;
  processStartFingerprint: string | null;
  runId: string | null;
  program: string;
  environmentLeaseId: string | null;
  idle: boolean;
};

function decode(value: string | undefined): string | null {
  if (!value) return null;
  try { return Buffer.from(value, "base64").toString("utf8"); } catch { return null; }
}

function parseObject(value: string | null): Record<string, unknown> | null {
  if (!value) return null;
  try {
    const parsed: unknown = JSON.parse(value);
    return parsed !== null && typeof parsed === "object" && !Array.isArray(parsed) ? parsed as Record<string, unknown> : null;
  } catch { return null; }
}

export function parseSandboxRunnerHolders(stdout: string): SandboxRunnerHolder[] {
  const holders: SandboxRunnerHolder[] = [];
  for (const line of stdout.split("\n")) {
    const [identityPath, encodedIdentity, encodedState, rawProgram] = line.split("\t");
    const identity = decode(encodedIdentity)?.trim().split("\n");
    if (!identityPath || !identity) continue;
    const [nonce, rawPid, startedAt, runnerInstanceId, fingerprint] = identity;
    const pid = Number(rawPid);
    if (!nonce || !/^[a-zA-Z0-9_-]+$/.test(nonce) || !Number.isSafeInteger(pid) || pid <= 0 || !startedAt
      || !runnerInstanceId || (fingerprint !== undefined && !/^linux:[0-9a-f-]+:[0-9]+$/.test(fingerprint))) continue;
    const state = parseObject(decode(encodedState));
    const runId = typeof state?.runId === "string" && state.runnerInstanceId === runnerInstanceId ? state.runId : null;
    const program = rawProgram && /^[A-Za-z0-9._-]{1,64}$/.test(rawProgram) ? rawProgram : "unknown";
    const environmentLeaseId = typeof state?.environmentLeaseId === "string"
      && /^[A-Za-z0-9._:-]{1,64}$/.test(state.environmentLeaseId) ? state.environmentLeaseId : null;
    const idle = state !== null && Array.isArray(state.outbox) && state.outbox.length === 0
      && state.pendingTerminalDelivery === null && state.pendingProviderCleanup == null && state.warmTransition == null;
    holders.push({ identityPath, nonce, pid, runnerInstanceId, processStartFingerprint: fingerprint ?? null, runId, program,
      environmentLeaseId, idle });
  }
  return holders;
}

type HolderProbe = "alive" | "gone" | "unproven";

async function checkHolder(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder, label: string,
  signal?: "TERM" | "KILL"): Promise<number | null> {
  const result = await runner.execute({
    command: "sh",
    args: ["-c", REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT + (signal ? '; kill -"$6" "$pid"' : ""),
      label, holder.identityPath, holder.nonce, holder.runnerInstanceId, String(holder.pid),
      holder.processStartFingerprint ?? "", ...(signal ? [signal] : [])],
    bypassSession: true,
    timeoutMs: 10_000,
  }).catch(() => null);
  return !result || result.timedOut ? null : result.exitCode;
}

async function probeHolder(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder,
  signal?: "TERM" | "KILL"): Promise<HolderProbe> {
  const exitCode = await checkHolder(runner, holder, "paperclip-runner-port-holder-check", signal);
  if (exitCode === 0) return "alive";
  if (exitCode === 45 || exitCode === 47) return "gone";
  return "unproven";
}

// One sandbox command for every holder. A finished session's Runner has no
// process left, so its pid has no /proc entry and needs no full check; only a
// pid that still exists runs the per-holder check script. Each holder's exit
// code is printed in order, so the cost is one command, not one per session.
export const SANDBOX_RUNNER_HOLDER_BATCH_CHECK_SCRIPT = [
  "set -u",
  'check=$1; shift',
  'while test $# -ge 5; do',
  '  if test -d /proc/self && test -n "$4" && test ! -e "/proc/$4" && ! kill -0 "$4" 2>/dev/null; then code=45',
  '  else code=0; sh -c "$check" paperclip-runner-port-holder-check "$1" "$2" "$3" "$4" "$5" || code=$?; fi',
  '  printf "%s\\n" "$code"; shift 5',
  "done",
  'printf "END\\n"',
].join("\n");

async function probeHolders(runner: CommandManagedRuntimeRunner, holders: SandboxRunnerHolder[]) {
  if (!holders.length) return [];
  // One holder is one command either way.
  if (holders.length === 1) return [await probeHolder(runner, holders[0]!)];
  const result = await runner.execute({
    command: "sh",
    args: ["-c", SANDBOX_RUNNER_HOLDER_BATCH_CHECK_SCRIPT, "paperclip-runner-port-holder-batch", REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT,
      ...holders.flatMap(holder => [holder.identityPath, holder.nonce, holder.runnerInstanceId, String(holder.pid),
        holder.processStartFingerprint ?? ""])],
    bypassSession: true,
    timeoutMs: 15_000,
  }).catch(() => null);
  const lines = result && !result.timedOut && result.exitCode === 0 ? result.stdout.split("\n") : [];
  if (lines.length !== holders.length + 2 || lines[holders.length] !== "END") return null;
  return lines.slice(0, holders.length).map((code): HolderProbe => code === "0" ? "alive"
    : code === "45" || code === "47" ? "gone" : "unproven");
}

async function listSandboxRunnerHolders(runner: CommandManagedRuntimeRunner, runtimeRoot: string, ownSessionRoot: string) {
  const listed = await runner.execute({
    command: "sh",
    args: ["-c", SANDBOX_RUNNER_HOLDER_LIST_SCRIPT, "paperclip-runner-port-holders", runtimeRoot, ownSessionRoot],
    bypassSession: true,
    timeoutMs: 15_000,
  }).catch(() => null);
  if (!listed || listed.exitCode !== 0 || listed.timedOut) return { listed, holders: null };
  const endIndex = listed.stdout.lastIndexOf("\n", listed.stdout.length - 2) + 1;
  const rows = listed.stdout.slice(0, endIndex);
  const end = /^END\t(0|[1-9][0-9]*)\t([0-9a-f]{64})\n$/.exec(listed.stdout.slice(endIndex));
  const complete = end !== null && Number(end[1]) === (rows.match(/\n/g)?.length ?? 0)
    && createHash("sha256").update(rows).digest("hex") === end[2];
  return { listed, holders: complete ? parseSandboxRunnerHolders(rows) : null };
}

const BOOT_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/;

type RunnerStart = { holder: SandboxRunnerHolder; boot: string; ticks: bigint };

/**
 * Every Runner recorded under `runtimeRoot` with the boot and clock tick it started on
 * (`linux:<boot id>:<start ticks>` in its identity), and the sandbox's current boot. Null when the
 * record cannot be read whole, names no Runner, or names one whose start it does not carry.
 */
async function readRunnerStarts(runner: CommandManagedRuntimeRunner, runtimeRoot: string, allowEmpty = false): Promise<{ starts: RunnerStart[]; current: string } | null> {
  const listed = await runner.execute({
    command: "sh",
    args: ["-c", SANDBOX_RUNNER_HOLDER_LIST_SCRIPT, "paperclip-runner-boot-proof", runtimeRoot, ""],
    bypassSession: true,
    timeoutMs: 15_000,
  }).catch(() => null);
  if (!listed || listed.exitCode !== 0 || listed.timedOut) return null;
  const endIndex = listed.stdout.lastIndexOf("\n", listed.stdout.length - 2) + 1;
  const rows = listed.stdout.slice(0, endIndex);
  const end = /^END\t(0|[1-9][0-9]*)\t([0-9a-f]{64})\n$/.exec(listed.stdout.slice(endIndex));
  const count = rows.match(/\n/g)?.length ?? 0;
  if (!end || Number(end[1]) !== count || createHash("sha256").update(rows).digest("hex") !== end[2]) return null;
  // A row that does not parse is a Runner whose start this cannot read: it proves nothing.
  const holders = parseSandboxRunnerHolders(rows);
  if ((!allowEmpty && holders.length === 0) || holders.length !== count) return null;
  const boot = await runner.execute({ command: "cat", args: ["/proc/sys/kernel/random/boot_id"], bypassSession: true, timeoutMs: 10_000 })
    .catch(() => null);
  const current = boot && !boot.timedOut && boot.exitCode === 0 ? boot.stdout.trim().toLowerCase() : "";
  if (!BOOT_ID_PATTERN.test(current)) return null;
  const starts: RunnerStart[] = [];
  for (const holder of holders) {
    const started = /^linux:([^:]+):([0-9]+)$/.exec(holder.processStartFingerprint ?? "");
    const bootId = started?.[1]?.toLowerCase() ?? "";
    if (!started || !BOOT_ID_PATTERN.test(bootId)) return null;
    starts.push({ holder, boot: bootId, ticks: BigInt(started[2]!) });
  }
  return { starts, current };
}

/**
 * Whether this sandbox has booted again since every Runner recorded under `runtimeRoot` started. A new
 * boot ends each of those Runners and every process they or their tools started, whatever a resume
 * brings back. False when the record cannot be read whole, names no Runner, or names one without a boot
 * or on the current boot: then a Runner, or a tool it started, may still be writing the files.
 */
export async function sandboxRunnersEndedByNewBoot(runner: CommandManagedRuntimeRunner, runtimeRoot: string,
  expected?: CheckedIdleRunner & { missing: boolean }): Promise<boolean> {
  const read = await readRunnerStarts(runner, runtimeRoot, expected?.missing);
  if (!read || !read.starts.every(start => start.boot !== read.current)) return false;
  if (!expected) return true;
  // Fork: the idle close belongs to one exact predecessor, never to a
  // different Runner merely because its marker survived a reboot.
  const match = read.starts.find(({ holder }) => holder.identityPath === expected.identityPath)?.holder;
  if (!expected.missing) return Boolean(match && match.idle && match.runId === expected.runId && match.nonce === expected.nonce
    && match.runnerInstanceId === expected.runnerInstanceId && match.pid === expected.pid
    && match.processStartFingerprint === expected.processStartFingerprint);
  // A marker missing on the *second* probe still has a checked start on
  // the first probe of this acquisition. Require a different boot and prove
  // the path stayed absent, not inaccessible, replaced or a dangling link.
  const boot = /^linux:([^:]+):[0-9]+$/.exec(expected.processStartFingerprint)?.[1]?.toLowerCase();
  if (match || !boot || !BOOT_ID_PATTERN.test(boot) || boot === read.current) return false;
  const absent = await runner.execute({ command: "sh", args: ["-c",
    'd=${1%/*}; test -d "$d" && test ! -L "$d" && test -r "$d" && test -x "$d" && test ! -L "$1" && test ! -e "$1"',
    "paperclip-runner-marker-absent", expected.identityPath], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  return absent?.exitCode === 0 && !absent.timedOut;
}

export type CheckedIdleRunner = Omit<SandboxRunnerHolder, "idle" | "runId" | "processStartFingerprint"> & {
  runId: string; processStartFingerprint: string;
};

const ENDED_RUN_STATUSES = ["succeeded", "failed", "cancelled", "timed_out", "interrupted"];
const LINEAGE_REAPED_ACTION = "native.runner_lineage_reaped";

// A verified reap removes the journal it read. The journal is first copied beside it, so the proof can be shown
// again when the reap's reply is lost; a copy that cannot be made stops the reap (exit 97).
const LINEAGE_REAP_SCRIPT = [
  'binary=$1 state=$2 pid=$3 kept=$4',
  'if [ -f "$state/process-lineage/writer-$pid.json" ]; then',
  '  rm -rf "$kept.tmp" && mkdir -p "$kept.tmp" && cp -Rp "$state/process-lineage" "$kept.tmp/" && rm -rf "$kept" && mv "$kept.tmp" "$kept" || exit 97',
  'fi',
  'exec "$binary" reap-lineage --state-dir "$state" --runner-pid "$pid" --grace-ms 1000 --deadline-ms 5000',
].join("\n");
// The same reap on a fresh copy of the kept journal: it reads the process table again and stops any recorded
// process still there, so it proves the lineage gone now. The kept copy itself is never consumed.
const LINEAGE_REPLAY_SCRIPT = [
  'binary=$1 kept=$2 pid=$3',
  '[ -f "$kept/process-lineage/writer-$pid.json" ] || exit 98',
  'rm -rf "$kept.replay" && mkdir -p "$kept.replay" && cp -Rp "$kept/process-lineage" "$kept.replay/" || exit 97',
  'exec "$binary" reap-lineage --state-dir "$kept.replay" --runner-pid "$pid" --grace-ms 1000 --deadline-ms 5000',
].join("\n");

type LineageReap = { verified: boolean; reason: unknown; journals: unknown; signalled: unknown; remaining: number[] };

// The reasons runnerd's reap-lineage reports (runner-core process_lineage/journal.rs). The report comes from the
// sandbox, so the log keeps only these names and process ids: any other text is logged as "unrecognized".
const LINEAGE_REAP_REASONS = new Set(["journal_unavailable", "runner_alive", "journal_unreadable", "process_table_unreadable",
  "unattributed_orphan", "processes_remain"]);
const reapReasonForLog = (reason: unknown) => reason === undefined || reason === null ? null
  : typeof reason === "string" && LINEAGE_REAP_REASONS.has(reason) ? reason : "unrecognized";
const countForRecord = (count: unknown) => Number.isSafeInteger(count) && (count as number) >= 0 ? count as number : null;

async function reapLineage(runner: CommandManagedRuntimeRunner, script: string, args: string[], label = "paperclip-runner-lineage-reap"): Promise<LineageReap | null> {
  const reaped = await runner.execute({ command: "sh", args: ["-c", script, label, ...args],
    bypassSession: true, timeoutMs: 15_000 }).catch(() => null);
  if (!reaped || reaped.timedOut) return null;
  // A refusal exits non-zero but still prints its report.
  let report: { verified?: unknown; reason?: unknown; journals?: unknown; signalled?: unknown; remaining?: unknown } | null = null;
  try { report = JSON.parse(reaped.stdout.trim().split("\n").pop() ?? ""); } catch { return null; }
  return report && typeof report === "object" ? { verified: reaped.exitCode === 0 && report.verified === true, reason: report.reason,
    journals: report.journals, signalled: report.signalled,
    remaining: Array.isArray(report.remaining)
      ? report.remaining.filter((pid): pid is number => Number.isSafeInteger(pid) && (pid as number) > 0).slice(0, 32) : [] } : null;
}

// A successful reap consumes its input before the idle save can fail. As
// for a lost reply, retain the journal and run the verifier again, never
// infer that the box is still idle from a previous successful report.
export async function reapIdlePredecessor(runner: CommandManagedRuntimeRunner, input: {
  binary: string; state: string; marker: string; pid: number; runId: string; providerLeaseId: string;
}) {
  const { binary, state, marker, pid, runId, providerLeaseId } = input;
  const key = createHash("sha256").update(JSON.stringify([state, providerLeaseId, runId, marker])).digest("hex");
  const kept = posix.join(state, "process-lineage-reaped", `idle-${key}`);
  const result = await reapLineage(runner, LINEAGE_REAP_SCRIPT, [binary, state, String(pid), kept], "paperclip-runner-predecessor-reap");
  if (!result || result.verified || result.reason !== "journal_unavailable") return result;
  const [nonce, , , instance, fingerprint] = marker.split("\n");
  const read = await readRunnerStarts(runner, posix.resolve(state, "../../.."));
  const current = read?.starts.find(start => start.holder.identityPath === posix.join(state, "runner-process.identity"));
  const holder = current?.holder;
  if (!holder?.idle || current?.boot !== read?.current || holder.pid !== pid || holder.runId !== runId || holder.nonce !== nonce ||
      holder.runnerInstanceId !== instance || holder.processStartFingerprint !== fingerprint ||
      await probeHolder(runner, holder) !== "gone") return result;
  // A corrupt marker or a new lineage is not a consumed journal.
  const unchanged = [
    'dir=$4/process-lineage; test -d "$dir" && test ! -L "$dir" && test -r "$dir" && test -x "$dir" || exit 98',
    'for entry in "$dir"/writer-*.json "$dir"/lineage-*.json; do test ! -e "$entry" && test ! -L "$entry" || exit 98; done',
    LINEAGE_REPLAY_SCRIPT,
  ].join("\n");
  return await reapLineage(runner, unchanged, [binary, kept, String(pid), state]) ?? result;
}

/**
 * Whether every Runner recorded under `runtimeRoot`, and every process it or its tools started, has ended
 * on this sandbox. A new boot since each Runner started proves it. Otherwise, when every Runner started on
 * the current boot belongs to a run of this company that has ended, each is stopped by its exact identity
 * (TERM, then KILL), as predecessor retirement stops one, and `paperclip-runnerd reap-lineage` stops every
 * process its journal recorded, detached tools included, and proves them gone. Each verified reap is kept
 * as a receipt, because the reap removes the journal it read: a later proof on the same boot accepts that
 * same Runner, gone, on the receipt. The journal is copied beside it before the reap, so when the reply of a
 * reap is lost (no receipt), the same reap runs again on that copy and proves the lineage gone again.
 * False whenever that is not shown for every Runner: nothing else on the sandbox is stopped.
 */
export async function sandboxRunnerLineageEnded(input: { db: Db; companyId: string; runner: CommandManagedRuntimeRunner;
  runtimeRoot: string }): Promise<boolean> {
  const refusal = await sandboxRunnerLineageRefusal(input);
  // The files stay held and the save is tried again later. The log names the step that refused and, for a
  // reap, runnerd's own reason and the processes it still saw, so a refusal that repeats can be read.
  if (refusal) logger.warn({ companyId: input.companyId, ...refusal }, "Sandbox Runner lineage not proven ended; files stay held");
  return refusal === null;
}

/** Why the lineage proof refused: the step, the Runner and run it was on, and a reap's own report. */
type LineageRefusal = { step: string; runnerPid?: number; runId?: string | null; reason?: string | null; remaining?: number[] };

async function sandboxRunnerLineageRefusal(input: { db: Db; companyId: string; runner: CommandManagedRuntimeRunner;
  runtimeRoot: string }): Promise<LineageRefusal | null> {
  const read = await readRunnerStarts(input.runner, input.runtimeRoot);
  if (!read) return { step: "runner_record_unreadable" };
  const live = read.starts.filter(start => start.boot === read.current).map(start => start.holder);
  if (!live.length) return null;
  const ticksOf = new Map(read.starts.map(start => [start.holder, start.ticks]));
  // Never stop the Runner of a run that has not ended.
  const runIds = [...new Set(live.map(holder => holder.runId))];
  if (runIds.some(runId => !runId || !RUN_ID_PATTERN.test(runId))) return { step: "runner_run_unknown" };
  const ended = await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    inArray(heartbeatRuns.id, runIds as string[]), inArray(heartbeatRuns.status, ENDED_RUN_STATUSES)));
  if (ended.length !== runIds.length) return { step: "runner_run_not_ended" };
  const binary = posix.join(input.runtimeRoot, "bin", "paperclip-runnerd");
  for (const holder of live) {
    let probe = await probeHolder(input.runner, holder, "TERM");
    if (probe === "alive") probe = await waitUntilGone(input.runner, holder, 10_000, 500);
    if (probe === "alive") {
      probe = await probeHolder(input.runner, holder, "KILL");
      if (probe === "alive") probe = await waitUntilGone(input.runner, holder, 10_000, 500);
    }
    const at = { runnerPid: holder.pid, runId: holder.runId };
    if (probe !== "gone") return { step: "runner_not_stopped", ...at, reason: probe };
    const state = posix.dirname(holder.identityPath);
    const receipt = { runnerPid: String(holder.pid), runnerInstanceId: holder.runnerInstanceId,
      runnerStartFingerprint: holder.processStartFingerprint };
    // The journal's copy is named for this exact Runner: its pid, instance and start on this boot.
    const kept = posix.join(state, "process-lineage-reaped", createHash("sha256")
      .update(`${holder.pid}\n${holder.runnerInstanceId}\n${read.current}\n${ticksOf.get(holder)}`).digest("hex").slice(0, 32));
    // A verified reap removes the Runner's journal, so a later proof on this boot finds none: keep the receipt.
    const recordReceipt = (reap: LineageReap, replayed: boolean) => persistActivity(input.db, { companyId: input.companyId,
      actorType: "system", actorId: "workspace-recovery", action: LINEAGE_REAPED_ACTION, entityType: "heartbeat_run",
      entityId: holder.runId!, runId: holder.runId!,
      details: { ...receipt, journals: countForRecord(reap.journals), signalled: countForRecord(reap.signalled),
        ...(replayed ? { replayed: true } : {}) } });
    const reaped = await reapLineage(input.runner, LINEAGE_REAP_SCRIPT, [binary, state, String(holder.pid), kept]);
    if (!reaped) return { step: "reap_unanswered", ...at };
    if (reaped.verified) {
      await recordReceipt(reaped, false);
      continue;
    }
    // The same Runner, gone on the same boot, whose lineage an earlier reap already proved gone.
    if (reaped.reason !== "journal_unavailable")
      return { step: "reap_refused", ...at, reason: reapReasonForLog(reaped.reason), remaining: reaped.remaining };
    const [earlier] = await input.db.select({ id: activityLog.id }).from(activityLog).where(and(
      eq(activityLog.companyId, input.companyId), eq(activityLog.action, LINEAGE_REAPED_ACTION),
      eq(activityLog.entityType, "heartbeat_run"), eq(activityLog.entityId, holder.runId!),
      sql`${activityLog.details}->>'runnerPid' = ${receipt.runnerPid}`,
      sql`${activityLog.details}->>'runnerInstanceId' = ${receipt.runnerInstanceId}`,
      sql`${activityLog.details}->>'runnerStartFingerprint' = ${receipt.runnerStartFingerprint}`)).limit(1);
    if (earlier) continue;
    // No receipt: that reap's reply may have been lost after it removed the journal. Show the proof again on its copy.
    const replayed = await reapLineage(input.runner, LINEAGE_REPLAY_SCRIPT, [binary, kept, String(holder.pid)]);
    if (!replayed?.verified)
      return { step: "replay_refused", ...at, reason: reapReasonForLog(replayed?.reason), remaining: replayed?.remaining };
    await recordReceipt(replayed, true);
  }
  return null;
}

function holderSessionDirectory(holder: SandboxRunnerHolder): string {
  return posix.basename(posix.dirname(posix.dirname(holder.identityPath)));
}

export async function sandboxSessionRunnerExited(input: {
  runner: CommandManagedRuntimeRunner;
  runtimeRoot: string;
  sessionDirectory: string;
}): Promise<boolean> {
  const { holders } = await listSandboxRunnerHolders(input.runner, input.runtimeRoot, "");
  const holder = holders?.find(candidate => holderSessionDirectory(candidate) === input.sessionDirectory);
  return holder !== undefined && await checkHolder(input.runner, holder, "paperclip-runner-exit-check") === 45;
}

export const SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT = [
  "const fs=require('fs'),path=require('path');",
  "const dir=process.argv[1];",
  "const readSafe=f=>{try{if(fs.lstatSync(f).isSymbolicLink())return null;return fs.readFileSync(f,'utf8')}catch{return null}};",
  "let state=null;try{const v=JSON.parse(readSafe(path.join(dir,'runner-state.json')));if(v&&typeof v==='object'&&!Array.isArray(v))state=v}catch{}",
  "const marker=(readSafe(path.join(dir,'runner-process.identity'))||'').split(String.fromCharCode(10));",
  "const runnerId=marker[3]||null,markerPid=/^[1-9][0-9]*$/.test(marker[1]||'')?Number(marker[1]):null;",
  "const str=v=>typeof v==='string'?v:null;",
  "const out={state:state&&{lifecycle:str(state.lifecycle),runId:str(state.runId),normalizedSessionId:str(state.normalizedSessionId),",
  "runnerInstanceId:str(state.runnerInstanceId),settled:Array.isArray(state.outbox)&&state.outbox.length===0&&state.pendingTerminalDelivery==null",
  "&&state.pendingProviderCleanup==null&&state.warmTransition==null},markerPid,",
  "markerRunnerIdMatchesState:runnerId!==null&&state!==null&&state.runnerInstanceId===runnerId,procfs:false,unreadableProcesses:0,processes:[]};",
  "let entries=null;try{entries=fs.readdirSync('/proc')}catch{}",
  "if(entries&&fs.existsSync('/proc/self/cmdline')){out.procfs=true;for(const d of entries){",
  "if(String(Number(d))!==d||Number(d)===process.pid||Number(d)===process.ppid)continue;",
  "let a;try{a=fs.readFileSync('/proc/'+d+'/cmdline','utf8').split(String.fromCharCode(0))}catch(e){if(e.code!=='ENOENT'&&e.code!=='ESRCH')out.unreadableProcesses++;continue}",
  "const carries=runnerId!==null&&a.includes('--runner-id')&&a.includes(runnerId);",
  "if(!carries&&(a[0]||'').split('/').pop()!=='paperclip-runnerd')continue;",
  "let st=null;try{const s=fs.readFileSync('/proc/'+d+'/stat','utf8');st=s.slice(s.lastIndexOf(')')+2).split(' ')[0]||null}catch{}",
  "out.processes.push({pid:Number(d),state:st,carriesRunnerId:carries})}}",
  "out.processes.sort((x,y)=>x.pid-y.pid);process.stdout.write(JSON.stringify(out));",
].join("");

export type SandboxSessionRunnerInspection = {
  state: { lifecycle: string | null; runId: string | null; normalizedSessionId: string | null;
    runnerInstanceId: string | null; settled: boolean } | null;
  markerPid: number | null;
  markerRunnerIdMatchesState: boolean;
  procfs: boolean;
  unreadableProcesses: number;
  processes: Array<{ pid: number; state: string | null; carriesRunnerId: boolean }>;
};

export async function inspectSandboxSessionRunner(input: {
  runner: CommandManagedRuntimeRunner;
  stateDirectory: string;
}): Promise<SandboxSessionRunnerInspection | null> {
  const result = await input.runner.execute({
    command: "sh",
    args: ["-c", 'exec node -e "$1" "$2"', "paperclip-runner-session-inspect", SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT,
      input.stateDirectory],
    bypassSession: true,
    timeoutMs: 5_000,
  }).catch(() => null);
  if (!result || result.timedOut || result.exitCode !== 0) return null;
  try {
    const parsed = JSON.parse(result.stdout.trim()) as SandboxSessionRunnerInspection;
    return parsed && typeof parsed === "object" && Array.isArray(parsed.processes) ? parsed : null;
  } catch { return null; }
}

async function waitUntilGone(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder, waitMs: number, pollMs: number) {
  const deadline = Date.now() + waitMs;
  for (;;) {
    const probe = await probeHolder(runner, holder);
    if (probe !== "alive") return probe;
    if (Date.now() >= deadline) return "alive" as const;
    await new Promise(done => setTimeout(done, pollMs));
  }
}

type HolderObservation = {
  holder: SandboxRunnerHolder;
  holderRunId: string | null;
  holderLeaseId: string | null;
  holderStatus: string | null;
  outcome: "stopped" | "killed" | "held";
  reason?: string;
};

function holderObservationDetails(observation: HolderObservation) {
  return {
    holderRunId: observation.holderRunId,
    holderRunnerInstanceId: observation.holder.runnerInstanceId,
    holderPid: observation.holder.pid,
    program: observation.holder.program,
    holderLeaseId: observation.holderLeaseId,
    holderStatus: observation.holderStatus,
    outcome: observation.outcome,
    ...(observation.reason ? { reason: observation.reason } : {}),
  };
}

/** Name the holder in the current run's events and activity without ever exposing its command line or environment. */
async function recordHolderObservation(db: Db, input: {
  companyId: string; agentId: string; runId: string; providerLeaseId: string | null;
}, observation: HolderObservation) {
  const details = holderObservationDetails(observation);
  const verb = observation.outcome === "held" ? "is still live and holds" : `was ${observation.outcome} while holding`;
  const summary = `${observation.holder.program} (pid ${observation.holder.pid}) of run ${observation.holderRunId ?? "unknown"}`
    + ` and lease ${observation.holderLeaseId ?? "unknown"} ${verb} this sandbox's Runner ingress port`
    + `${observation.reason ? ` (${observation.reason})` : ""}.`;
  await appendHeartbeatRunEvent(db, {
    companyId: input.companyId, runId: input.runId, agentId: input.agentId,
    eventType: observation.outcome === "held" ? "native.runner_port_holder_held" : "native.runner_port_holder_stopped",
    stream: "system", level: observation.outcome === "held" ? "warn" : "info",
    message: summary, payload: { ...details, providerLeaseId: input.providerLeaseId },
  }).catch(error => {
    logger.warn({ err: error, runId: input.runId, holderRunId: observation.holderRunId },
      "could not record the sandbox Runner ingress port holder event");
  });
  return details;
}

export async function retireSandboxRunnerPortHolders(input: {
  db: Db;
  companyId: string;
  agentId: string;
  runId: string;
  runner: CommandManagedRuntimeRunner;
  runtimeRoot: string;
  ownSessionRoot: string;
  providerLeaseId: string | null;
  adoptedRunId?: string | null;
  only?: { sessionDirectory: string; runId: string };
  retireInProcess: (holderRunId: string) => Promise<boolean>;
  onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void>;
  waitMs?: number;
  pollMs?: number;
}): Promise<string[]> {
  const { listed, holders } = await listSandboxRunnerHolders(input.runner, input.runtimeRoot, input.ownSessionRoot);
  if (!holders) {
    throw new NativePredecessorRetirementUnprovenError(null, input.providerLeaseId,
      new Error(`runner_port_holder_inventory_unavailable: exit=${listed?.exitCode ?? "none"} timedOut=${listed?.timedOut ?? false}`));
  }
  const retired: string[] = [];
  const candidates = holders.filter(holder => input.only
    ? holderSessionDirectory(holder) === input.only.sessionDirectory && holder.runId === input.only.runId
    : holder.runId !== input.runId && (holder.runId === null || holder.runId !== input.adoptedRunId));
  const probes = await probeHolders(input.runner, candidates);
  if (!probes) {
    throw new NativePredecessorRetirementUnprovenError(null, input.providerLeaseId,
      new Error("runner_port_holder_unverifiable: the holder check did not report every holder"));
  }
  for (const [index, holder] of candidates.entries()) {
    const initial = probes[index];
    if (initial === "gone") continue;
    const unproven = (reason: string) => new NativePredecessorRetirementUnprovenError(holder.runId, input.providerLeaseId,
      new Error(`runner_port_holder_${reason}`));
    const recordHold = async (reason: string, inputDetails: {
      leaseId?: string | null; holderStatus?: string | null;
    } = {}) => {
      const details = await recordHolderObservation(input.db, input, {
        holder, holderRunId: holder.runId, holderLeaseId: inputDetails.leaseId ?? holder.environmentLeaseId,
        holderStatus: inputDetails.holderStatus ?? null, outcome: "held", reason,
      });
      await persistActivity(input.db, {
        companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
        action: "native.runner_port_holder_held", entityType: "heartbeat_run", entityId: input.runId, runId: input.runId,
        details: { ...details, providerLeaseId: input.providerLeaseId },
      }).catch(error => logger.warn({ err: error, runId: input.runId, holderRunId: holder.runId },
        "could not record the sandbox Runner ingress port holder hold"));
    };
    if (initial === "unproven") {
      await recordHold("unverifiable");
      throw unproven("unverifiable");
    }
    if (!holder.runId || !RUN_ID_PATTERN.test(holder.runId)) {
      await recordHold("unknown_owner");
      throw unproven("unknown_owner");
    }
    const [owner] = await input.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, holder.runId))).limit(1);
    if (!owner) {
      await recordHold("unknown_owner");
      throw unproven("unknown_owner");
    }
    const holderLeaseId = holder.environmentLeaseId;
    const leaseSelect = { id: environmentLeases.id, status: environmentLeases.status,
      releasedAt: environmentLeases.releasedAt, heartbeatRunId: environmentLeases.heartbeatRunId };
    let lease: { id: string; status: string; releasedAt: Date | null; heartbeatRunId: string | null } | null = null;
    if (holderLeaseId) {
      const [byId] = await input.db.select(leaseSelect).from(environmentLeases)
        .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.id, holderLeaseId))).limit(1);
      lease = byId ?? null;
    }
    if (!lease) {
      const [byRun] = await input.db.select(leaseSelect).from(environmentLeases)
        .where(and(eq(environmentLeases.companyId, input.companyId), eq(environmentLeases.heartbeatRunId, holder.runId))).limit(1);
      lease = byRun ?? null;
    }
    const ownerEnded = RETIRABLE_HOLDER_RUN_STATUSES.has(owner.status);
    const leaseHeld = lease !== null && (lease.status === "active" || lease.releasedAt === null);
    const leaseReleasedForHolder = lease !== null && lease.status !== "active" && lease.releasedAt !== null
      && lease.heartbeatRunId === holder.runId;
    const legacySameAgentSettled = ownerEnded && holder.idle && holderLeaseId === null && lease === null
      && (owner.status === "succeeded" || owner.status === "cancelled") && owner.agentId === input.agentId;
    // Check the owner and its lease before any stop, including the in-process warm owner retirement:
    // a live Runner of another run is never touched.
    const retirable = ownerEnded && holder.idle && !leaseHeld && (leaseReleasedForHolder || legacySameAgentSettled);
    if (!retirable) {
      const reason = !ownerEnded ? "owner_not_settled" : !holder.idle ? "owner_not_idle"
        : leaseHeld ? "lease_still_active" : "lease_unverified";
      await recordHold(reason, { leaseId: lease?.id, holderStatus: owner.status });
      throw unproven("owner_not_settled");
    }
    const holderLeaseRef = lease?.id ?? holderLeaseId;
    if (await input.retireInProcess(holder.runId)) {
      if (await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500) !== "gone") throw unproven("still_running");
      const details = await recordHolderObservation(input.db, input, {
        holder, holderRunId: holder.runId, holderLeaseId: holderLeaseRef, holderStatus: owner.status, outcome: "stopped",
      });
      await persistActivity(input.db, {
        companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
        action: "native.runner_port_holder_retired", entityType: "heartbeat_run", entityId: input.runId, runId: input.runId,
        details: { ...details, providerLeaseId: input.providerLeaseId },
      }).catch(error => logger.warn({ err: error, runId: input.runId, holderRunId: holder.runId },
        "could not record the sandbox Runner ingress port holder retirement"));
      await input.onLog?.("stdout",
        `[paperclip-runner] Stopped the ended run ${holder.runId}'s idle Runner ${holder.program} (pid ${holder.pid}, lease ${holderLeaseRef ?? "unknown"}) in process while it held this sandbox's Runner ingress port (stopped).\n`)
        .catch(() => undefined);
      retired.push(holder.runId);
      continue;
    }
    let outcome: "stopped" | "killed" = "stopped";
    let probe = await probeHolder(input.runner, holder, "TERM");
    if (probe === "alive") probe = await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500);
    if (probe === "alive") {
      outcome = "killed";
      probe = await probeHolder(input.runner, holder, "KILL");
      if (probe === "alive") probe = await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500);
    }
    if (probe !== "gone") {
      await recordHold("stop_unconfirmed", { leaseId: lease?.id, holderStatus: owner.status });
      throw unproven("stop_unconfirmed");
    }
    const details = await recordHolderObservation(input.db, input, {
      holder, holderRunId: holder.runId, holderLeaseId: holderLeaseRef, holderStatus: owner.status, outcome,
    });
    await persistActivity(input.db, {
      companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
      action: "native.runner_port_holder_retired", entityType: "heartbeat_run", entityId: input.runId, runId: input.runId,
      details: { ...details, providerLeaseId: input.providerLeaseId },
    });
    await input.onLog?.("stdout",
      `[paperclip-runner] Stopped the ended run ${holder.runId}'s idle Runner ${holder.program} (pid ${holder.pid}, lease ${holderLeaseRef ?? "unknown"}) that still held this sandbox's Runner ingress port (${outcome}).\n`)
      .catch(() => undefined);
    retired.push(holder.runId);
  }
  return retired;
}
