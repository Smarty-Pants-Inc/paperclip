import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, inArray, sql } from "drizzle-orm";
import { activityLog, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";
import { persistActivity } from "../activity-log.js";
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
  'let encodedIdentity="";try{encodedIdentity=fs.readFileSync(identity).toString("base64")}catch{}',
  'const statePath=path.join(path.dirname(identity),"runner-state.json");let raw,state=null;',
  'try{if(fs.lstatSync(statePath).isFile())raw=fs.readFileSync(statePath)}catch{}',
  'try{const v=JSON.parse(raw?.toString("utf8")||"");if(v&&typeof v==="object"&&!Array.isArray(v))state=v}catch{}',
  'const compact=state&&{runId:typeof state.runId==="string"?(state.runId.length<=36?state.runId:"invalid-run-id"):undefined,',
  'runnerInstanceId:typeof state.runnerInstanceId==="string"?state.runnerInstanceId:undefined,',
  'outbox:Array.isArray(state.outbox)?(state.outbox.length?[true]:[]):undefined,',
  'pendingTerminalDelivery:state.pendingTerminalDelivery===null?null:true,',
  'pendingProviderCleanup:state.pendingProviderCleanup==null?undefined:true,warmTransition:state.warmTransition==null?undefined:true};',
  'const encodedState=compact?Buffer.from(JSON.stringify(compact)).toString("base64"):"";',
  'const nonce=Buffer.from(encodedIdentity,"base64").toString().trim().split("\\n")[0];',
  'const pending=/^[a-zA-Z0-9_-]+$/.test(nonce)&&fs.lstatSync(identity+".reaping-"+nonce,{throwIfNoEntry:false})?"\\treaping":"";',
  'const row=identity+"\\t"+encodedIdentity+"\\t"+encodedState+pending+"\\n";hash.update(row);process.stdout.write(row);count++;',
  '}',
  'process.stdout.write("END\\t"+count+"\\t"+hash.digest("hex")+"\\n");',
  "' -- \"$@\"",
].join("\n");

const RETIRABLE_HOLDER_RUN_STATUSES = new Set(["succeeded", "cancelled"]);
const RUN_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export type SandboxRunnerHolder = {
  identityPath: string;
  nonce: string;
  pid: number;
  runnerInstanceId: string;
  processStartFingerprint: string | null;
  runId: string | null;
  idle: boolean;
  reaping?: boolean;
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
    const [identityPath, encodedIdentity, encodedState, pending] = line.split("\t");
    const identity = decode(encodedIdentity)?.trim().split("\n");
    if (!identityPath || !identity) continue;
    const [nonce, rawPid, startedAt, runnerInstanceId, fingerprint] = identity;
    const pid = Number(rawPid);
    if (!nonce || !/^[a-zA-Z0-9_-]+$/.test(nonce) || !Number.isSafeInteger(pid) || pid <= 0 || !startedAt
      || !runnerInstanceId || (fingerprint !== undefined && !/^linux:[0-9a-f-]+:[0-9]+$/.test(fingerprint))) continue;
    const state = parseObject(decode(encodedState));
    const runId = typeof state?.runId === "string" && state.runnerInstanceId === runnerInstanceId ? state.runId : null;
    const idle = state !== null && Array.isArray(state.outbox) && state.outbox.length === 0
      && state.pendingTerminalDelivery === null && state.pendingProviderCleanup == null && state.warmTransition == null;
    holders.push({ identityPath, nonce, pid, runnerInstanceId, processStartFingerprint: fingerprint ?? null, runId, idle,
      reaping: pending === "reaping" });
  }
  return holders;
}

type HolderProbe = "alive" | "gone" | "unproven" | "reap_pending";
type HolderAction = "TERM" | "KILL" | "admission";

// A concurrent stop creates this nonce's marker BEFORE signalling. Check it AFTER observing
// absence (45) or a different generation (47), including the batch's missing-PID shortcut.
const CHECK_REAP_AFTER_EXIT = [
  'case "$code" in 45|47)',
  '  if test ! -x "${1%/*}"; then code=46',
  '  elif test -e "$1.reaping-$2" || test -L "$1.reaping-$2"; then code=49; fi;;',
  'esac',
].join("\n");
// Confine the identity check's `set -e` and `exit` to a subshell; preserve every other exit code.
const ADMISSION_CHECK = ["(", REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT, ")", "code=$?", CHECK_REAP_AFTER_EXIT, 'exit "$code"'].join("\n");

async function checkHolder(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder, label: string,
  action?: HolderAction): Promise<number | null> {
  const signal = action === "admission" ? undefined : action;
  const check = action === "admission" ? ADMISSION_CHECK : REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT;
  const result = await runner.execute({
    command: "sh",
    args: ["-c", check + (signal ? '; kill -"$6" "$pid"' : ""),
      label, holder.identityPath, holder.nonce, holder.runnerInstanceId, String(holder.pid),
      holder.processStartFingerprint ?? "", ...(signal ? [signal] : [])],
    bypassSession: true,
    timeoutMs: 10_000,
  }).catch(() => null);
  return !result || result.timedOut ? null : result.exitCode;
}

function holderProbe(code: string, admissionHolder?: SandboxRunnerHolder): HolderProbe {
  if (code === "0") return "alive";
  // A known marker resumes the existing boot/lineage proof. A new one invalidates this inventory.
  if (code === "49" && admissionHolder) return admissionHolder.reaping ? "gone" : "reap_pending";
  if (code === "45" || code === "47") return "gone";
  return "unproven";
}

async function probeHolder(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder,
  action?: HolderAction): Promise<HolderProbe> {
  const code = await checkHolder(runner, holder, "paperclip-runner-port-holder-check", action);
  return holderProbe(String(code), action === "admission" ? holder : undefined);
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
  CHECK_REAP_AFTER_EXIT,
  '  printf "%s\\n" "$code"; shift 5',
  "done",
  'printf "END\\n"',
].join("\n");

async function probeHolders(runner: CommandManagedRuntimeRunner, holders: SandboxRunnerHolder[]) {
  if (!holders.length) return [];
  // One holder is one command either way.
  if (holders.length === 1) return [await probeHolder(runner, holders[0]!, "admission")];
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
  return lines.slice(0, holders.length).map((code, index) => holderProbe(code, holders[index]!));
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

function runnerStart(holder: SandboxRunnerHolder): RunnerStart | null {
  const started = /^linux:([^:]+):([0-9]+)$/.exec(holder.processStartFingerprint ?? "");
  const boot = started?.[1]?.toLowerCase() ?? "";
  return started && BOOT_ID_PATTERN.test(boot) ? { holder, boot, ticks: BigInt(started[2]!) } : null;
}

async function currentBoot(runner: CommandManagedRuntimeRunner) {
  const boot = await runner.execute({ command: "cat", args: ["/proc/sys/kernel/random/boot_id"], bypassSession: true, timeoutMs: 10_000 })
    .catch(() => null);
  const current = boot && !boot.timedOut && boot.exitCode === 0 ? boot.stdout.trim().toLowerCase() : "";
  return BOOT_ID_PATTERN.test(current) ? current : null;
}

/**
 * Every Runner recorded under `runtimeRoot` with the boot and clock tick it started on
 * (`linux:<boot id>:<start ticks>` in its identity), and the sandbox's current boot. Null when the
 * record cannot be read whole, names no Runner (unless allowed), or names one whose start it does not carry.
 */
async function readRunnerStarts(runner: CommandManagedRuntimeRunner, runtimeRoot: string, allowEmpty = false,
  script = SANDBOX_RUNNER_HOLDER_LIST_SCRIPT) {
  const listed = await runner.execute({
    command: "sh",
    args: ["-c", script, "paperclip-runner-boot-proof", runtimeRoot, ""],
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
  const current = await currentBoot(runner);
  if (!current) return null;
  const starts: RunnerStart[] = [];
  for (const holder of holders) {
    const start = runnerStart(holder);
    if (!start) return null;
    starts.push(start);
  }
  return { starts, current, digest: end[2]! };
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
  // different Runner merely because its marker survived a reboot. A boot ends
  // it whether its files read as idle or not: a Runner that was started once
  // more unheard keeps that one report in its outbox. Whether the turn is
  // settled is asked by the caller's save, of the files that it reads itself.
  const match = read.starts.find(({ holder }) => holder.identityPath === expected.identityPath)?.holder;
  if (!expected.missing) return Boolean(match && match.runId === expected.runId && match.nonce === expected.nonce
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

async function hasLineageReceipt(db: Db, companyId: string, holder: SandboxRunnerHolder, forTurn = false) {
  const [earlier] = await db.select({ id: activityLog.id }).from(activityLog).where(and(
    eq(activityLog.companyId, companyId), eq(activityLog.action, LINEAGE_REAPED_ACTION),
    eq(activityLog.entityType, "heartbeat_run"), eq(activityLog.entityId, holder.runId!),
    forTurn ? and(eq(activityLog.actorType, "system"), eq(activityLog.actorId, "workspace-recovery"), eq(activityLog.runId, holder.runId!)) : undefined,
    sql`${activityLog.details}->>'runnerPid' = ${String(holder.pid)}`,
    sql`${activityLog.details}->>'runnerInstanceId' = ${holder.runnerInstanceId}`,
    sql`${activityLog.details}->>'runnerStartFingerprint' = ${holder.processStartFingerprint}`)).limit(1);
  return Boolean(earlier);
}

// Port admission skips unsafe entries. A receipt cannot cover one it didn't see. Check the live
// session directories (not the dotted archives), and refuse a journal still awaiting a reap.
const RECHECK_REAPED_RUNNERS = [
  'set -eu; boot=$(cat /proc/sys/kernel/random/boot_id)',
  'for d in "$1" "$1/sessions"; do test -d "$d" && test ! -L "$d" && test -r "$d" && test -x "$d" || exit 1; done',
  'for s in "$1"/sessions/*; do',
  '  case "${s##*/}" in *.*) continue;; esac',
  '  d="$s/runner"; f="$d/runner-process.identity"',
  '  test ! -L "$s" && test ! -L "$d" && test -f "$f" && test ! -L "$f" || exit 1',
  '  { read -r nonce && read -r pid && read -r at && read -r instance && read -r start && ! read -r extra; } < "$f" || exit 1',
  '  case "$pid" in ""|0*|*[!0-9]*) exit 1;; esac',
  '  case "$start" in linux:"$boot":*)',
  '    j="$d/process-lineage"; test ! -L "$j" || exit 1',
  '    if test -e "$j"; then',
  '      test -d "$j" && test -r "$j" && test -x "$j" || exit 1',
  '      for file in "$j/writer-$pid.json" "$j"/lineage-*.json; do test ! -e "$file" && test ! -L "$file" || exit 1; done',
  '    fi;; esac',
  'done',
  SANDBOX_RUNNER_HOLDER_LIST_SCRIPT,
].join("\n");

/** Read only. A receipt is an alternative to a new boot only for the cut turn, never permission
 * to stop a process or replay a journal. Look again after the probes in case the roster changed. */
export async function sandboxRunnerEndForTurn(runner: CommandManagedRuntimeRunner, runtimeRoot: string,
  cut?: { db: Db; companyId: string; runId: string; instance: string; sessionId: string }): Promise<"restarted" | "reaped" | false> {
  const read = await readRunnerStarts(runner, runtimeRoot);
  if (!read) return false;
  const holders = read.starts.filter(start => start.boot === read.current).map(start => start.holder);
  if (!holders.length) return "restarted";
  if (!cut) return false;
  const session = createHash("sha256").update(cut.sessionId).digest("hex");
  if (!holders.some(h => holderSessionDirectory(h) === session && h.runId === cut.runId && h.runnerInstanceId === cut.instance)) return false;
  for (const holder of holders) {
    if (holder.reaping || !holder.runId || !RUN_ID_PATTERN.test(holder.runId) || !await hasLineageReceipt(cut.db, cut.companyId, holder, true)) return false;
  }
  const probes = await probeHolders(runner, holders);
  if (!probes?.every(probe => probe === "gone")) return false;
  const checked = await readRunnerStarts(runner, runtimeRoot, false, RECHECK_REAPED_RUNNERS);
  return checked?.current === read.current && checked.digest === read.digest ? "reaped" : false;
}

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

type LineageCheck = { db: Db; companyId: string; runner: CommandManagedRuntimeRunner;
  runtimeRoot: string; stoppedBeforeFirstRunner?: boolean; requiredRunId?: string };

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
 * Only a proven stop before the allocation's first launch permits a complete, empty list.
 */
export async function sandboxRunnerLineageEnded(input: LineageCheck): Promise<boolean> {
  const refusal = await sandboxRunnerLineageRefusal(input);
  // The files stay held and the save is tried again later. The log names the step that refused and, for a
  // reap, runnerd's own reason and the processes it still saw, so a refusal that repeats can be read.
  if (refusal) logger.warn({ companyId: input.companyId, ...refusal }, "Sandbox Runner lineage not proven ended; files stay held");
  return refusal === null;
}

/** Why the lineage proof refused: the step, the Runner and run it was on, and a reap's own report. */
type LineageRefusal = { step: string; runnerPid?: number; runId?: string | null; reason?: string | null; remaining?: number[] };

async function sandboxRunnerLineageRefusal(input: LineageCheck): Promise<LineageRefusal | null> {
  const read = await readRunnerStarts(input.runner, input.runtimeRoot, input.stoppedBeforeFirstRunner);
  if (!read) return { step: "runner_record_unreadable" };
  // Old sessions alone cannot attest the writer of a particular save.
  if (input.requiredRunId && !read.starts.some(start => start.holder.runId === input.requiredRunId))
    return { step: "writer_record_missing" };
  const live = read.starts.filter(start => start.boot === read.current);
  if (!live.length) return null;
  // Never stop the Runner of a run that has not ended.
  const runIds = [...new Set(live.map(({ holder }) => holder.runId))];
  if (runIds.some(runId => !runId || !RUN_ID_PATTERN.test(runId))) return { step: "runner_run_unknown" };
  const ended = await input.db.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, input.companyId),
    inArray(heartbeatRuns.id, runIds as string[]), inArray(heartbeatRuns.status, ENDED_RUN_STATUSES)));
  if (ended.length !== runIds.length) return { step: "runner_run_not_ended" };
  for (const start of live) {
    const refusal = await runnerLineageRefusal(input, start);
    if (refusal) return refusal;
  }
  return null;
}

async function runnerLineageRefusal(input: { db: Db; companyId: string; runner: CommandManagedRuntimeRunner;
  runtimeRoot: string }, { holder, boot, ticks }: RunnerStart): Promise<LineageRefusal | null> {
  const binary = posix.join(input.runtimeRoot, "bin", "paperclip-runnerd");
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
    .update(`${holder.pid}\n${holder.runnerInstanceId}\n${boot}\n${ticks}`).digest("hex").slice(0, 32));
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
    return null;
  }
  // The same Runner, gone on the same boot, whose lineage an earlier reap already proved gone.
  if (reaped.reason !== "journal_unavailable")
    return { step: "reap_refused", ...at, reason: reapReasonForLog(reaped.reason), remaining: reaped.remaining };
  if (await hasLineageReceipt(input.db, input.companyId, holder)) return null;
  // No receipt: that reap's reply may have been lost after it removed the journal. Show the proof again on its copy.
  const replayed = await reapLineage(input.runner, LINEAGE_REPLAY_SCRIPT, [binary, kept, String(holder.pid)]);
  if (!replayed?.verified)
    return { step: "replay_refused", ...at, reason: reapReasonForLog(replayed?.reason), remaining: replayed?.remaining };
  await recordReceipt(replayed, true);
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

// Fork: whether this run's Runner has ended: the one its marker names, and any twin. A launch that ran twice leaves two
// Runners and one marker, so no process of the box may carry this Runner's id, which the server knows without the marker. A box that was just woken can hide files
// or give no answer while its disk loads. That is asked again within the bound, and is never read as an end.
export async function sandboxRunRunnerGone(input: {
  runner: Pick<CommandManagedRuntimeRunner, "execute">; runtimeRoot: string; sessionDirectory: string; runId: string; runnerInstanceId: string;
}): Promise<boolean> {
  const runner = input.runner as CommandManagedRuntimeRunner;
  for (const deadline = Date.now() + 10_000; ;) {
    const { holders } = await listSandboxRunnerHolders(runner, input.runtimeRoot, "");
    const holder = holders?.find(candidate => holderSessionDirectory(candidate) === input.sessionDirectory);
    if (holder?.runId && holder.runId !== input.runId) return false;
    if (holder?.runId && await probeHolder(runner, holder) === "gone") {
      const box = await inspectSandboxSessionRunner({ runner, stateDirectory: posix.dirname(holder.identityPath),
        runnerInstanceId: input.runnerInstanceId });
      if (box?.procfs && box.unreadableProcesses === 0 && !box.processes.some(process => process.carriesRunnerId && process.state !== "Z")) return true;
    }
    if (Date.now() >= deadline) return false;
    await new Promise(done => setTimeout(done, 500));
  }
}

export const SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT = [
  "const fs=require('fs'),path=require('path');",
  "const dir=process.argv[1];",
  "const readSafe=f=>{try{if(fs.lstatSync(f).isSymbolicLink())return null;return fs.readFileSync(f,'utf8')}catch{return null}};",
  "let state=null;try{const v=JSON.parse(readSafe(path.join(dir,'runner-state.json')));if(v&&typeof v==='object'&&!Array.isArray(v))state=v}catch{}",
  "const marker=(readSafe(path.join(dir,'runner-process.identity'))||'').split(String.fromCharCode(10));",
  "const runnerId=marker[3]||null,ids=[runnerId,...(process.argv[2]||'').split(',')].filter(Boolean),markerPid=/^[1-9][0-9]*$/.test(marker[1]||'')?Number(marker[1]):null;",
  "const str=v=>typeof v==='string'?v:null;",
  "const out={state:state&&{lifecycle:str(state.lifecycle),runId:str(state.runId),normalizedSessionId:str(state.normalizedSessionId),",
  "runnerInstanceId:str(state.runnerInstanceId),settled:Array.isArray(state.outbox)&&state.outbox.length===0&&state.pendingTerminalDelivery==null",
  "&&state.pendingProviderCleanup==null&&state.warmTransition==null},markerPid,...(process.argv[2]?{knownRunnerIds:ids.length}:{}),",
  "markerRunnerIdMatchesState:runnerId!==null&&state!==null&&state.runnerInstanceId===runnerId,procfs:false,unreadableProcesses:0,processes:[]};",
  "let entries=null;try{entries=fs.readdirSync('/proc')}catch{}",
  "if(entries&&fs.existsSync('/proc/self/cmdline')){out.procfs=true;for(const d of entries){",
  "if(String(Number(d))!==d||Number(d)===process.pid||Number(d)===process.ppid)continue;",
  "let a;try{a=fs.readFileSync('/proc/'+d+'/cmdline','utf8').split(String.fromCharCode(0))}catch(e){if(e.code!=='ENOENT'&&e.code!=='ESRCH')out.unreadableProcesses++;continue}",
  "const carries=a.includes('--runner-id')&&ids.some(id=>a.includes(id));",
  "if(!carries&&(a[0]||'').split('/').pop()!=='paperclip-runnerd')continue;",
  "let st=null;try{const s=fs.readFileSync('/proc/'+d+'/stat','utf8');st=s.slice(s.lastIndexOf(')')+2).split(' ')[0]||null}catch{}",
  "out.processes.push({pid:Number(d),state:st,carriesRunnerId:carries})}}",
  "out.processes.sort((x,y)=>x.pid-y.pid);process.stdout.write(JSON.stringify(out));",
].join("");

export type SandboxSessionRunnerInspection = {
  state: { lifecycle: string | null; runId: string | null; normalizedSessionId: string | null;
    runnerInstanceId: string | null; settled: boolean } | null;
  markerPid: number | null;
  /** Fork: how many Runner ids the processes were compared with, when the caller named some. */
  knownRunnerIds?: number;
  markerRunnerIdMatchesState: boolean;
  procfs: boolean;
  unreadableProcesses: number;
  processes: Array<{ pid: number; state: string | null; carriesRunnerId: boolean }>;
};

export async function inspectSandboxSessionRunner(input: {
  runner: CommandManagedRuntimeRunner;
  stateDirectory: string;
  /** Fork: the Runner to look for, also when its marker is out of sight. */
  runnerInstanceId?: string;
  /** Fork: ids of this session's Runners, for a sandbox in which the files that name them can be gone. */
  runnerIds?: readonly string[];
}): Promise<SandboxSessionRunnerInspection | null> {
  const result = await input.runner.execute({
    command: "sh",
    args: ["-c", 'exec node -e "$1" "$2" "$3"', "paperclip-runner-session-inspect", SANDBOX_SESSION_RUNNER_INSPECT_SCRIPT,
      input.stateDirectory, [input.runnerInstanceId, ...input.runnerIds ?? []].filter(Boolean).join(",")],
    bypassSession: true,
    timeoutMs: 5_000,
  }).catch(() => null);
  if (!result || result.timedOut || result.exitCode !== 0) return null;
  try {
    const parsed = JSON.parse(result.stdout.trim()) as SandboxSessionRunnerInspection;
    return parsed && typeof parsed === "object" && Array.isArray(parsed.processes) ? parsed : null;
  } catch { return null; }
}

async function waitUntilGone(runner: CommandManagedRuntimeRunner, holder: SandboxRunnerHolder, waitMs: number, pollMs: number,
  action?: "admission") {
  const deadline = Date.now() + waitMs;
  for (;;) {
    const probe = await probeHolder(runner, holder, action);
    if (probe !== "alive") return probe;
    if (Date.now() >= deadline) return "alive" as const;
    await new Promise(done => setTimeout(done, pollMs));
  }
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
    if (initial === "gone" && !holder.reaping) continue;
    const unproven = (reason: string) => new NativePredecessorRetirementUnprovenError(holder.runId, input.providerLeaseId,
      new Error(`runner_port_holder_${reason}`));
    if (initial === "reap_pending") throw unproven("reap_pending");
    if (initial === "unproven") throw unproven("unverifiable");
    if (initial === "gone") {
      const boot = await currentBoot(input.runner);
      const start = runnerStart(holder);
      if (!boot || !start) throw unproven("unverifiable");
      if (boot !== start.boot) continue;
    } else if (holder.runId && await input.retireInProcess(holder.runId)) {
      const closed = await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500, "admission");
      if (closed === "reap_pending") throw unproven("reap_pending");
      if (closed !== "gone") throw unproven("still_running");
      if (!holder.reaping) {
        retired.push(holder.runId);
        continue;
      }
    }
    if (!holder.runId || !RUN_ID_PATTERN.test(holder.runId)) throw unproven("unknown_owner");
    const [owner] = await input.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
      phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner }).from(heartbeatRuns)
      .leftJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.companyId, heartbeatRuns.companyId),
        eq(nativeRunFinalizations.runId, heartbeatRuns.id)))
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, holder.runId))).limit(1);
    if (!owner) throw unproven("unknown_owner");
    if (owner.agentId !== input.agentId) throw unproven("owner_not_settled");
    if (RETIRABLE_HOLDER_RUN_STATUSES.has(owner.status)) {
      if (!holder.idle || holder.reaping) throw unproven("owner_not_settled");
    } else {
      const start = runnerStart(holder);
      if (!start || holder.runId === input.runId || holder.runId === input.adoptedRunId || !ENDED_RUN_STATUSES.includes(owner.status)
        || owner.phase !== "terminal_failure" || owner.leaseOwner !== null) throw unproven("owner_not_settled");
      // A stop can succeed and the reap fail. Keep this exact Runner in the next inventory's
      // proof even with its port free, until its tools are accounted for too.
      const pending = `${holder.identityPath}.reaping-${holder.nonce}`;
      const mark = async (command: "mkdir" | "rmdir") => {
        const result = await input.runner.execute({ command, args: [pending], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
        if (result?.exitCode !== 0 || result.timedOut) throw unproven("owner_not_settled");
      };
      if (!holder.reaping) await mark("mkdir");
      if (await runnerLineageRefusal(input, start)) throw unproven("owner_not_settled");
      await mark("rmdir");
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
    if (probe !== "gone") throw unproven("stop_unconfirmed");
    await persistActivity(input.db, {
      companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
      action: "native.runner_port_holder_retired", entityType: "heartbeat_run", entityId: input.runId, runId: input.runId,
      details: { holderRunId: holder.runId, holderRunnerInstanceId: holder.runnerInstanceId, holderStatus: owner.status, outcome,
        providerLeaseId: input.providerLeaseId },
    });
    await input.onLog?.("stdout",
      `[paperclip-runner] Stopped the finished run ${holder.runId}'s idle Runner that still held this sandbox's Runner port (${outcome}).\n`)
      .catch(() => undefined);
    retired.push(holder.runId);
  }
  return retired;
}
