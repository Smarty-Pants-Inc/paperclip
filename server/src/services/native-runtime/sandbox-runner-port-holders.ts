import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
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
  'const row=identity+"\\t"+encodedIdentity+"\\t"+encodedState+"\\n";hash.update(row);process.stdout.write(row);count++;',
  '}',
  'process.stdout.write("END\\t"+count+"\\t"+hash.digest("hex")+"\\n");',
  "' -- \"$@\"",
].join("\n");

const RETIRABLE_HOLDER_RUN_STATUSES = new Set(["succeeded", "cancelled"]);
// Fork: a run that ended failed or timed out may still hold the sandbox's Runner port. Its status alone does not prove its
// Runner is done: restart recovery may still claim a failed run, and its Runner may hold work not yet delivered. Its
// Runner is stopped only when, under a lock in the transaction that records the stop, its finalization is settled (a
// phase restart recovery never claims, and no controller lease) AND its Runner, read again there, holds nothing
// undelivered. A run's providerWorkStarted=false stamp is not used: it says only that its LAST preparation did not
// dispatch, which a re-attached run's failed re-preparation also records. Any other such holder is refused as before
// (runner_port_holder_owner_not_settled).
const ENDED_HOLDER_RUN_STATUSES = new Set(["failed", "timed_out"]);
const SETTLED_FINALIZATION_PHASES = new Set(["committed", "terminal_failure", "applied"]);
const RUN_ID_PATTERN = /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i;

export type SandboxRunnerHolder = {
  identityPath: string;
  nonce: string;
  pid: number;
  runnerInstanceId: string;
  processStartFingerprint: string | null;
  runId: string | null;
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
    const [identityPath, encodedIdentity, encodedState] = line.split("\t");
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
    holders.push({ identityPath, nonce, pid, runnerInstanceId, processStartFingerprint: fingerprint ?? null, runId, idle });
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
    if (initial === "unproven") throw unproven("unverifiable");
    if (holder.runId && await input.retireInProcess(holder.runId)) {
      if (await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500) !== "gone") throw unproven("still_running");
      retired.push(holder.runId);
      continue;
    }
    if (!holder.runId || !RUN_ID_PATTERN.test(holder.runId)) throw unproven("unknown_owner");
    const [owner] = await input.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, holder.runId))).limit(1);
    if (!owner) throw unproven("unknown_owner");
    const stop = async () => {
      let outcome: "stopped" | "killed" = "stopped";
      let probe = await probeHolder(input.runner, holder, "TERM");
      if (probe === "alive") probe = await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500);
      if (probe === "alive") {
        outcome = "killed";
        probe = await probeHolder(input.runner, holder, "KILL");
        if (probe === "alive") probe = await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500);
      }
      if (probe !== "gone") throw unproven("stop_unconfirmed");
      return outcome;
    };
    const record = (db: Pick<Db, "select" | "insert" | "update" | "transaction">, outcome: "stopped" | "killed") => persistActivity(db, {
      companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
      action: "native.runner_port_holder_retired", entityType: "heartbeat_run", entityId: input.runId, runId: input.runId,
      details: { holderRunId: holder.runId, holderRunnerInstanceId: holder.runnerInstanceId, holderStatus: owner.status, outcome,
        providerLeaseId: input.providerLeaseId },
    });
    let outcome: "stopped" | "killed";
    if (owner.agentId === input.agentId && RETIRABLE_HOLDER_RUN_STATUSES.has(owner.status) && holder.idle) {
      outcome = await stop();
      await record(input.db, outcome);
    } else if (owner.agentId === input.agentId && ENDED_HOLDER_RUN_STATUSES.has(owner.status)) {
      const holderRunId = holder.runId;
      outcome = await input.db.transaction(async tx => {
        const [fence] = await tx.select({ phase: nativeRunFinalizations.phase, leaseOwner: nativeRunFinalizations.leaseOwner,
          status: heartbeatRuns.status, agentId: heartbeatRuns.agentId })
          .from(nativeRunFinalizations)
          .innerJoin(heartbeatRuns, and(eq(heartbeatRuns.id, nativeRunFinalizations.runId), eq(heartbeatRuns.companyId, nativeRunFinalizations.companyId)))
          .where(and(eq(nativeRunFinalizations.companyId, input.companyId), eq(nativeRunFinalizations.runId, holderRunId)))
          .limit(1).for("update");
        if (!fence || !SETTLED_FINALIZATION_PHASES.has(fence.phase) || fence.leaseOwner !== null || fence.agentId !== input.agentId
          || !ENDED_HOLDER_RUN_STATUSES.has(fence.status) || !holder.idle) {
          throw unproven("owner_not_settled");
        }
        // The Runner may have taken work since the first look: read its state again, now, and stop it only if the same
        // Runner incarnation is still idle.
        const again = await listSandboxRunnerHolders(input.runner, input.runtimeRoot, input.ownSessionRoot);
        if (!again.holders) throw unproven("unverifiable");
        const current = again.holders.find(candidate => candidate.identityPath === holder.identityPath);
        if (!current || current.nonce !== holder.nonce || current.runnerInstanceId !== holder.runnerInstanceId
          || current.pid !== holder.pid || current.runId !== holder.runId || !current.idle) {
          throw unproven("owner_not_settled");
        }
        const stopped = await stop();
        await record(tx, stopped);
        return stopped;
      });
    } else {
      throw unproven("owner_not_settled");
    }
    await input.onLog?.("stdout", RETIRABLE_HOLDER_RUN_STATUSES.has(owner.status)
      ? `[paperclip-runner] Stopped the finished run ${holder.runId}'s idle Runner that still held this sandbox's Runner port (${outcome}).\n`
      : `[paperclip-runner] Stopped the Runner of run ${holder.runId} (${owner.status}, settled), which still held this sandbox's Runner port (${outcome}).\n`)
      .catch(() => undefined);
    retired.push(holder.runId);
  }
  return retired;
}
