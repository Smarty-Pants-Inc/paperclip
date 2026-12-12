import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { persistActivity } from "../activity-log.js";
import { hasNativeExecutionStartEvidence } from "./native-execution-start-evidence.js";
import { orphanRunnerDeadlineEnabled, settleOrphanRunnerDeadline, type OrphanRunnerDeadlineStop } from "./orphan-runner-deadline.js";
import { NativePredecessorRetirementUnprovenError, PORT_HOLDER_RECOVERY_BLOCKED_REASON } from "./predecessor-retirement.js";
import { REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT } from "./remote-runner-recovery-diagnostics.js";
import { findSandboxRunnerPortOwners } from "./sandbox-runner-port-owners.js";

/** The Runner port is held by a Runner outside the scanned runtime root (smarty-dev#25065): refused, never stopped. */
export const PORT_HOLDER_OUTSIDE_SCANNED_ROOT_REASON = "outside_scanned_root";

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
/** A run that ended in failure can leave its Runner alive and unowned in the sandbox: restart
 * recovery blocked it (native_restart_recovery_blocked) or could not reach the Runner again. */
const FAILED_HOLDER_RUN_STATUSES = new Set(["failed", "timed_out", "interrupted"]);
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

async function listSandboxRunnerHolders(runner: CommandManagedRuntimeRunner, runtimeRoot: string, ownSessionRoot: string,
  extraIdentities: readonly string[] = []) {
  const listed = await runner.execute({
    command: "sh",
    // Arguments after the own session root are identity files the scan below adds to.
    args: ["-c", SANDBOX_RUNNER_HOLDER_LIST_SCRIPT, "paperclip-runner-port-holders", runtimeRoot, ownSessionRoot, ...extraIdentities],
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
  // Never a silent pass (smarty-dev#25065): the Runners holding a listener port outside the scanned root join the list.
  const portOwners = await findSandboxRunnerPortOwners(input.runner,
    { runtimeRoot: input.runtimeRoot, ownSessionRoot: input.ownSessionRoot });
  if (portOwners === null) {
    await input.onLog?.("stderr", "[paperclip-runner] Could not list the Runners holding a listener port in this sandbox.\n")
      .catch(() => undefined);
  }
  const outsideRoot = new Set(portOwners ?? []);
  const { listed, holders } = await listSandboxRunnerHolders(input.runner, input.runtimeRoot, input.ownSessionRoot,
    [...outsideRoot]);
  if (!holders) {
    throw new NativePredecessorRetirementUnprovenError(null, input.providerLeaseId,
      new Error(`runner_port_holder_inventory_unavailable: exit=${listed?.exitCode ?? "none"} timedOut=${listed?.timedOut ?? false}`));
  }
  const retired: string[] = [];
  for (const holder of holders) {
    if (input.only ? holderSessionDirectory(holder) !== input.only.sessionDirectory || holder.runId !== input.only.runId
      : holder.runId === input.runId || (holder.runId !== null && holder.runId === input.adoptedRunId)) continue;
    const initial = await probeHolder(input.runner, holder);
    if (initial === "gone") continue;
    const unproven = (reason: string) => new NativePredecessorRetirementUnprovenError(holder.runId, input.providerLeaseId,
      new Error(`runner_port_holder_${reason}`));
    if (initial === "unproven") throw unproven("unverifiable");
    if (outsideRoot.has(holder.identityPath)) {
      // A Runner the scan cannot see holds the port this run's Runner needs: refuse before launch, naming both paths.
      // Only the deadline switch lets the decision below stop it (smarty-dev#24907).
      const decided = orphanRunnerDeadlineEnabled();
      await input.onLog?.("stderr", `[paperclip-runner] This sandbox's Runner port is held by run ${holder.runId ?? "unknown"
      }'s Runner at ${posix.dirname(holder.identityPath)}, outside the scanned runtime root ${input.runtimeRoot}. ${decided
        ? "Deciding on it as on any holder." : "This run stops before launch instead of failing to bind that port."}\n`)
        .catch(() => undefined);
      if (!decided) throw unproven(PORT_HOLDER_OUTSIDE_SCANNED_ROOT_REASON);
    }
    if (holder.runId && await input.retireInProcess(holder.runId)) {
      if (await waitUntilGone(input.runner, holder, input.waitMs ?? 10_000, input.pollMs ?? 500) !== "gone") throw unproven("still_running");
      retired.push(holder.runId);
      continue;
    }
    if (!holder.runId || !RUN_ID_PATTERN.test(holder.runId)) throw unproven("unknown_owner");
    const [owner] = await input.db.select({ status: heartbeatRuns.status, agentId: heartbeatRuns.agentId,
      errorCode: heartbeatRuns.errorCode }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, holder.runId))).limit(1);
    if (!owner) throw unproven("unknown_owner");
    // A failed run left this Runner unowned. Stop it only when its run never started provider work and the
    // Runner holds nothing; otherwise the next attempt rechecks it later. (An idle-looking state file does not
    // prove a started turn ended: an orphan's outbox can be empty while its provider is still alive.)
    const failedOwner = FAILED_HOLDER_RUN_STATUSES.has(owner.status);
    let blockedProof: "no_provider_work" | "deadline" | null = !failedOwner || owner.agentId !== input.agentId || !holder.idle ? null
      : !await hasNativeExecutionStartEvidence(input.db, { companyId: input.companyId, id: holder.runId })
        ? "no_provider_work" : null;
    // Behind a switch (smarty-dev#24907): an orphan whose turn never ends is stopped at its deadline, after its
    // session was copied off the box and read back. Before the deadline, or without one, the refusal stays.
    let deadline: OrphanRunnerDeadlineStop | null = null;
    if (failedOwner && !blockedProof && owner.agentId === input.agentId && orphanRunnerDeadlineEnabled()) {
      const holderRunId = holder.runId;
      deadline = await settleOrphanRunnerDeadline(input.db, { companyId: input.companyId, agentId: input.agentId,
        retiringRunId: input.runId, holderRunId, holder, runner: input.runner, providerLeaseId: input.providerLeaseId,
        onLog: input.onLog, refuse: recheckUntil => new NativePredecessorRetirementUnprovenError(holderRunId, input.providerLeaseId,
          Object.assign(new Error(`runner_port_holder_${PORT_HOLDER_RECOVERY_BLOCKED_REASON}`), recheckUntil ? { recheckUntil } : {})) });
      blockedProof = "deadline";
    }
    if (failedOwner && !blockedProof) throw unproven(PORT_HOLDER_RECOVERY_BLOCKED_REASON);
    if (!failedOwner && (!RETIRABLE_HOLDER_RUN_STATUSES.has(owner.status) || owner.agentId !== input.agentId || !holder.idle)) {
      throw unproven("owner_not_settled");
    }
    let outcome: "stopped" | "killed" = "stopped";
    let probe = await probeHolder(input.runner, holder, "TERM");
    // A frozen holder handles its pending TERM once thawed.
    if (deadline) await deadline.thaw();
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
        providerLeaseId: input.providerLeaseId, ...(blockedProof ? { holderErrorCode: owner.errorCode, proof: blockedProof } : {}),
        ...(deadline ? { deadline: deadline.deadline, sessionCopy: deadline.copy } : {}) },
    });
    // The blocked run's own record names who stopped its Runner, and why that was safe.
    if (blockedProof) await persistActivity(input.db, {
      companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
      action: "native.runner_port_holder_retired", entityType: "heartbeat_run", entityId: holder.runId, runId: holder.runId,
      details: { retiredByRunId: input.runId, holderRunnerInstanceId: holder.runnerInstanceId, outcome, proof: blockedProof,
        providerLeaseId: input.providerLeaseId, ...(deadline ? { deadline: deadline.deadline, sessionCopy: deadline.copy } : {}) },
    });
    await input.onLog?.("stdout", deadline
      ? `[paperclip-runner] Stopped the failed run ${holder.runId}'s Runner at its deadline, after copying its session (${outcome}).\n`
      : `[paperclip-runner] Stopped the finished run ${holder.runId}'s idle Runner that still held this sandbox's Runner port (${outcome}).\n`)
      .catch(() => undefined);
    retired.push(holder.runId);
  }
  return retired;
}
