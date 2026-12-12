import { createHash } from "node:crypto";
import { existsSync } from "node:fs";
import { lstat, mkdir, mkdtemp, readdir, writeFile } from "node:fs/promises";
import os from "node:os";
import { join, posix } from "node:path";
import { and, eq, max, sql } from "drizzle-orm";
import { heartbeatRunEvents, heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { persistActivity } from "../activity-log.js";
import { getStorageService } from "../../storage/index.js";
import { removeNativeHarnessBackup } from "./native-harness-backup-cleanup.js";
import { durableNativeHarnessStorage, NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS, NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS,
  persistNativeHarnessBackup, verifyDurableNativeHarnessBackup } from "./native-harness-backup-storage.js";
import { REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT } from "./remote-runner-recovery-diagnostics.js";

/**
 * A failed run can leave its Runner alive in the sandbox with a turn that never ends (smarty-dev#24907).
 * With this switch on, such an orphan is stopped once its deadline passed, and only after its session was
 * copied off the box and read back:
 * - the bash call Pi had in flight when the run failed declared a timeout: its start, plus the timeout, plus
 *   10 minutes, whatever the orphan did after it;
 * - it declared none, or no tool call was in flight: 60 minutes after the orphan's last output.
 * Anything else (another harness, a conversation file that cannot be read) has no deadline.
 */
export const ORPHAN_RUNNER_DEADLINE_SWITCH = "PAPERCLIP_ORPHAN_RUNNER_DEADLINE";
export function orphanRunnerDeadlineEnabled(): boolean {
  return process.env[ORPHAN_RUNNER_DEADLINE_SWITCH] === "on";
}

export const ORPHAN_TOOL_TIMEOUT_MARGIN_MS = 10 * 60_000;
export const ORPHAN_NO_OUTPUT_MS = 60 * 60_000;
/** The recheck after the deadline: the refusal carries the deadline plus this. */
export const ORPHAN_RECHECK_AFTER_DEADLINE_MS = 5 * 60_000;
const COPY_SCHEMA = "paperclip.orphan-runner-copy.v1";
// The same re-creatable tool stores the Pi checkpoint leaves out (native-session-executor.ts).
const PI_HOME_EXCLUDED_ENTRIES = ["data/pnpm", ".rustup", ".cargo", "cache", "node-compile-cache", ".npm/_cacache"];

/**
 * Read-only facts from the holder's session directory, on the box clock:
 * - the Runner outbox: how many events no controller acknowledged, and the newest `emittedAt`;
 * - Pi's own conversation file (`runner/pi-sessions/<digest>/pi-home/.../sessions/*.jsonl`, newest): on the
 *   active branch, the last tool call that had no tool result when the run failed (argument 2, epoch ms), with
 *   its entry time and its declared `timeout`.
 */
export const ORPHAN_RUNNER_FACTS_SCRIPT = [
  "const fs=require('fs'),path=require('path');",
  "const dir=process.argv[1],failedAt=Number(process.argv[2]),runnerDir=path.join(dir,'runner');",
  "const out={nowMs:Date.now(),outbox:null,pi:{state:'absent'}};",
  "const read=(f,max)=>{const st=fs.lstatSync(f);if(!st.isFile()||st.size>max)return null;return fs.readFileSync(f,'utf8')};",
  "try{const raw=read(path.join(runnerDir,'runner-state.json'),256*1024*1024);const s=raw&&JSON.parse(raw);",
  "if(s&&Array.isArray(s.outbox)){let last=null;for(const e of s.outbox){",
  "const t=Date.parse(e&&e.envelope&&e.envelope.payload&&e.envelope.payload.emittedAt);",
  "if(Number.isFinite(t)&&(last===null||t>last))last=t}out.outbox={count:s.outbox.length,lastEmittedAtMs:last}}}catch{}",
  "const piRoot=path.join(runnerDir,'pi-sessions');let homes=null;",
  "try{if(fs.lstatSync(piRoot).isDirectory())homes=fs.readdirSync(piRoot).map(d=>path.join(piRoot,d,'pi-home'))}catch{}",
  "if(homes){out.pi={state:'unreadable'};",
  "const skip=new Set(['node_modules','pnpm','.rustup','.cargo','cache','.cache','node-compile-cache','.npm']);",
  "const files=[];let visited=0;",
  "const walk=(d,depth,inSessions)=>{if(depth>8)return;let es;try{es=fs.readdirSync(d,{withFileTypes:true})}catch{return}",
  "for(const e of es){if(++visited>50000)return;const p=path.join(d,e.name);",
  "if(e.isDirectory()){if(!skip.has(e.name))walk(p,depth+1,inSessions||e.name==='sessions')}",
  "else if(e.isFile()&&inSessions&&e.name.endsWith('.jsonl')){try{files.push({p,m:fs.statSync(p).mtimeMs})}catch{}}}};",
  "for(const home of homes)walk(home,0,false);",
  "files.sort((a,b)=>b.m-a.m);",
  "for(const {p} of files){let raw;try{raw=read(p,128*1024*1024)}catch{continue}if(!raw)continue;",
  "const entries=[];for(const line of raw.split(String.fromCharCode(10))){if(!line.trim())continue;",
  "try{const v=JSON.parse(line);if(v&&typeof v==='object')entries.push(v)}catch{}}",
  "if(!entries.length||entries[0].type!=='session')continue;",
  "const byId=new Map();for(const e of entries)if(typeof e.id==='string')byId.set(e.id,e);",
  "const last=entries[entries.length-1];let chain=entries;",
  "if(typeof last.id==='string'){chain=[];const seen=new Set();",
  "for(let e=last;e&&!seen.has(e.id);e=typeof e.parentId==='string'?byId.get(e.parentId):undefined){seen.add(e.id);chain.push(e)}chain.reverse()}",
  "const open=new Map();",
  "for(const e of chain){const m=e.type==='message'&&e.message;if(!m||typeof m!=='object')continue;",
  "const ts=Date.parse(e.timestamp);const at=Number.isFinite(ts)?ts:typeof m.timestamp==='number'?m.timestamp:null;",
  // Only what Pi had written when the run failed: a result after that does not close the call that was in flight.
  "if(at===null||!(at<=failedAt))continue;",
  "if(m.role==='assistant'&&Array.isArray(m.content)){for(const c of m.content)",
  "if(c&&c.type==='toolCall'&&typeof c.id==='string')open.set(c.id,{name:typeof c.name==='string'?c.name.slice(0,128):null,",
  "startedAtMs:at,timeout:c.arguments&&typeof c.arguments==='object'?c.arguments.timeout:undefined})}",
  "else if(m.role==='toolResult'&&typeof m.toolCallId==='string')open.delete(m.toolCallId)}",
  "const tools=[...open.values()],tool=tools[tools.length-1]||null;",
  "out.pi={state:'read',file:path.relative(dir,p),openTool:tool&&{name:tool.name,startedAtMs:tool.startedAtMs,",
  "timeoutSec:tool.name==='bash'&&typeof tool.timeout==='number'&&Number.isFinite(tool.timeout)&&tool.timeout>0?tool.timeout:null}};",
  "break}}",
  "process.stdout.write(JSON.stringify(out));",
].join("");

/**
 * Runner holders found by the port they hold, not by the scanned runtime root (smarty-dev#25065: on a resumed lease the
 * root can be nested and the scan finds nothing). A holder is a `paperclip-runnerd` process holding a LISTEN socket on
 * the port of its own `--connect-url listen://…:<port>/…`, whose `--state-dir` has a regular `runner-process.identity`
 * naming that pid. Prints those identity paths, one per line; argument 1 is this run's own session root.
 */
export const SANDBOX_RUNNER_PORT_OWNER_SCRIPT = [
  "const fs=require('fs'),path=require('path');const own=process.argv[1]||'',nl=String.fromCharCode(10);",
  "const listeners=new Map();",
  "for(const f of ['/proc/net/tcp','/proc/net/tcp6']){let t;try{t=fs.readFileSync(f,'utf8')}catch{continue}",
  "for(const line of t.split(nl).slice(1)){const c=line.trim().split(/\\s+/);if(c.length<10||c[3]!=='0A')continue;",
  "listeners.set(c[9],parseInt(c[1].split(':').pop(),16))}}",
  "const found=[];",
  "for(const d of fs.readdirSync('/proc')){if(!/^[0-9]+$/.test(d))continue;let a;",
  "try{a=fs.readFileSync('/proc/'+d+'/cmdline','utf8').split(String.fromCharCode(0))}catch{continue}",
  "if((a[0]||'').split('/').pop()!=='paperclip-runnerd')continue;",
  "const val=k=>{const i=a.indexOf(k);return i>=0?a[i+1]:undefined};const url=val('--connect-url'),dir=val('--state-dir');",
  "if(!url||!dir||!path.isAbsolute(dir)||/[\\t\\n]/.test(dir))continue;",
  "const m=/^listen:\\/\\/[^/]*:([0-9]{1,5})\\//.exec(url);if(!m)continue;const port=Number(m[1]);let holds=false;",
  "try{for(const fd of fs.readdirSync('/proc/'+d+'/fd')){let l;try{l=fs.readlinkSync('/proc/'+d+'/fd/'+fd)}catch{continue}",
  "const s=/^socket:\\[([0-9]+)\\]$/.exec(l);if(s&&listeners.get(s[1])===port){holds=true;break}}}catch{}",
  "if(!holds)continue;const identity=path.join(dir,'runner-process.identity');",
  "try{if(!fs.lstatSync(identity).isFile()||fs.readFileSync(identity,'utf8').split(nl)[1]!==d)continue}catch{continue}",
  "if(path.dirname(dir)===own)continue;found.push(identity)}",
  "process.stdout.write(found.join(nl));",
].join("");

const RUNNER_RUNTIME_SUFFIX = "/.paperclip-runtime/paperclip-runner";
const RUNNER_IDENTITY_LAYOUT = /\/\.paperclip-runtime\/paperclip-runner\/sessions\/[^/]+\/runner\/runner-process\.identity$/;

/** The box's lease root: the working directory a runtime root sits in, above any realized workspace allocation. */
export function sandboxLeaseRoot(runtimeRoot: string): string {
  const cwd = runtimeRoot.endsWith(RUNNER_RUNTIME_SUFFIX) ? runtimeRoot.slice(0, -RUNNER_RUNTIME_SUFFIX.length) : runtimeRoot;
  const allocation = cwd.indexOf("/.paperclip-workspaces/");
  return allocation > 0 ? cwd.slice(0, allocation) : cwd;
}

/**
 * Identity paths of port holders the root scan cannot see (outside `<runtimeRoot>/sessions/`), in a Runner session's
 * own layout under the box's lease root, so a foreign process is never matched; null when unreadable.
 */
export async function findSandboxRunnerPortOwners(runner: CommandManagedRuntimeRunner, input: { runtimeRoot: string;
  ownSessionRoot: string }): Promise<string[] | null> {
  const result = await runner.execute({
    command: "sh", args: ["-c", 'exec node -e "$1" "$2"', "paperclip-runner-port-owners", SANDBOX_RUNNER_PORT_OWNER_SCRIPT,
      input.ownSessionRoot],
    bypassSession: true, timeoutMs: 15_000,
  }).catch(() => null);
  if (!result || result.timedOut || result.exitCode !== 0) return null;
  const scanned = posix.join(input.runtimeRoot, "sessions") + "/";
  const leaseRoot = sandboxLeaseRoot(input.runtimeRoot) + "/";
  return [...new Set(result.stdout.split("\n").map(line => line.trim()))].filter(path => path.startsWith(leaseRoot)
    && posix.normalize(path) === path && RUNNER_IDENTITY_LAYOUT.test(path) && !path.startsWith(scanned) && !/[\t\r]/.test(path));
}

export type OrphanRunnerFacts = {
  nowMs: number;
  outbox: { count: number; lastEmittedAtMs: number | null } | null;
  pi: { state: "absent" | "unreadable" }
    | { state: "read"; file: string;
      openTool: { name: string | null; startedAtMs: number | null; timeoutSec: number | null } | null };
};

export type OrphanRunnerHolder = {
  identityPath: string; nonce: string; pid: number; runnerInstanceId: string; processStartFingerprint: string | null;
  runId: string | null;
};

function holderSessionRoot(holder: OrphanRunnerHolder) {
  return posix.dirname(posix.dirname(holder.identityPath));
}

async function readOrphanRunnerFacts(runner: CommandManagedRuntimeRunner, holder: OrphanRunnerHolder, failedAt: Date)
  : Promise<OrphanRunnerFacts | null> {
  const result = await runner.execute({
    command: "sh", args: ["-c", 'exec node -e "$1" "$2" "$3"', "paperclip-orphan-runner-facts", ORPHAN_RUNNER_FACTS_SCRIPT,
      holderSessionRoot(holder), String(failedAt.getTime())],
    bypassSession: true, timeoutMs: 30_000,
  }).catch(() => null);
  if (!result || result.timedOut || result.exitCode !== 0) return null;
  try {
    const facts = JSON.parse(result.stdout.trim()) as OrphanRunnerFacts;
    return facts && Number.isFinite(facts.nowMs) && facts.pi ? facts : null;
  } catch { return null; }
}

export type OrphanRunnerDeadline = {
  basis: "tool_timeout" | "no_output";
  /** On this server's clock. */
  deadlineAt: number;
  /** On the clock where the basis was measured: the box for the tool and the outbox, the database for stored events. */
  measuredOn: "box" | "database";
  toolName: string | null;
  toolTimeoutSec: number | null;
  toolStartedAt: string | null;
  lastOutputAt: string | null;
  piFile: string;
};

/** The deadline from the box's facts, or null when there is none (not Pi, or its file cannot be read). */
export async function orphanRunnerDeadline(db: Db, input: { companyId: string; holderRunId: string;
  runnerInstanceId: string; facts: OrphanRunnerFacts; now?: number }): Promise<OrphanRunnerDeadline | null> {
  const { facts } = input;
  if (facts.pi.state !== "read") return null;
  const now = input.now ?? Date.now();
  const tool = facts.pi.openTool;
  if (tool?.timeoutSec) {
    if (tool.startedAtMs === null || !Number.isFinite(tool.startedAtMs)) return null;
    const boxDeadline = tool.startedAtMs + tool.timeoutSec * 1000 + ORPHAN_TOOL_TIMEOUT_MARGIN_MS;
    return { basis: "tool_timeout", deadlineAt: now + (boxDeadline - facts.nowMs), measuredOn: "box", toolName: tool.name,
      toolTimeoutSec: tool.timeoutSec, toolStartedAt: new Date(tool.startedAtMs).toISOString(), lastOutputAt: null,
      piFile: facts.pi.file };
  }
  const toolFields = { toolName: tool?.name ?? null, toolTimeoutSec: null,
    toolStartedAt: tool?.startedAtMs ? new Date(tool.startedAtMs).toISOString() : null, piFile: facts.pi.file };
  // The outbox holds exactly what the orphan produced after its controller lost it: nothing acknowledges it.
  if (facts.outbox && facts.outbox.count > 0 && facts.outbox.lastEmittedAtMs !== null) {
    const boxDeadline = facts.outbox.lastEmittedAtMs + ORPHAN_NO_OUTPUT_MS;
    return { basis: "no_output", deadlineAt: now + (boxDeadline - facts.nowMs), measuredOn: "box",
      lastOutputAt: new Date(facts.outbox.lastEmittedAtMs).toISOString(), ...toolFields };
  }
  // An empty outbox: its last output is the newest event a controller stored from this Runner.
  const [stored] = await db.select({ at: max(heartbeatRunEvents.createdAt) }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, input.companyId), eq(heartbeatRunEvents.runId, input.holderRunId),
    eq(heartbeatRunEvents.sourceInstanceId, input.runnerInstanceId)));
  const [run] = await db.select({ startedAt: heartbeatRuns.startedAt, createdAt: heartbeatRuns.createdAt }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.holderRunId)));
  const last = stored?.at ?? run?.startedAt ?? run?.createdAt;
  if (!last) return null;
  const [clock] = await db.execute<{ now: Date }>(sql`select clock_timestamp() as now`);
  const lastAt = new Date(last).getTime();
  return { basis: "no_output", deadlineAt: now + (lastAt + ORPHAN_NO_OUTPUT_MS - new Date(clock.now).getTime()),
    measuredOn: "database", lastOutputAt: new Date(lastAt).toISOString(), ...toolFields };
}

/** Signal the verified holder and every process under it (SIGSTOP to freeze it for the copy, SIGCONT to thaw). */
export const ORPHAN_RUNNER_TREE_SIGNAL_SCRIPT = [
  "const fs=require('fs');const root=process.argv[1],sig='SIG'+process.argv[2];",
  "const children=()=>{const m=new Map();for(const d of fs.readdirSync('/proc')){if(!/^[0-9]+$/.test(d))continue;",
  "let s;try{s=fs.readFileSync('/proc/'+d+'/stat','utf8')}catch{continue}",
  "const parent=s.slice(s.lastIndexOf(') ')+2).split(' ')[1];if(!m.has(parent))m.set(parent,[]);m.get(parent).push(d)}return m};",
  "const done=new Set();",
  "for(let pass=0;pass<5;pass++){const m=children(),queue=[root];let added=0;",
  "while(queue.length){const p=queue.shift();if(!done.has(p)){try{process.kill(Number(p),sig);done.add(p);added++}",
  "catch(e){if(e.code!=='ESRCH')process.exit(49)}}for(const c of m.get(p)||[])queue.push(c)}if(!added)break}",
  "process.stdout.write(String(done.size));",
].join("");

async function signalOrphanRunnerTree(runner: CommandManagedRuntimeRunner, holder: OrphanRunnerHolder,
  signal: "STOP" | "CONT"): Promise<number | null> {
  const result = await runner.execute({
    command: "sh",
    args: ["-c", `${REMOTE_RECOVERY_PROCESS_CHECK_SCRIPT}; exec node -e "$7" "$pid" "$6"`,
      "paperclip-orphan-runner-signal", holder.identityPath, holder.nonce, holder.runnerInstanceId, String(holder.pid),
      holder.processStartFingerprint ?? "", signal, ORPHAN_RUNNER_TREE_SIGNAL_SCRIPT],
    bypassSession: true, timeoutMs: 15_000,
  }).catch(() => null);
  if (!result || result.timedOut || result.exitCode !== 0) return null;
  const count = Number(result.stdout.trim());
  return Number.isSafeInteger(count) && count > 0 ? count : null;
}

export type OrphanRunnerCopyReceipt = {
  scopeDigest: string; manifestSha256: string; bytes: number; files: number; storage: "durable" | "server";
  verified: true; copiedAt: string;
};

async function measure(root: string): Promise<{ bytes: number; files: number }> {
  let bytes = 0, files = 0;
  const visit = async (dir: string): Promise<void> => {
    for (const entry of await readdir(dir, { withFileTypes: true })) {
      const path = join(dir, entry.name);
      if (entry.isDirectory()) await visit(path);
      else if (entry.isFile()) { files++; bytes += (await lstat(path)).size; }
    }
  };
  await visit(root);
  return { bytes, files };
}

/** Copy the frozen holder's Runner directory (its state, outbox and Pi conversation) off the box, then read it back. */
async function copyOrphanRunnerSession(db: Db, input: { companyId: string; agentId: string; retiringRunId: string;
  holderRunId: string; holder: OrphanRunnerHolder; runner: CommandManagedRuntimeRunner; providerLeaseId: string | null;
  deadline: OrphanRunnerDeadline }): Promise<OrphanRunnerCopyReceipt> {
  const [run] = await db.select({ issueId: heartbeatRuns.nativeIssueId }).from(heartbeatRuns)
    .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.holderRunId)));
  if (!run?.issueId) throw new Error("orphan_runner_copy_issue_missing");
  const durable = durableNativeHarnessStorage();
  const storage = durable ?? getStorageService();
  const { syncRemoteRunnerDirectoryOut } = await import("./native-session-executor.js");
  const sessionDirectory = posix.basename(holderSessionRoot(input.holder));
  const scratch = await mkdtemp(join(os.tmpdir(), "pc-orphan-runner-copy-"));
  try {
    const root = join(scratch, "copy");
    await mkdir(root, { mode: 0o700 });
    const target = join(root, "runner");
    await syncRemoteRunnerDirectoryOut({ runner: input.runner, sourcePath: posix.dirname(input.holder.identityPath),
      targetPath: target, mode: 0o700,
      excludeEntries: PI_HOME_EXCLUDED_ENTRIES.map(entry => `pi-sessions/${sessionDirectory}/pi-home/${entry}`) });
    if (!existsSync(target)) throw new Error("orphan_runner_copy_source_missing");
    const { bytes, files } = await measure(target);
    const copiedAt = new Date().toISOString();
    const manifest = JSON.stringify({ schema: COPY_SCHEMA, companyId: input.companyId, agentId: input.agentId,
      issueId: run.issueId, holderRunId: input.holderRunId, runnerInstanceId: input.holder.runnerInstanceId,
      retiredByRunId: input.retiringRunId, sessionDirectory, providerLeaseId: input.providerLeaseId,
      deadline: input.deadline, copiedAt, directories: [{ name: "runner", bytes, files }] });
    await writeFile(join(root, "manifest.json"), manifest, { mode: 0o600 });
    // Its own scope: the copy never replaces the session's restorable backup.
    const scopeDigest = createHash("sha256").update(JSON.stringify([COPY_SCHEMA, input.companyId, input.holderRunId,
      input.holder.runnerInstanceId])).digest("hex");
    const manifestSha256 = `sha256:${createHash("sha256").update(manifest).digest("hex")}`;
    await persistNativeHarnessBackup({ db, storage, scopeDigest, root,
      owner: { kind: "orphan_runner", companyId: input.companyId, agentId: input.agentId, issueId: run.issueId,
        runId: input.holderRunId, retiringRunId: input.retiringRunId },
      transferIdleTimeoutMs: NATIVE_HARNESS_UPLOAD_IDLE_TIMEOUT_MS });
    if (!await verifyDurableNativeHarnessBackup({ db, storage, companyId: input.companyId, scopeDigest, manifestSha256,
      downloadIdleTimeoutMs: NATIVE_HARNESS_DOWNLOAD_IDLE_TIMEOUT_MS })) throw new Error("orphan_runner_copy_unverified");
    return { scopeDigest, manifestSha256, bytes, files, storage: durable ? "durable" : "server", verified: true, copiedAt };
  } finally { await removeNativeHarnessBackup(scratch); }
}

export type OrphanRunnerDeadlineStop = {
  deadline: OrphanRunnerDeadline;
  copy: OrphanRunnerCopyReceipt;
  /** Thaw the frozen holder once its TERM is pending, so it handles that TERM. */
  thaw: () => Promise<void>;
};

/**
 * For a failed run's holder with no other proof: returns a stop when its deadline passed and its session was copied
 * and read back (the holder is then frozen). Otherwise throws the refusal, carrying when to recheck it.
 */
export async function settleOrphanRunnerDeadline(db: Db, input: { companyId: string; agentId: string; retiringRunId: string;
  holderRunId: string; holder: OrphanRunnerHolder; runner: CommandManagedRuntimeRunner; providerLeaseId: string | null;
  refuse: (recheckUntil?: number) => Error; onLog?: (stream: "stdout" | "stderr", chunk: string) => Promise<void> })
  : Promise<OrphanRunnerDeadlineStop> {
  const log = (stream: "stdout" | "stderr", line: string) => input.onLog?.(stream, `[paperclip-runner] ${line}\n`).catch(() => undefined);
  let facts: OrphanRunnerFacts | null = null, deadline: OrphanRunnerDeadline | null = null;
  try {
    const [failed] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, input.companyId), eq(heartbeatRuns.id, input.holderRunId)));
    facts = failed?.finishedAt ? await readOrphanRunnerFacts(input.runner, input.holder, failed.finishedAt) : null;
    deadline = facts ? await orphanRunnerDeadline(db, { companyId: input.companyId, holderRunId: input.holderRunId,
      runnerInstanceId: input.holder.runnerInstanceId, facts }) : null;
  } catch (error) {
    // Reading the deadline never turns the typed refusal into another failure.
    facts = null;
    await log("stderr", `Reading the failed run ${input.holderRunId}'s Runner deadline failed: ${
      (error instanceof Error ? error.message : String(error)).replace(/[\r\n]+/g, " ").slice(0, 300)}`);
  }
  if (!deadline) {
    await log("stdout", `The failed run ${input.holderRunId}'s Runner has no deadline: ${!facts ? "its session could not be read"
      : facts.pi.state === "absent" ? "it is not a Pi session" : facts.pi.state === "unreadable"
        ? "its Pi conversation could not be read" : "its open tool call or its last output has no time"}.`);
    throw input.refuse();
  }
  const recheckUntil = deadline.deadlineAt + ORPHAN_RECHECK_AFTER_DEADLINE_MS;
  const at = new Date(deadline.deadlineAt).toISOString();
  if (Date.now() < deadline.deadlineAt) {
    await log("stdout", `The failed run ${input.holderRunId}'s Runner has not reached its deadline; it is stopped at ${at} (${deadline.basis}).`);
    throw input.refuse(recheckUntil);
  }
  const record = async (error: unknown) => {
    const code = (error instanceof Error ? error.message : String(error)).replace(/[\r\n]+/g, " ").slice(0, 300);
    await log("stderr", `The failed run ${input.holderRunId}'s Runner passed its deadline (${at}), but its session was not copied (${code}); it is not stopped.`);
    await persistActivity(db, { companyId: input.companyId, actorType: "system", actorId: "native-runtime", agentId: input.agentId,
      action: "native.orphan_runner_copy_failed", entityType: "heartbeat_run", entityId: input.holderRunId, runId: input.holderRunId,
      details: { retiringRunId: input.retiringRunId, holderRunnerInstanceId: input.holder.runnerInstanceId, error: code, deadline },
    }).catch(() => undefined);
  };
  if (await signalOrphanRunnerTree(input.runner, input.holder, "STOP") === null) {
    await signalOrphanRunnerTree(input.runner, input.holder, "CONT");
    await record(new Error("orphan_runner_freeze_failed"));
    throw input.refuse(recheckUntil);
  }
  let copy: OrphanRunnerCopyReceipt;
  try {
    copy = await copyOrphanRunnerSession(db, { ...input, deadline });
  } catch (error) {
    await signalOrphanRunnerTree(input.runner, input.holder, "CONT");
    await record(error);
    throw input.refuse(recheckUntil);
  }
  await log("stdout", `Copied the failed run ${input.holderRunId}'s Runner session off the sandbox (${copy.files} files, ${copy.bytes} bytes, ${copy.manifestSha256}); stopping it at its deadline ${at} (${deadline.basis}).`);
  return { deadline, copy, thaw: async () => { await signalOrphanRunnerTree(input.runner, input.holder, "CONT"); } };
}
