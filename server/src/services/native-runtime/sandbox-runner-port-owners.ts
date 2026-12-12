import { posix } from "node:path";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";

/**
 * Runner holders found by the port they hold, not by the scanned runtime root (smarty-dev#25065). On a resumed lease
 * the runtime root is derived from a working directory that can be a realized, even nested, workspace allocation;
 * a scan under it then finds no Runner while one still holds the sandbox's Runner port, and the new Runner cannot
 * bind. A holder is a `paperclip-runnerd` process holding a LISTEN socket on the port of its own
 * `--connect-url listen://…:<port>/…`, whose `--state-dir` has a regular `runner-process.identity` naming that pid.
 * Prints those identity paths, one per line; argument 1 is this run's own session root, which is never listed.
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
 * own layout under the box's lease root, so a foreign process is never matched; null when they cannot be listed.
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
