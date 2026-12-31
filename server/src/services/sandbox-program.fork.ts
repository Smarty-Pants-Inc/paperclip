import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { sandboxPrograms } from "@paperclipai/db";

export type Program = typeof sandboxPrograms.$inferSelect;
export const PROGRAM_SERVICE = "still-running";
export const PROGRAM_LIMIT_MS = 3 * 60 * 60_000;
export const CHECK_MS = 60_000;

/** One switch. A malformed limit must never turn it on. Bytes are per result. */
export function programLimits(value = process.env.PAPERCLIP_STILL_RUNNING) {
  const match = /^([123]):([1-9][0-9]{0,6})$/.exec(value === "on" ? "3:1048576" : value ?? "");
  return match && Number(match[2]) <= 1048576 ? { count: Number(match[1]), bytes: Number(match[2]) } : null;
}

export function programName(value: unknown): string {
  if (typeof value !== "string" || !/^[A-Za-z][A-Za-z0-9_-]{0,47}$/.test(value)) throw new Error("Invalid program name");
  return value;
}

// These commands run only on a bound remote sandbox, never on the server or
// through Runner. The directory is exclusive to this receipt. No guest PID,
// path, exit text or log becomes a command, a host path or a monitor deadline.
const guest = String.raw`
import json, os, stat, sys, time
from pathlib import Path
name, token, end, limit = sys.argv[1:]
end, limit = int(end)/1000, int(limit)
os.umask(0o077)
scratch = Path.home() / 'scratch' / name / token
def identity(pid):
    fields = Path('/proc', str(pid), 'stat').read_text().rsplit(')', 1)[1].split()
    if fields[0] in ('Z','X'): raise ProcessLookupError()
    return [pid, fields[19], Path('/proc/sys/kernel/random/boot_id').read_text().strip()]
def marker(key, data):
    tmp = scratch / (key+'.tmp')
    with open(tmp,'x') as f: json.dump(data,f)
    os.replace(tmp,scratch/key)
`;

// Consume the pipe continuously but retain only a bounded tail in scratch.
// The shell has its own group so a deadline cannot signal Runner (or a PID
// read back from an agent-written file). Never inherit the RPC's streams.
const launch = guest + String.raw`
import selectors, signal, subprocess, tempfile
script = str(Path.cwd() / (name+'.sh'))
if not stat.S_ISREG(os.lstat(script).st_mode) or time.time() >= end: sys.exit(2)
scratch.mkdir(mode=0o700,parents=True)
pid = os.fork()
if pid:
    for i in range(200):
        if (scratch/'pid').exists(): print('started'); sys.exit(0)
        time.sleep(.01)
    sys.exit(3)
os.setsid()
for fd in range(3): os.dup2(os.open(os.devnull,os.O_RDWR),fd)
os.closerange(3,65536)
marker('pid',identity(os.getpid()))
env = {k:os.environ[k] for k in ('HOME','PATH','LANG','USER') if k in os.environ}
env.update(TMPDIR=str(scratch),PROGRAM_SCRATCH=str(scratch),TASK_FOLDER=os.getcwd())
p = subprocess.Popen(['/bin/sh',script],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
    cwd=scratch, env=env, start_new_session=True)
s = selectors.DefaultSelector()
s.register(p.stdout,selectors.EVENT_READ)
log = open(scratch/'output','x+b')
size = 0
while True:
    if time.time() >= end:
        os.killpg(p.pid,signal.SIGKILL)
        p.wait(); code = 'timeout'; break
    if s.select(min(1,max(0,end-time.time()))):
        block = os.read(p.stdout.fileno(),65536)
        if not block:
            try: code = p.wait(timeout=max(0,end-time.time())); break
            except subprocess.TimeoutExpired: continue
        size += len(block)
        block = block[-limit:]
        offset = (size-len(block))%limit
        log.seek(offset); log.write(block[:limit-offset])
        log.seek(0); log.write(block[limit-offset:])
    elif p.poll() is not None: code = p.returncode; break
# Publish from the original open file, not a pathname the script can swap.
log.seek(0); data = log.read(limit); log.close()
if size>limit: data = data[size%limit:]+data[:size%limit]
with tempfile.NamedTemporaryFile(dir='.',delete=False) as f: f.write(data)
os.replace(f.name,name+'.log')
marker('exit',code)
`;

const check = guest + String.raw`
# Read regular files only, relative to one pinned directory; never wait on a fifo.
try: root = os.open(scratch,os.O_DIRECTORY|os.O_NOFOLLOW)
except OSError: print('lost'); sys.exit(0)
def read(key,n):
    fd = os.open(key,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW,dir_fd=root)
    if not stat.S_ISREG(os.fstat(fd).st_mode): raise ValueError()
    with os.fdopen(fd,'rb') as f: return f.read(n)
try:
    try: code = json.loads(read('exit',32))
    except FileNotFoundError:
        saved = json.loads(read('pid',128))
        if type(saved[0]) != int or saved[0] < 2: raise ValueError()
        try: alive = identity(saved[0]) == saved
        except OSError: alive = False
        if alive: print('running'); sys.exit(0)
        # The wrapper may have finished between the first read and /proc.
        code = json.loads(read('exit',32))
    if code!='timeout' and (type(code)!=int or not -127<=code<=255): raise ValueError()
    result = os.lstat(name+'.log')
    if not stat.S_ISREG(result.st_mode) or result.st_size>limit: raise ValueError()
    print(code)
except (ValueError,IndexError,KeyError,TypeError,OSError,OverflowError): print('lost')
`;

export async function guestProgram(runner: Pick<CommandManagedRuntimeRunner, "execute">, cwd: string,
  job: Pick<Program, "name" | "id" | "deadline">, start: boolean) {
  const limits = programLimits();
  if (!limits || !/^[0-9a-f-]{36}$/.test(job.id) || !cwd.startsWith("/")) throw new Error("Invalid sandbox program binding");
  // A worker must confirm coverage and strip this invalid Python option. A
  // pre-extension worker cannot quietly launch a program on a shorter TTL.
  const result = await runner.execute({ command: "/usr/bin/python3", cwd, bypassSession: true, timeoutMs: 15_000,
    sandboxProgramDeadline: job.deadline.getTime(),
    args: ["--paperclip-program-v1", "-I", "-S", "-c", start ? launch : check, programName(job.name), job.id, String(job.deadline.getTime()), String(limits.bytes)] });
  const line = result.stdout.trim();
  if (result.timedOut || result.exitCode !== 0 || !(start ? line === "started" : /^(running|lost|timeout|-?\d{1,3})$/.test(line))) {
    throw new Error("Sandbox program did not confirm the operation");
  }
  return line;
}

export function programOutcome(job: Pick<Program, "name" | "deadline">, line: string) {
  const subject = `Your program ${programName(job.name)}`;
  if (line === "timeout") return `${subject} didn't finish by ${job.deadline.toISOString()}.`;
  if (line === "lost") return `${subject} was stopped or the sandbox was lost; no confirmed exit.`;
  const code = Number(line);
  if (!Number.isInteger(code) || code < -127 || code > 255) throw new Error("Invalid program exit");
  return `${subject} ended, ${code < 0 ? `killed by signal ${-code}` : `exit code ${code}`}, result in ${job.name}.log.`;
}
