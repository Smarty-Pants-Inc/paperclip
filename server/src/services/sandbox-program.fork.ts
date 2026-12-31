import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { sandboxPrograms } from "@paperclipai/db";

export type Program = typeof sandboxPrograms.$inferSelect;
export const PROGRAM_SERVICE = "still-running";
export const PROGRAM_LIMIT_MS = 3 * 60 * 60_000;
export const CHECK_MS = 60_000;

/** One switch. A malformed limit must never turn it on. Bytes are per result. */
export function programLimits(value = process.env.PAPERCLIP_STILL_RUNNING) {
  const [size = "", ...options] = (value ?? "").split(",");
  const match = /^([123]):([1-9][0-9]{0,6})(?::([1-9][0-9]{0,5}))?$/.exec(size === "on" ? "3:1048576" : size);
  if (!match || Number(match[2]) > 1048576) return null;
  const trial: { since?: number; until?: number; hours?: number } = {};
  for (const option of options) {
    const [key, text] = option.split(/=(.*)/);
    if (key === "hours") {
      if (trial.hours !== undefined || !text || !/^[1-9][0-9]{0,8}$/.test(text)) return null;
      trial.hours = Number(text);
      continue;
    }
    if ((key !== "since" && key !== "until") || trial[key] !== undefined || !text ||
        !/^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ$/.test(text)) return null;
    const at = Date.parse(text);
    if (!Number.isFinite(at) || new Date(at).toISOString() !== text.replace("Z", ".000Z")) return null;
    trial[key] = at;
  }
  if (trial.hours !== undefined && trial.since === undefined) return null;
  if (trial.since !== undefined && trial.until !== undefined && trial.since >= trial.until) return null;
  // Admission alone checks these times. A valid, elapsed grant must keep
  // the checker and queue working for programs that were already admitted.
  return { count: Number(match[1]), bytes: Number(match[2]), company: Number(match[3] ?? 15), ...trial };
}

/** Which environments may leave a program running. Named, never "all but": unset, empty or malformed means none.
 * Leave out every environment whose agents read text from outside. Asked at a start only, so a program already admitted ends as usual. */
export function programEnvironments(value = process.env.PAPERCLIP_STILL_RUNNING_ENVIRONMENTS): ReadonlySet<string> {
  const ids = (value ?? "").split(",").map(id => id.trim().toLowerCase());
  return new Set(ids.every(id => /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/.test(id)) ? ids : []);
}

// Only host-authored messages of this type may reach the model. Transport
// errors, guest output and database details never become refusal text.
export class ProgramRefusal extends Error {
  constructor(reason: string, readonly advice?: string) { super(reason); }
}
export function programRefused(reason: string, advice = "run the test as an ordinary command in this turn if permitted") {
  return { programStarted: false, message: `${reason}; ${advice}.` };
}

export function programName(value: unknown): string {
  if (typeof value !== "string" || !/^[A-Za-z][A-Za-z0-9_-]{0,47}$/.test(value)) throw new ProgramRefusal("Invalid program name");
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
// Adopt double-forked daemons too. Only signal our own unreaped children,
// never Runner, a group chosen by the script or a PID from scratch.
const launch = guest + String.raw`
import ctypes, selectors, signal, subprocess, tempfile
script = str(Path.cwd() / (name+'.sh'))
try:
    if not stat.S_ISREG(os.lstat(script).st_mode) or time.time() >= end: raise ValueError()
    scratch.mkdir(mode=0o700,parents=True)
except (OSError,ValueError): print('refused'); sys.exit(0)
pid = os.fork()
if pid:
    for i in range(200):
        if (scratch/'pid').exists(): print('started'); sys.exit(0)
        time.sleep(.01)
    sys.exit(3)
os.setsid()
for fd in range(3): os.dup2(os.open(os.devnull,os.O_RDWR),fd)
os.closerange(3,65536)
PR_SET_CHILD_SUBREAPER = 36
if ctypes.CDLL(None).prctl(PR_SET_CHILD_SUBREAPER,1,0,0,0) != 0: sys.exit(4)
children = Path('/proc/self/task',str(os.getpid()),'children')
children.read_text() # refuse to launch if we cannot enumerate our children
signal.signal(signal.SIGCHLD,signal.SIG_DFL)
stopped = False
def stop(*_):
    global stopped
    stopped = True
for sig in (signal.SIGTERM,signal.SIGHUP,signal.SIGINT,signal.SIGQUIT): signal.signal(sig,stop)
def reap():
    # Single-threaded, no SIGCHLD handler. No PID in this batch can be
    # reused before waitpid. Each death adopts the next layer of children.
    while True:
        batch = [int(pid) for pid in children.read_text().split()]
        if not batch: return
        for pid in batch:
            try: os.kill(pid,signal.SIGKILL)
            except ProcessLookupError: pass
        for pid in batch: os.waitpid(pid,0)
env = {k:os.environ[k] for k in ('HOME','PATH','LANG','USER') if k in os.environ}
env.update(TMPDIR=str(scratch),PROGRAM_SCRATCH=str(scratch),TASK_FOLDER=os.getcwd())
s = selectors.DefaultSelector()
log = open(scratch/'output','x+b')
size = 0
def append(block):
    global size
    size += len(block)
    block = block[-limit:]
    offset = (size-len(block))%limit
    log.seek(offset); log.write(block[:limit-offset])
    log.seek(0); log.write(block[limit-offset:])
try:
    p = subprocess.Popen(['/bin/sh',script],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
        cwd=scratch, env=env, start_new_session=True)
    s.register(p.stdout,selectors.EVENT_READ)
    marker('pid',identity(os.getpid()))
    while True:
        if stopped: code = 'lost'; break
        if (scratch/'yield').exists(): code = 'changed'; break
        if time.time() >= end: code = 'timeout'; break
        code = p.poll()
        if code is not None: break
        wait = min(.25,max(0,end-time.time()))
        if s.select(wait):
            block = os.read(p.stdout.fileno(),65536)
            if block: append(block)
            else:
                try: code = p.wait(timeout=wait); break
                except subprocess.TimeoutExpired: pass
finally: reap()
# Even a descendant that kept stdout open cannot keep the test alive.
while s.select(0):
    block = os.read(p.stdout.fileno(),65536)
    if not block: break
    append(block)
# Publish from the original open file, not a pathname the script can swap.
log.seek(0); data = log.read(limit); log.close()
if size>limit: data = data[size%limit:]+data[:size%limit]
# Atomic create, never replace a file (or symlink) from another turn.
with tempfile.NamedTemporaryFile(dir='.') as f:
    f.write(data); f.flush()
    try: os.link(f.name,name+'.log')
    except FileExistsError:
        os.link(f.name,name+'.'+token+'.log')
        if type(code)==int: code = 'alternate:'+str(code)
marker('exit',code)
`;

// The wrapper can be blocked waiting for a quiet script. Ask it to end its
// descendants and acknowledge publication before the writer captures again.
const yieldToSave = guest + String.raw`
try: root = os.open(scratch,os.O_DIRECTORY|os.O_NOFOLLOW)
except FileNotFoundError: print('lost'); sys.exit(0)
try: os.close(os.open('yield',os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600,dir_fd=root))
except FileExistsError: pass
for i in range(100):
    try: os.stat('exit',dir_fd=root,follow_symlinks=False); print('ended'); sys.exit(0)
    except FileNotFoundError: time.sleep(.05)
sys.exit(2)
`;

// Stop runs outside Runner, including on the first use of a thawed box.
// The wrapper knows the tree; never signal a PID supplied by a guest file.
// Its exit is written AFTER reap(). Also wait for the wrapper itself to go.
const interrupt = guest + String.raw`
import uuid
def wrapper():
    # The wrapper's own command line names this receipt. A script can empty
    # or remove its scratch folder, but cannot change that.
    mark = ('PR_SET_'+'CHILD_SUBREAPER').encode()
    for pid in os.listdir('/proc'):
        if not pid.isdigit() or int(pid) == os.getpid(): continue
        try: args = Path('/proc',pid,'cmdline').read_bytes().split(b'\0')
        except OSError: continue
        if token.encode() in args and any(mark in arg for arg in args): return True
    return False
try:
    # Winning the launcher's exclusive mkdir rules out even a late fork,
    # unless the wrapper lives and its folder was removed under it.
    scratch.mkdir(mode=0o700,parents=True)
    if not wrapper():
        marker('never-started',token)
        print('ended'); sys.exit(0)
except FileExistsError: pass
root = os.open(scratch,os.O_DIRECTORY|os.O_NOFOLLOW)
try: os.close(os.open('yield',os.O_CREAT|os.O_EXCL|os.O_WRONLY,0o600,dir_fd=root))
except FileExistsError: pass
def read(key):
    fd = os.open(key,os.O_RDONLY|os.O_NONBLOCK|os.O_NOFOLLOW,dir_fd=root)
    with os.fdopen(fd,'rb') as f:
        if not stat.S_ISREG(os.fstat(fd).st_mode): raise ValueError()
        return json.loads(f.read(256))
def there(key):
    try: read(key); return True
    except (OSError,ValueError): return False
for _ in range(60):
    if not wrapper(): break
    time.sleep(.025)
else: sys.exit(2)
# The wrapper is gone. Its exit is written after it has ended its tree.
if there('exit') or there('never-started'): print('ended'); sys.exit(0)
try:
    # A thaw can keep processes; a different kernel boot cannot.
    if uuid.UUID(read('pid')[2]) != uuid.UUID(Path('/proc/sys/kernel/random/boot_id').read_text().strip()): print('ended'); sys.exit(0)
except (OSError,ValueError,LookupError,TypeError,AttributeError): pass
print('orphaned')
`;

export type StopExec = (input: { command: string; args: string[]; cwd: string; bypassSession: true; timeoutMs: number }) =>
  Promise<{ stdout: string; exitCode: number | null; timedOut?: boolean }>;

/** Include target lookup and a hung transport in the bound. A late reply
 * cannot settle the row. No TTL extension or persistent command session. */
export async function endProgram(job: Pick<Program, "id" | "name" | "deadline">, execute: StopExec, waitMs = 2_200): Promise<"ended" | "orphaned" | null> {
  if (!/^[0-9a-f-]{36}$/.test(job.id)) return null;
  let timer: ReturnType<typeof setTimeout> | undefined;
  try {
    const result = await Promise.race([
      execute({ command: "/usr/bin/python3", cwd: "/", bypassSession: true, timeoutMs: waitMs,
        args: ["-I", "-S", "-c", interrupt, programName(job.name), job.id, String(job.deadline.getTime()), "1"] }),
      new Promise<null>(resolve => { timer = setTimeout(() => resolve(null), waitMs + 300); }),
    ]);
    const answer = result?.exitCode === 0 && !result.timedOut ? result.stdout.trim() : null;
    return answer === "ended" || answer === "orphaned" ? answer : null;
  } catch { return null; }
  finally { clearTimeout(timer); }
}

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
    if code in ('timeout','changed','lost'): print(code); sys.exit(0)
    alternate = type(code)==str and code.startswith('alternate:')
    number = int(code[10:]) if alternate else code
    if type(number)!=int or not -127<=number<=255: raise ValueError()
    try: result = os.lstat(name+('.'+token if alternate else '')+'.log')
    except FileNotFoundError: print('missing'); sys.exit(0)
    if not stat.S_ISREG(result.st_mode) or result.st_size>limit: raise ValueError()
    print(code)
except (ValueError,IndexError,KeyError,TypeError,OSError,OverflowError): print('lost')
`;

export async function guestProgram(runner: Pick<CommandManagedRuntimeRunner, "execute">, cwd: string,
  job: Pick<Program, "name" | "id" | "deadline">, action: "launch" | "check" | "yield" | "disable") {
  const limits = action === "disable" ? { bytes: 1 } : programLimits();
  if (!limits || !/^[0-9a-f-]{36}$/.test(job.id) || !cwd.startsWith("/")) throw new Error("Invalid sandbox program binding");
  // A worker must confirm coverage and strip this invalid Python option. A
  // pre-extension worker cannot quietly launch a program on a shorter TTL.
  const result = await runner.execute({ command: "/usr/bin/python3", cwd, bypassSession: true, timeoutMs: 15_000,
    sandboxProgramDeadline: action === "disable" ? 0 : job.deadline.getTime(),
    args: ["--paperclip-program-v1", "-I", "-S", "-c", { launch, check, yield: yieldToSave, disable: yieldToSave }[action],
      programName(job.name), job.id, String(job.deadline.getTime()), String(limits.bytes)] });
  const line = result.stdout.trim();
  if (action === "launch" && !result.timedOut && ((result.exitCode === 125 && result.stderr === "paperclip_program_refused") ||
      (result.exitCode === 0 && line === "refused"))) return "refused";
  const expected = { launch: /^started$/, yield: /^(ended|lost)$/, disable: /^(ended|lost)$/, check: /^(running|lost|missing|timeout|changed|(?:alternate:)?-?\d{1,3})$/ };
  if (result.timedOut || result.exitCode !== 0 || !expected[action].test(line)) {
    throw new Error("Sandbox program did not confirm the operation");
  }
  return line;
}

export const PROGRAM_DISABLED = "switched off.";

// Resume has one monitor slot. Limit it to host messages, never a script's
// own output or free-form notes supplied with a similar service name.
export function pauseNotice(rows: Pick<Program, "name" | "outcome">[]) {
  return rows.map(({ name, outcome }) => outcome?.startsWith("paused: ")
    ? `${outcome.slice(8)} Saved before the pause.`
    : `Your program ${programName(name)}: pause cancelled the check. Any log may be incomplete.`).join("\n");
}

export function isPauseNotice(notes: string) {
  const lines = notes.split("\n");
  return lines.length <= 3 && lines.every(line =>
    /^Your program [A-Za-z][A-Za-z0-9_-]{0,47}(?: was interrupted by a pause; no result\.|: pause cancelled the check\. Any log may be incomplete\.)$/.test(line) ||
    /^Your program ([A-Za-z][A-Za-z0-9_-]{0,47}) ended, (?:exit code|killed by signal) \d{1,3}, result in \1(?:\.[a-f0-9-]{36})?\.log\.(?: Existing \1\.log not replaced\.)? Saved before the pause\.$/.test(line));
}
export const PROGRAM_TAKEN = "may still be running: another task took over its sandbox; no result.";

export function programOutcome(job: Pick<Program, "id" | "name" | "deadline">, line: string) {
  const subject = `Your program ${programName(job.name)}`;
  if (line === "timeout") return `${subject} didn't finish by ${job.deadline.toISOString()}; no result.`;
  if (line === "missing") return `${subject}: no result because the output file is missing.`;
  if (line === "lost") return `${subject} was stopped or the sandbox was lost; no result or confirmed exit.`;
  if (line === "overdue") return `${subject}: no result because the final check or save was not confirmed by the sandbox deadline.`;
  if (line === "changed") return `${subject} ended because a program wrote into the task folder while it was being saved. Run on a copy in scratch.`;
  const alternate = line.startsWith("alternate:");
  const code = Number(alternate ? line.slice(10) : line);
  if (!Number.isInteger(code) || code < -127 || code > 255) throw new Error("Invalid program exit");
  const file = alternate ? `${job.name}.${job.id}.log. Existing ${job.name}.log not replaced` : `${job.name}.log`;
  return `${subject} ended, ${code < 0 ? `killed by signal ${-code}` : `exit code ${code}`}, result in ${file}.`;
}
