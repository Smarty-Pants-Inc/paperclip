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

// The script runs behind a wall of its own: it sees no program but its own, so
// neither another program's environment nor its memory; it can gain no rights;
// the sockets of Docker, of the system and of the user's session, Runner's
// folder and this receipt's control files are not there. The wrapper stays
// outside, so Stop, the deadline and the result are out of the script's reach.
// Every step must succeed before the script starts: no wall, no start.
export const wall = String.raw`
import ctypes, os, signal, stat, sys
from pathlib import Path
script, scratch, ready = sys.argv[1], sys.argv[2], int(sys.argv[3])
os.set_inheritable(ready,False)
libc = ctypes.CDLL(None,use_errno=True)
def must(result):
    if result != 0: raise OSError(ctypes.get_errno(),'wall')
def mount(source,target,kind=None,flags=0,data=None):
    must(libc.mount(*[os.fsencode(x) if x is not None else None for x in (source,target,kind)],ctypes.c_ulong(flags),data and data.encode()))
def prctl(*args): return libc.prctl(*[ctypes.c_ulong(x) for x in (args+(0,0,0,0))[:5]])
NOSUID,NODEV,NOEXEC,RDONLY,REMOUNT,BIND,REC,PRIVATE = 2,4,8,1,32,4096,16384,1<<18
uid, gid, cwd = os.getuid(), os.getgid(), os.getcwd()
if uid == 0: sys.exit(1)
must(prctl(1,signal.SIGKILL)) # with the wrapper goes the wall
must(libc.unshare(0x10000000|0x20000|0x20000000|0x8000000)) # user, mount, pid, ipc
Path('/proc/self/setgroups').write_text('deny')
Path('/proc/self/uid_map').write_text(f'{uid} {uid} 1')
Path('/proc/self/gid_map').write_text(f'{gid} {gid} 1')
told, tell = os.pipe()
pid = os.fork()
if pid:
    os.close(ready); os.close(tell)
    os.waitpid(pid,0)
    status = os.read(told,16)
    code = os.waitstatus_to_exitcode(int(status)) if status else -signal.SIGKILL
    if code >= 0: os._exit(code)
    import resource
    resource.setrlimit(resource.RLIMIT_CORE,(0,0))
    signal.signal(-code,signal.SIG_DFL) if -code not in (signal.SIGKILL,signal.SIGSTOP) else None
    os.kill(os.getpid(),-code); os._exit(128-code)
# First program of its own list. When it ends, the kernel ends all others.
os.close(told)
must(prctl(1,signal.SIGKILL))
mount(None,'/',None,REC|PRIVATE)
def pin(path): return os.open(path,os.O_PATH|os.O_DIRECTORY)
def cover(path,data='size=4k,mode=555',flags=RDONLY): mount('none',path,'tmpfs',NOSUID|NODEV|NOEXEC|flags,data)
def under(path,top): return path == top or path.startswith(top+'/')
work, tmp, task = pin(scratch+'/files'), pin(scratch+'/tmp'), pin(cwd)
# A name server's address may live below /run. Keep the text, not the folder.
names = os.path.realpath('/etc/resolv.conf')
text = Path(names).read_bytes() if under(names,'/run') and os.path.isfile(names) else None
points = [l.split() for l in Path('/proc/self/mountinfo').read_text().splitlines()]
mount('proc','/proc','proc',NOSUID|NODEV|NOEXEC)
for p in points: # another list of all programs, or Docker's own files
    at, kind = p[4].encode().decode('unicode_escape'), p[p.index('-')+1]
    if kind == 'proc' and not under(at,'/proc'): cover(at)
cover('/run','size=1m,mode=755',0)
if text is not None:
    os.makedirs(os.path.dirname(names),exist_ok=True)
    Path(names).write_bytes(text)
mount('none','/run',None,REMOUNT|RDONLY|NOSUID|NODEV|NOEXEC)
if not os.path.islink('/var/run') and os.path.isdir('/var/run'): cover('/var/run')
cover('/dev/shm','mode=1777',0)
mount(f'/proc/self/fd/{tmp}','/tmp',None,BIND)
for fd, path in ((task,cwd),(work,scratch)): # they may lie below /tmp
    if under(path,'/tmp'): os.makedirs(path,exist_ok=True)
    if path != cwd or under(path,'/tmp'): mount(f'/proc/self/fd/{fd}',path,None,BIND)
seen = {os.path.realpath(p) for base in {os.path.expanduser('~'),cwd,*map(str,Path(cwd).parents)}
        for p in (base+'/.paperclip-runtime',base+'/.paperclip',base+'/.docker/run') if os.path.isdir(p)}
for path in seen: cover(path)
os.chdir(scratch)
for fd in (work,tmp,task): os.close(fd)
for cap in range(64): prctl(24,cap) # nothing executed later can regain one
must(prctl(38,1)) # nor sudo, nor any other program with rights of its own
header = (ctypes.c_uint32*2)(0x20080522,0)
must(libc.capset(header,(ctypes.c_uint32*6)()))
lines = Path('/proc/self/status').read_text().splitlines()
if [l.split()[1].strip('0') for l in lines if l.startswith(('CapPrm','CapEff','CapBnd','CapInh','CapAmb'))] != ['']*5: sys.exit(1)
os.write(ready,b'1'); os.close(ready)
pid = os.fork()
if not pid:
    os.close(tell); os.setsid()
    os.execv('/bin/sh',['/bin/sh',script])
while True:
    ended, status = os.wait()
    if ended == pid: os.write(tell,str(status).encode()); os._exit(0)
`;

// Consume the pipe continuously but retain only a bounded tail in scratch.
// Adopt double-forked daemons too. Only signal our own unreaped children,
// never Runner, a group chosen by the script or a PID from scratch.
const launch = guest + String.raw`
import ctypes, selectors, signal, subprocess, tempfile
wall = ${JSON.stringify(wall)}
script = str(Path.cwd() / (name+'.sh'))
try:
    if not stat.S_ISREG(os.lstat(script).st_mode) or time.time() >= end: raise ValueError()
    scratch.mkdir(mode=0o700,parents=True)
    for folder in ('files','tmp'): (scratch/folder).mkdir(mode=0o700)
except (OSError,ValueError): print('refused'); sys.exit(0)
pid = os.fork()
if pid:
    for i in range(800):
        if (scratch/'pid').exists(): print('started'); sys.exit(0)
        if (scratch/'no-wall').exists(): print('no wall'); sys.exit(0)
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
    up, ready = os.pipe()
    p = subprocess.Popen(['/usr/bin/python3','-I','-S','-c',wall,script,str(scratch),str(ready)],stdout=subprocess.PIPE,stderr=subprocess.STDOUT,
        env=env, start_new_session=True, pass_fds=(ready,))
    os.close(ready)
    s.register(up,selectors.EVENT_READ)
    walled = bool(s.select(5)) and os.read(up,1) == b'1'
    s.unregister(up); os.close(up)
    if not walled:
        reap(); marker('exit','lost'); marker('no-wall',token); sys.exit(0)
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
  // The script never ran: its first program ended before the wall stood.
  if (action === "launch" && !result.timedOut && result.exitCode === 0 && line === "no wall") return "no wall";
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
