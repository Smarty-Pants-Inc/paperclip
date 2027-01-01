"""Linux lifetime boundary for one command. Only signal our own unreaped children."""
import ctypes, os, select, signal, subprocess, sys, time

me = os.getpid()
# Orphans (including detached browsers) come here, not to pid 1.
if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0) or not hasattr(signal, 'pidfd_send_signal'):
    sys.exit("need Linux child subreaper and pidfd support")
grace = float(sys.argv[1])

def identity(pid):
    fields = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split()
    return int(fields[1]), int(fields[19])  # parent, start ticks

parent = identity(me)
def send(pid, birth, sig):
    try:
        fd = os.pidfd_open(pid)
        try:
            if identity(me)[1] != parent[1] or identity(pid) != birth or birth[0] != me:
                raise RuntimeError("identity changed")
            signal.pidfd_send_signal(fd, sig)
        finally:
            os.close(fd)
    except Exception as error:
        sys.exit(f"not signalling {pid}: {error}; it and its descendants may still run")

# One thread, no SIGCHLD handler: a child's pid cannot be recycled before we wait.
child = subprocess.Popen(sys.argv[2:], stdin=subprocess.DEVNULL)
try:
    born = identity(child.pid)
except Exception as error:
    sys.exit(f"cannot identify {child.pid}: {error}; it may still run")
while child.poll() is None:
    if select.select([sys.stdin], [], [], .05)[0]:  # stop request or controller lost
        send(child.pid, born, signal.SIGTERM)
        try:
            child.wait(grace)
        except subprocess.TimeoutExpired:
            send(child.pid, born, signal.SIGKILL)
            child.wait(5)
        break

# Wait for natural shutdown first. Never infer kinship from a stale process tree.
deadline = time.monotonic() + 2
forced = False
while True:
    try:
        if os.waitpid(-1, os.WNOHANG)[0]:
            continue
    except ChildProcessError:
        break
    if time.monotonic() > deadline:
        forced = True
        children = open(f'/proc/self/task/{me}/children').read().split()
        if time.monotonic() > deadline + 5:
            sys.exit(f"descendants may still run: {children}")
        for pid in map(int, children):
            send(pid, identity(pid), signal.SIGKILL)
    time.sleep(.03)
sys.exit(1 if forced or child.returncode < 0 else child.returncode)
