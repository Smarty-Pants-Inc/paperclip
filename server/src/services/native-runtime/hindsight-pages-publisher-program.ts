// smarty-dev#25570 (Memory 7B): the one program the Boat add-on runs as root, byte for byte as shipped in
// Smarty-Pants-Inc/paperclip-integration#631 (packages/boat/src/hindsight-pages-publisher.ts @ 6d5a5b9f).
// The add-on grants root only to this exact text (by sha256), so the controller must send it unchanged:
// a drifted copy is refused before any Boat call and Pages stay unavailable. Do not edit; re-copy on a new add-on.
import { createHash } from "node:crypto";

export const HINDSIGHT_PAGES_PUBLISHER = String.raw`
# paperclip-hindsight-pages-publisher v1 (#25570 7B, PLAN v4 / Astra PASS c7685518316)
# Boat add-on root program. Run ONLY as: /usr/bin/python3 -I -B -c "$PROGRAM" MODE EPOCH ARGS... (input on Boat launch stdin)
#   retire   E_PREV E_NEW            compare-and-set the epoch; kill every other publisher; wipe; verify; report
#   stage    E GEN                   stdin {"pages": {rel: text}, "status": {...}}; a new generation, all 0700/0400
#   switch   E NEW                   NEW 0755/0444, atomic selector rename, old -> 0700, delete older unopened; readback
#   recover  E OBSERVED ACCEPTED|- [KEEP...]  only if the selector still reads OBSERVED (the deciding readback's
#                                    selector_token): ACCEPTED (or nothing) selected, all else private, unkept unopened deleted
#   cleanup  E CURRENT [KEEP...]     only if CURRENT is still selected: delete older unkept unopened generations
#   readback E                       observe only: full-tree metadata + sha256 of every file; no file bytes leave
# Every mode but retire exits without writing unless the root .epoch equals E (checked under the base flock).
# Only retire and recover repair the base, and only after their own authorization; readback changes nothing.
# stage refuses once MAX_GENERATIONS exist (unknown reader state can retain old ones): the controller isolates the box.
import fcntl, hashlib, json, os, re, signal, stat, sys, time

BASE = '/opt/hindsight-pages'
MARKER = b'# paperclip-hindsight-pages-publisher '
GEN = re.compile(r'^gen-([a-z0-9]{8})-([0-9]{1,12})$')
FILE = re.compile(r'^[a-z0-9-]+--kp-[a-z0-9-]+\.md$')
DIR = re.compile(r'^[a-z0-9-]+--kf-[a-z0-9-]+$')
O_DIR = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
MAX_GENERATIONS = 8
GONE = (FileNotFoundError, ProcessLookupError)  # a process or descriptor that vanished mid-scan


def out(obj, code=0):
    sys.stdout.write(json.dumps(obj, sort_keys=True) + '\n')
    sys.stdout.flush()
    sys.exit(code)


def die(err):
    out({'ok': False, 'error': err}, 1)


def sha(b):
    return hashlib.sha256(b).hexdigest()


def fail_walk(err):  # an unreadable subtree is an error, never a silently shorter inventory
    raise err


def walk(root, **kw):
    return os.walk(root, followlinks=False, onerror=fail_walk, **kw)


def older(a, b):
    """True when generation a is older than b in the same lease (generation numbers only rise)."""
    ma, mb = GEN.fullmatch(a or ''), GEN.fullmatch(b or '')
    return bool(ma and mb and ma.group(1) == mb.group(1) and int(ma.group(2)) < int(mb.group(2)))


def publisher_argv(pid):
    # A publisher is a root process whose "-c" program starts with MARKER (any version, so an upgrade
    # cannot leave an older writer running across a retire). Raises on unknown state; None if not one.
    try:
        if os.stat(f'/proc/{pid}').st_uid != 0:
            return None
        with open(f'/proc/{pid}/cmdline', 'rb') as f:
            argv = f.read().split(b'\0')
    except GONE:
        return None
    if b'-c' not in argv:
        return None
    i = argv.index(b'-c')
    if i + 1 >= len(argv) or not argv[i + 1].lstrip().startswith(MARKER):
        return None
    return [a.decode('utf-8', 'replace') for a in argv[i + 2:]]


def publishers():
    found, complete = [], True
    for pid in os.listdir('/proc'):
        if pid.isdigit() and int(pid) != os.getpid():
            try:
                rest = publisher_argv(int(pid))
            except OSError:
                complete = False; continue
            if rest is not None:
                found.append({'pid': int(pid), 'mode': rest[0] if rest else None,
                              'epoch': rest[1] if len(rest) > 1 else None})
    return found, complete


def check_ancestors():
    if os.geteuid() != 0:
        die('not_root')
    parts = BASE.split('/')
    for i in range(1, len(parts)):
        p = '/'.join(parts[:i]) or '/'
        st = os.lstat(p)
        if stat.S_ISLNK(st.st_mode) or st.st_uid != 0 or st.st_mode & 0o022:
            die('unsafe_ancestor:' + p)


def ensure_base(create=False, repairable=False):
    """Check the base. Returns True when its mode needs repair; the caller repairs only after its own
    authorization (epoch compare-and-set or epoch plus observed selector), under the lock."""
    check_ancestors()
    os.umask(0o077)
    if not os.path.lexists(BASE):
        if not create:
            die('no_base')
        os.mkdir(BASE, 0o711)
        os.chmod(BASE, 0o711)  # mkdir applies the umask; a fresh base is not a repair
    st = os.lstat(BASE)
    if not stat.S_ISDIR(st.st_mode) or st.st_uid != 0 or st.st_gid != 0:
        die('unsafe_base')
    if (st.st_mode & 0o7777) != 0o711:
        if not repairable:
            die('base_mode')
        return True
    return False


def repair_base(needed, fixed):
    if needed:
        os.chmod(BASE, 0o711); fixed.append('base_mode')


def lock(create=True):
    try:
        fd = os.open(BASE + '/.lock', os.O_RDWR | (os.O_CREAT if create else 0) | os.O_NOFOLLOW, 0o600)
    except FileNotFoundError:
        return None
    fcntl.flock(fd, fcntl.LOCK_EX)
    return fd


def read_epoch():
    try:
        with open(BASE + '/.epoch') as f:
            return int(f.read().strip())
    except (FileNotFoundError, ValueError):
        return 0


def write_epoch(e):
    tmp = BASE + '/.epoch.tmp'
    fd = os.open(tmp, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
    os.write(fd, str(e).encode()); os.fsync(fd); os.close(fd)
    os.rename(tmp, BASE + '/.epoch')


def require_epoch(e):
    if read_epoch() != e or e <= 0:
        die('epoch_mismatch')


def gens():
    return sorted(n for n in os.listdir(BASE) if GEN.fullmatch(n))


def exists(g):
    return bool(g) and os.path.isdir(f'{BASE}/{g}') and not os.path.islink(f'{BASE}/{g}')


def selector():
    p = BASE + '/current'
    if not os.path.lexists(p):
        return None
    st = os.lstat(p)
    if not stat.S_ISLNK(st.st_mode) or st.st_uid != 0:
        return '!not-a-root-symlink'
    return os.readlink(p)


def selector_token():
    """The selector as the controller must name it to recover: '-' absent, a generation name, 'x' + 16 hex of
    any other link target, or '!nolink' for something that is not a root symlink."""
    sel = selector()
    if sel is None:
        return '-'
    if sel == '!not-a-root-symlink':
        return '!nolink'
    return sel if GEN.fullmatch(sel) else 'x' + sha(sel.encode())[:16]


def remove_selector():
    p = BASE + '/current'
    if os.path.lexists(p):
        (rmtree if os.path.isdir(p) and not os.path.islink(p) else os.unlink)(p)
        return True
    return False


def point_selector(g):
    p = BASE + '/current'
    if os.path.lexists(p) and not os.path.islink(p):
        remove_selector()
    tmp = f'{BASE}/.current.{os.getpid()}'
    os.symlink(g, tmp); os.rename(tmp, p)  # atomic replace of the selector


def set_tree_mode(root, dmode, fmode):
    for dp, dns, fns in walk(root, topdown=False):
        for n in fns:
            q = os.path.join(dp, n)
            if stat.S_ISREG(os.lstat(q).st_mode):
                os.chown(q, 0, 0, follow_symlinks=False); os.chmod(q, fmode)
        for n in dns:
            q = os.path.join(dp, n)
            if stat.S_ISDIR(os.lstat(q).st_mode):
                os.chown(q, 0, 0, follow_symlinks=False); os.chmod(q, dmode)
    os.chown(root, 0, 0, follow_symlinks=False); os.chmod(root, dmode)


def open_paths():
    """Generations some process holds open, and whether the scan was complete. Only a process or
    descriptor that vanished mid-scan is skipped; any other read error makes reader state unknown."""
    held, complete = {}, True
    for pid in os.listdir('/proc'):
        if not pid.isdigit():
            continue
        try:
            fds = os.listdir(f'/proc/{pid}/fd')
        except GONE:
            continue
        except OSError:
            complete = False; continue
        for fd in fds:
            try:
                t = os.readlink(f'/proc/{pid}/fd/{fd}')
            except GONE:
                continue
            except OSError:
                complete = False; continue
            if t.startswith(BASE + '/'):
                held.setdefault(t[len(BASE) + 1:].split('/')[0], set()).add(int(pid))
    return held, complete


def rmtree(path):
    for dp, dns, fns in walk(path, topdown=False):
        for n in fns:
            os.unlink(os.path.join(dp, n))
        for n in dns:
            q = os.path.join(dp, n)
            (os.unlink if os.path.islink(q) else os.rmdir)(q)
    os.rmdir(path)


def delete_unopened(candidates):
    """Delete candidate generations no process holds open. Unknown reader state deletes nothing."""
    held, complete = open_paths()
    deleted, kept = [], []
    for g in sorted(candidates):
        if not exists(g):
            continue
        if not complete or g in held:
            set_tree_mode(f'{BASE}/{g}', 0o700, 0o400); kept.append(g); continue
        rmtree(f'{BASE}/{g}'); deleted.append(g)
    return {'deleted': deleted, 'kept_open_or_unknown': kept, 'reader_state_complete': complete}


def readback():
    tree = {}
    for dp, dns, fns in walk(BASE):
        for n in sorted(dns + fns):
            q = os.path.join(dp, n)
            s = os.lstat(q)
            rel = os.path.relpath(q, BASE)
            e = {'type': 'l' if stat.S_ISLNK(s.st_mode) else 'd' if stat.S_ISDIR(s.st_mode) else 'f' if stat.S_ISREG(s.st_mode) else '?',
                 'mode': oct(s.st_mode & 0o7777), 'uid': s.st_uid, 'gid': s.st_gid, 'nlink': s.st_nlink}
            if e['type'] == 'f' and n not in ('.lock',):
                with open(q, 'rb') as f:
                    e['sha256'] = sha(f.read())
            if e['type'] == 'l':
                e['target'] = os.readlink(q)
            tree[rel] = e
    s = os.lstat(BASE)
    held, complete = open_paths()
    procs, procs_complete = publishers()
    return {'base': {'mode': oct(s.st_mode & 0o7777), 'uid': s.st_uid, 'gid': s.st_gid},
            'epoch': read_epoch(), 'selector': selector(), 'selector_token': selector_token(), 'tree': tree, 'open': sorted(held),
            'reader_state_complete': complete, 'publishers': procs, 'publishers_complete': procs_complete}


def m_retire(e_prev, e_new):
    needs = ensure_base(create=True, repairable=True)
    lk = lock()
    if read_epoch() != e_prev or e_new <= e_prev:
        out({'ok': False, 'error': 'epoch_cas', 'epoch': read_epoch()}, 1)
    write_epoch(e_new)
    fixed = []
    repair_base(needs, fixed)
    deadline = time.monotonic() + 2.0
    while True:
        procs, complete = publishers()
        for p in procs:
            try:
                os.kill(p['pid'], signal.SIGKILL)
            except ProcessLookupError:
                pass
        if (not procs and complete) or time.monotonic() >= deadline:
            break
        time.sleep(0.05)
    for n in os.listdir(BASE):
        if n in ('.epoch', '.lock'):
            continue
        q = f'{BASE}/{n}'
        if os.path.islink(q) or not os.path.isdir(q):
            os.unlink(q)
        else:
            rmtree(q)
    rb = readback()
    empty = all(k in ('.epoch', '.lock') for k in rb['tree'])
    ok = empty and not rb['publishers'] and rb['publishers_complete'] and rb['epoch'] == e_new
    out({'ok': ok, 'epoch': rb['epoch'], 'empty': empty, 'publishers_left': rb['publishers'],
         'publishers_complete': rb['publishers_complete'], 'fixed': fixed, 'readback': rb})


def m_stage(e, gen):
    if not GEN.fullmatch(gen):
        die('bad_gen')
    req = json.loads(sys.stdin.buffer.read())
    pages = req['pages']
    for rel, md in pages.items():
        parts = rel.split('/')
        if not isinstance(md, str) or len(parts) > 9 or not FILE.fullmatch(parts[-1]) or not all(DIR.fullmatch(p) for p in parts[:-1]):
            die('bad_path')
    ensure_base()
    lk = lock()
    require_epoch(e)
    if len(gens()) >= MAX_GENERATIONS:
        die('generation_limit')  # retained generations are not being released: isolate, do not grow
    os.mkdir(f'{BASE}/{gen}', 0o700)  # exclusive
    gfd = os.open(f'{BASE}/{gen}', O_DIR)
    fcntl.flock(gfd, fcntl.LOCK_EX)
    os.close(lk)  # the epoch check happened under the lock; retire kills us if the epoch moves
    os.mkdir('pages', 0o700, dir_fd=gfd)
    for rel in sorted(pages):
        parts = rel.split('/')
        d = f'{BASE}/{gen}/pages'
        for part in parts[:-1]:
            d = f'{d}/{part}'
            if not os.path.isdir(d):
                os.mkdir(d, 0o700)
        fd = os.open(f'{d}/{parts[-1]}', os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400)
        data = pages[rel].encode()
        view = memoryview(data)
        while view:
            view = view[os.write(fd, view):]
        os.fsync(fd); os.close(fd)
    fd = os.open(f'{BASE}/{gen}/STATUS', os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o400)
    os.write(fd, (json.dumps(req.get('status', {}), sort_keys=True, indent=1) + '\n').encode()); os.fsync(fd); os.close(fd)
    os.fsync(gfd)
    out({'ok': True, 'generation': gen})


def m_switch(e, new):
    ensure_base()
    lk = lock()
    require_epoch(e)
    if not GEN.fullmatch(new) or not exists(new):
        die('no_such_gen')
    sel = selector()
    if sel == '!not-a-root-symlink':
        die('selector_not_a_link')  # recover repairs it
    old = sel if sel and GEN.fullmatch(sel) and exists(sel) else None  # a dangling selector has no old
    if old and old != new and not older(old, new):
        die('not_newer')  # a delayed switch never moves the selector back
    set_tree_mode(f'{BASE}/{new}', 0o755, 0o444)
    point_selector(new)
    res = {'deleted': [], 'kept_open_or_unknown': [], 'reader_state_complete': None}
    if old and old != new:
        set_tree_mode(f'{BASE}/{old}', 0o700, 0o400)
        res = delete_unopened({g for g in gens() if older(g, old)})
    out({'ok': True, 'current': new, 'previous': old, **res, 'readback': readback()})


def m_recover(e, observed, accepted, keep=()):
    needs = ensure_base(repairable=True)
    lk = lock()
    require_epoch(e)
    if selector_token() != observed:
        die('stale_recover')  # decided on a selector that has since changed (or appeared): change nothing
    if accepted is not None and not exists(accepted):
        die('accepted_missing')  # never a successful repair around a generation that is not there
    fixed = []
    repair_base(needs, fixed)
    if accepted is not None:  # select the accepted generation first, then make everything else private
        set_tree_mode(f'{BASE}/{accepted}', 0o755, 0o444)
        if selector() != accepted:
            point_selector(accepted); fixed.append('selector')
    elif remove_selector():
        fixed.append('selector_removed')  # nothing accepted: nothing may be selected
    for g in gens():
        if g != accepted:
            if (os.lstat(f'{BASE}/{g}').st_mode & 0o777) != 0o700:
                fixed.append('private:' + g)
            set_tree_mode(f'{BASE}/{g}', 0o700, 0o400)
    for n in os.listdir(BASE):  # anything that is not ours
        if n not in ('.epoch', '.lock', 'current') and not GEN.fullmatch(n):
            q = f'{BASE}/{n}'
            (rmtree if os.path.isdir(q) and not os.path.islink(q) else os.unlink)(q); fixed.append('removed:' + n)
    res = delete_unopened(set(gens()) - {accepted, *keep})
    out({'ok': True, 'fixed': fixed, **res, 'readback': readback()})


def m_cleanup(e, current, keep):
    ensure_base()
    lk = lock()
    require_epoch(e)
    if selector() != current:
        die('stale_cleanup')  # retention was decided for another selection; delete nothing
    out({'ok': True, **delete_unopened({g for g in gens() if older(g, current) and g not in keep})})


def m_readback(e):
    check_ancestors()
    if not os.path.lexists(BASE):
        out({'ok': True, 'readback': {'base': None}})
    lk = lock(create=False)  # observe only: create nothing, repair nothing
    if read_epoch() != e:
        die('epoch_mismatch')
    out({'ok': True, 'readback': readback()})


mode, args = sys.argv[1], sys.argv[2:]
try:
    if mode == 'retire': m_retire(int(args[0]), int(args[1]))
    elif mode == 'stage': m_stage(int(args[0]), args[1])
    elif mode == 'switch': m_switch(int(args[0]), args[1])
    elif mode == 'recover': m_recover(int(args[0]), args[1], args[2] if args[2] != '-' else None, args[3:])
    elif mode == 'cleanup': m_cleanup(int(args[0]), args[1], args[2:])
    elif mode == 'readback': m_readback(int(args[0]))
    else: die('bad_mode')
except SystemExit:
    raise
except Exception as ex:  # report, never hide
    die(type(ex).__name__ + ':' + str(ex)[:200])
`;
/** sha256 of the program text the add-on gate pins (#631 head 6d5a5b9f). */
export const HINDSIGHT_PAGES_PUBLISHER_PINNED_SHA256 = "5971b425b67ac2f74edcfae181d28e6d4227c558eb5e7ef9ce1add802141b00f";
export const HINDSIGHT_PAGES_PUBLISHER_SHA256 = createHash("sha256").update(HINDSIGHT_PAGES_PUBLISHER).digest("hex");

export type HindsightPagesMode = "retire" | "stage" | "switch" | "recover" | "cleanup" | "readback";

/** The exact gate shape (#631): /usr/bin/python3 -I -B -c PROGRAM mode args; no env; stdin for stage only. */
export function hindsightPagesPublisherInvocation(mode: HindsightPagesMode, args: readonly string[]) {
  return { command: "/usr/bin/python3", args: ["-I", "-B", "-c", HINDSIGHT_PAGES_PUBLISHER, mode, ...args] };
}
