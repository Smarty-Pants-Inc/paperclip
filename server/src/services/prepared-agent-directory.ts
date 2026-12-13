import path from "node:path";
import { runAdapterExecutionTargetShellCommand, type AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import type { DirectorySnapshot } from "@paperclipai/adapter-utils/workspace-restore-merge";

// Public default onboarding asset; the Road renders this recipe from the pinned source blob.
const recipe = "dec980b9d17c951c474e8dbfb35a46ffa15b84e559a1a4bbef16844f8e2b1a21";
const digest = "c6318bf7e425cc0dd7acd4ff2905dab5c46ffddedef979afdf06720c82f6e95a";
const source = `/opt/paperclip-runner/prepared/${recipe}/instructions/AGENTS.md`;
const quote = (value: string) => `'${value.replaceAll("'", `'\\''`)}'`;

/** Called only after the fresh run's private root and complete canonical baseline are registered. */
export async function installPreparedAgentDirectory(input: {
  target: AdapterExecutionTarget;
  agentId: string;
  runId: string;
  root: string;
  entryFile: string;
  baseline: DirectorySnapshot;
}): Promise<boolean> {
  const { target, agentId, runId, root, entryFile, baseline } = input;
  if (target.kind !== "remote" || target.transport !== "sandbox" || target.runnerTask ||
      target.preparedAgentDirectoryQualified !== true || target.sandboxLeaseAcquisition?.outcome !== "created" ||
      target.sandboxLeaseAcquisition.restoredFromSnapshotAt || target.sandboxLeaseAcquisition.handledProcessRestartKey ||
      entryFile !== "AGENTS.md" || baseline.entries.size !== 1 || baseline.exclude.length || baseline.ignoredPaths) return false;
  const entry = baseline.entries.get(entryFile);
  if (entry?.kind !== "file" || ![0o100600, 0o100644, 0o100664].includes(entry.mode) || entry.hash !== digest) return false;
  if (![agentId, runId].every(id => /^[a-zA-Z0-9_-]{1,128}$/.test(id)) ||
      !path.posix.isAbsolute(target.remoteCwd) || path.posix.normalize(target.remoteCwd) !== target.remoteCwd ||
      root !== path.posix.join(target.remoteCwd, ".paperclip-runtime", "agent-files", agentId, runId)) {
    throw new Error("Invalid prepared agent directory root");
  }
  const command = `if [ -x /usr/bin/python3 ]; then exec /usr/bin/python3 -I -c ${quote(receive)} ${[source, digest, target.remoteCwd, agentId, runId, String(entry.mode & 0o777)].map(quote).join(" ")}; else printf 'MISS\\n'; fi`;
  const result = await runAdapterExecutionTargetShellCommand(runId, target, command, { cwd: target.remoteCwd, env: {}, timeoutSec: 10 });
  if (result.exitCode !== 0 || result.timedOut || result.signal) throw new Error("Prepared agent directory install failed");
  if (result.stdout.trim() === "HIT") return true;
  if (result.stdout.trim() === "MISS") return false;
  throw new Error("Prepared agent directory install returned no receipt");
}

// Verify and read the protected file through anchored descriptors. MISS is only
// possible before touching the destination. After starting publication, a failed
// command is an ordinary preparation failure, never a license to replay a tar.
const receive = String.raw`import hashlib, os, stat, sys
source, expected, cwd, agent, run, mode = sys.argv[1:]
uid = os.geteuid()
flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW

def descend(parent, name, protected=False):
    fd = os.open(name, flags, dir_fd=parent)
    s = os.fstat(fd)
    if protected and (s.st_uid or s.st_gid or s.st_mode & 0o022):
        os.close(fd)
        raise PermissionError('unprotected base directory')
    os.close(parent)
    return fd

def read_base():
    parent = os.open('/', flags)
    try:
        for name in source.split('/')[1:-1]:
            parent = descend(parent, name, protected=True)
        fd = os.open('AGENTS.md', os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
        with os.fdopen(fd, 'rb') as file:
            s = os.fstat(file.fileno())
            if not stat.S_ISREG(s.st_mode) or s.st_uid or s.st_gid or s.st_nlink != 1 or s.st_mode & 0o7777 != 0o444 or s.st_size > 131072:
                return None
            data = file.read(131073)
            if len(data) != s.st_size or hashlib.sha256(data).hexdigest() != expected:
                return None
            return data
    finally:
        os.close(parent)

try:
    data = read_base() if uid and sys.platform == 'linux' else None
except OSError:
    data = None
if data is None:
    print('MISS')
    sys.exit(0)

# The registered root is a previously absent child of the lease workspace, not
# a user path. Walk each component without following links; mkdir on the run
# name refuses any existing directory, file or alias instead of replacing it.
parent = os.open('/', flags)
try:
    # Nothing is written yet. A workspace path that cannot be walked without
    # following links (such as an alias) is ineligible, not a failure: the
    # ordinary transfer handles that location.
    try:
        for name in cwd.split('/')[1:]:
            parent = descend(parent, name)
    except OSError:
        print('MISS')
        sys.exit(0)
    for name in ('.paperclip-runtime', 'agent-files', agent):
        try:
            os.mkdir(name, dir_fd=parent)
        except FileExistsError:
            pass
        parent = descend(parent, name)
        if os.fstat(parent).st_uid != uid:
            raise PermissionError('unowned agent directory ancestor')
    os.mkdir(run, dir_fd=parent)
    parent = descend(parent, run)
    # Like the ordinary non-root tar extraction, apply the current umask.
    fd = os.open('AGENTS.md', os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, int(mode), dir_fd=parent)
    with os.fdopen(fd, 'wb') as file:
        file.write(data)
    root = os.path.join(cwd, '.paperclip-runtime', 'agent-files', agent, run)
    if os.path.realpath(root) != root or not os.path.samestat(os.stat(root, follow_symlinks=False), os.fstat(parent)):
        raise RuntimeError('agent directory destination changed')
finally:
    os.close(parent)
print('HIT')`;
