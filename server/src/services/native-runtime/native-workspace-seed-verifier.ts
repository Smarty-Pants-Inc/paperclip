import { constants, promises as fs } from "node:fs";
import { createHash, randomUUID } from "node:crypto";
import path from "node:path";
import type { DirectorySnapshot } from "@paperclipai/adapter-utils/workspace-restore-merge";
import type { GitWorkspaceSnapshot } from "@paperclipai/adapter-utils/git-workspace-sync";
import type { AdapterSandboxExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { seedRepositoryIdentityMatches, type NativeWorkspaceSeedCandidate } from "./native-workspace-seed-candidate.js";
import { NATIVE_WORKSPACE_SEED_PATH_POLICY, nativeWorkspaceSeedPathDisqualified } from "./native-workspace-seed-path-policy.js";

export const SEED_SCAN_LIMITS = Object.freeze({ entries: 250000, bytes: 1024 ** 3, fileBytes: 512 * 1024 ** 2, depth: 128, recordBytes: 65536, recordsBytes: 32 * 1024 ** 2, inputBytes: 8 * 1024 ** 2, seconds: 15 });
export type SeedTreeRecord = [relative: string, kind: "dir" | "file" | "symlink", mode: string, value: string];
const VERSION = "paperclip.seed-tree/v2";

/** UTF-8 byte ordering and byte-length framing, independent of locale/JSON.
 * Type is separate from permission/special bits (07777). Roots are records. */
export function nativeWorkspaceTreeDigest(records: readonly SeedTreeRecord[]): string {
  const hash = createHash("sha256").update(VERSION);
  for (const record of [...records].sort((a, b) => Buffer.compare(Buffer.from(a[0]), Buffer.from(b[0])))) {
    for (const field of record) { const bytes = Buffer.from(field, "utf8"); hash.update(`${bytes.length}:`).update(bytes); }
  }
  return hash.digest("hex");
}

function safeRelative(relative: string): boolean {
  return !relative.includes("\0") && !relative.includes("\\") && !relative.startsWith("/")
    && !/[\uD800-\uDFFF]/u.test(relative) && relative.split("/").every(part => part && part !== "." && part !== "..");
}
function signature(stat: Awaited<ReturnType<typeof fs.stat>>): string {
  return [stat.dev, stat.ino, stat.mode, stat.size, stat.mtimeMs, stat.ctimeMs].join(":");
}

/** Linux's proc FD aliases let Node use descriptor-relative no-follow opens
 * without adding a native dependency. Non-Linux controllers have no candidate.
 * This seed-only mode sidecar does not alter merge/recovery baseline schemas. */
async function openDirectory(root: string) {
  let handle = await fs.open("/", constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
  try {
    if (!root.startsWith("/") || path.posix.normalize(root) !== root) throw new Error("unsafe");
    for (const part of root.slice(1).split("/").filter(Boolean)) {
      const next = await fs.open(`/proc/self/fd/${handle.fd}/${part}`, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
      await handle.close(); handle = next;
    }
    return handle;
  } catch (error) { await handle.close(); throw error; }
}

export async function nativeWorkspaceSeedExpectedTree(localRoot: string, baseline: DirectorySnapshot): Promise<string> {
  const records: SeedTreeRecord[] = [];
  let bytes = 0;
  const add = (record: SeedTreeRecord) => {
    const size = record.reduce((sum, value) => sum + Buffer.byteLength(value), 0);
    if (size > SEED_SCAN_LIMITS.recordBytes || records.length >= SEED_SCAN_LIMITS.entries || (bytes += size) > SEED_SCAN_LIMITS.recordsBytes) throw new Error("native_workspace_seed_expectation_limit");
    records.push(record);
  };
  // The authorized controller checkout can live below the instance's own
  // .paperclip home. Classify inherited/selected entries, not host ancestors.
  const root = await openDirectory(path.resolve(localRoot));
  try {
    const before = await root.stat();
    add(["", "dir", String(before.mode & 0o7777), ""]);
    for (const [relative, entry] of baseline.entries) {
      if (!safeRelative(relative) || relative.split("/").length > SEED_SCAN_LIMITS.depth || nativeWorkspaceSeedPathDisqualified(relative, entry.kind)) throw new Error("native_workspace_seed_expectation_invalid");
      if (entry.kind === "dir") {
        // Walk from the held descriptor, never through the root path.
        let directory = await fs.open(`/proc/self/fd/${root.fd}`, constants.O_RDONLY | constants.O_DIRECTORY);
        try {
          for (const part of relative.split("/")) {
            const next = await fs.open(`/proc/self/fd/${directory.fd}/${part}`, constants.O_RDONLY | constants.O_DIRECTORY | constants.O_NOFOLLOW);
            await directory.close(); directory = next;
          }
          const stat = await directory.stat();
          add([relative, "dir", String(stat.mode & 0o7777), ""]);
          if (signature(stat) !== signature(await directory.stat())) throw new Error("native_workspace_seed_expectation_changed");
        } finally { await directory.close(); }
      } else if (entry.kind === "file") add([relative, "file", String(entry.mode & 0o7777), entry.hash]);
      else add([relative, "symlink", "0", entry.target]);
    }
    const reopened = await openDirectory(path.resolve(localRoot));
    try {
      if (signature(before) !== signature(await root.stat()) || signature(before) !== signature(await reopened.stat())) throw new Error("native_workspace_seed_expectation_changed");
    } finally { await reopened.close(); }
    return nativeWorkspaceTreeDigest(records);
  } finally { await root.close(); }
}

/** Trusted controller program; never imports or executes repository code/Git.
 * Qualification covers the outer shell/profile/loader/RPC chain as well. */
export const NATIVE_WORKSPACE_SEED_VERIFIER = String.raw`
import os, sys, stat, json, hashlib, time, signal, resource, re
P = json.loads(${JSON.stringify(JSON.stringify(NATIVE_WORKSPACE_SEED_PATH_POLICY))})
def managed_directory(relative):
    return relative == P['managedRepositories']['directory'] or re.fullmatch(P['managedRepositories']['pathPattern'], relative) is not None
def disqualified(relative):
    raw, parts = relative.split('/'), relative.lower().split('/')
    managed = raw[0] == P['managedRepositories']['directory'] and (len(raw) == 1 or managed_directory('/'.join(raw[:2])))
    return any(not (managed and i == 0) and (part in P['names'] or any(part.startswith(prefix) for prefix in P['prefixes'])
        or any(part.endswith(suffix) for suffix in P['suffixes'])
        or any(re.search(pattern, part) for pattern in P['patterns'])
        or any(i > 0 and parts[i-1] == parent and part == child for parent, child in P['pairs']))
        for i, part in enumerate(parts))
V = 'paperclip.seed-tree/v2'
C = {'entries':250000,'bytes':1073741824,'fileBytes':536870912,'depth':128,'recordBytes':65536,'recordsBytes':33554432,'inputBytes':8388608,'seconds':15}
class Refuse(Exception):
    pass
reason = 'io'
nonce = ''
count = 0
read_bytes = 0
record_bytes = 0
limits = C.copy()
start = time.monotonic()
def refuse(why):
    raise Refuse(why)
def check():
    if time.monotonic() - start >= limits['seconds']: refuse('deadline')
def sig(s):
    return (s.st_dev,s.st_ino,s.st_mode,s.st_nlink,s.st_size,s.st_mtime_ns,s.st_ctime_ns)
def encoded(s):
    try: b = s.encode('utf-8', 'strict')
    except UnicodeError: refuse('encoding')
    if len(b) > limits['recordBytes']: refuse('limit')
    return b
def add(records, name, kind, mode, value):
    global count, record_bytes
    check()
    row = (name, kind, str(mode), value)
    size = sum(len(encoded(x)) for x in row)
    count += 1
    record_bytes += size
    if count > limits['entries'] or size > limits['recordBytes'] or record_bytes > limits['recordsBytes']: refuse('limit')
    records.append(row)
def digest(records):
    check()
    h = hashlib.sha256(V.encode())
    for row in sorted(records, key=lambda row: encoded(row[0])):
        check()
        for field in row:
            b = encoded(field)
            h.update(str(len(b)).encode() + b':' + b)
    return h.hexdigest()
def scan(fd, relative, records, metadata, depth, workspace_relative=''):
    global read_bytes
    check()
    if depth > limits['depth']: refuse('limit')
    before = os.fstat(fd)
    add(records, relative, 'dir', before.st_mode & 4095, '')
    with os.scandir(fd) as children:
        for child in children:
            check()
            name = child.name
            encoded(name)
            if count >= limits['entries']: refuse('limit')
            # Check names before stat/open/readlink/descent, including inside
            # registered Git metadata. No expectation or digest can waive this.
            workspace_rel = workspace_relative + '/' + name if workspace_relative else name
            if disqualified(workspace_rel): refuse('unsafe')
            rel = relative + '/' + name if relative else name
            encoded(rel)
            if depth + 1 > limits['depth']: refuse('limit')
            s = os.stat(name, dir_fd=fd, follow_symlinks=False)
            if managed_directory(workspace_rel) and not stat.S_ISDIR(s.st_mode): refuse('unsafe')
            if stat.S_ISDIR(s.st_mode):
                child_fd = os.open(name, os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW, dir_fd=fd)
                try:
                    if sig(s) != sig(os.fstat(child_fd)): refuse('changed')
                    full = rel if not metadata else None
                    if full in git_roots:
                        scan(child_fd, '', git_records[git_roots[full]], True, depth+1, workspace_rel)
                    else: scan(child_fd, rel, records, metadata, depth+1, workspace_rel)
                    if sig(s) != sig(os.fstat(child_fd)): refuse('changed')
                finally: os.close(child_fd)
            elif stat.S_ISREG(s.st_mode):
                if (not metadata and rel in git_roots) or s.st_nlink != 1: refuse('unsafe')
                if s.st_size > limits['fileBytes'] or read_bytes + s.st_size > limits['bytes']: refuse('limit')
                f = os.open(name, os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK, dir_fd=fd)
                try:
                    opened = os.fstat(f)
                    if not stat.S_ISREG(opened.st_mode) or sig(s) != sig(opened): refuse('changed')
                    h = hashlib.sha256()
                    total = 0
                    while True:
                        check()
                        b = os.read(f, min(1048576, limits['bytes'] - read_bytes + 1))
                        if not b: break
                        read_bytes += len(b)
                        total += len(b)
                        if read_bytes > limits['bytes'] or total > limits['fileBytes']: refuse('limit')
                        h.update(b)
                    if total != s.st_size or sig(s) != sig(os.fstat(f)): refuse('changed')
                finally: os.close(f)
                add(records, rel, 'file', s.st_mode & 4095, h.hexdigest())
            elif stat.S_ISLNK(s.st_mode):
                if metadata or rel in git_roots: refuse('unsafe')
                target = os.readlink(name, dir_fd=fd)
                encoded(target)
                resolved = os.path.normpath(os.path.join(os.path.dirname(rel), target))
                if os.path.isabs(target) or resolved == '..' or resolved.startswith('../'): refuse('unsafe')
                add(records, rel, 'symlink', 0, target)
            else: refuse('unsafe')
            if sig(s) != sig(os.stat(name, dir_fd=fd, follow_symlinks=False)): refuse('changed')
    if sig(before) != sig(os.fstat(fd)): refuse('changed')

fds = []
try:
    resource.setrlimit(resource.RLIMIT_CORE, (0,0))
    resource.setrlimit(resource.RLIMIT_AS, (536870912,536870912))
    resource.setrlimit(resource.RLIMIT_CPU, (16,16))
    # Bounded non-secret control policy travels as one argv value. In the real
    # one-shot provider this avoids the separate stdin upload and cleanup RPCs.
    raw = sys.argv[1]
    if len(raw.encode('utf-8')) > min(C['inputBytes'],65536): refuse('limit')
    policy = json.loads(raw)
    nonce = policy['nonce']
    if not isinstance(nonce, str) or len(nonce) > 128: refuse('unsafe')
    for key, value in policy.get('limits', {}).items():
        if key not in C or not isinstance(value, (int,float)) or value <= 0 or value > C[key]: refuse('limit')
        limits[key] = value
    signal.signal(signal.SIGALRM, lambda *args: refuse('deadline'))
    signal.setitimer(signal.ITIMER_REAL, limits['seconds'])
    root = policy['root']
    if not isinstance(root,str) or root == '/' or not root.startswith('/') or os.path.normpath(root) != root or '\x00' in root: refuse('unsafe')
    if disqualified(root): refuse('unsafe')
    repos = policy['repositories']
    if not isinstance(repos,list) or len(repos) < 1 or len(repos) > 256 or len(set(repos)) != len(repos): refuse('unsafe')
    git_roots = {}
    for i, repo in enumerate(repos):
        if not isinstance(repo,str) or (repo and (repo.startswith('/') or any(x in ('','..','.') for x in repo.split('/')))): refuse('unsafe')
        if disqualified(repo): refuse('unsafe')
        container = P['managedRepositories']['directory']
        if (repo == container or repo.startswith(container + '/')) and re.fullmatch(P['managedRepositories']['pathPattern'], repo) is None: refuse('unsafe')
        git_roots[(repo+'/' if repo else '') + '.git'] = i
    git_records = [[] for repo in repos]
    fd = os.open('/', os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW)
    fds.append(fd)
    ancestors = []
    for component in root[1:].split('/'):
        check()
        before = os.stat(component, dir_fd=fd, follow_symlinks=False)
        if not stat.S_ISDIR(before.st_mode): refuse('unsafe')
        child_fd = os.open(component, os.O_RDONLY|os.O_DIRECTORY|os.O_NOFOLLOW, dir_fd=fd)
        fds.append(child_fd)
        opened = os.fstat(child_fd)
        if sig(before) != sig(opened): refuse('changed')
        ancestors.append((fd, component, opened.st_dev, opened.st_ino, opened.st_mode))
        fd = child_fd
    records = []
    scan(fd, '', records, False, 0)
    tree = digest(records)
    git = [digest(rows) for rows in git_records]
    for parent, name, dev, ino, mode in ancestors:
        current = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if (current.st_dev,current.st_ino,current.st_mode) != (dev,ino,mode): refuse('changed')
    check()
    reason = 'complete'
except Refuse as e:
    reason = str(e)
except UnicodeError:
    reason = 'encoding'
except BaseException:
    reason = 'io'
finally:
    signal.setitimer(signal.ITIMER_REAL, 0)
    for fd in reversed(fds): os.close(fd)
print(json.dumps({'v':1,'nonce':nonce,'safe':reason == 'complete','reason':reason,'tree':tree if reason == 'complete' else None,'git':git if reason == 'complete' else [],'entries':count,'bytes':read_bytes}, separators=(',',':')))
`;

export async function verifyNativeWorkspaceSeed(input: {
  target: AdapterSandboxExecutionTarget; candidate: NativeWorkspaceSeedCandidate;
  localRoot: string; baseline: DirectorySnapshot; gitSnapshot: GitWorkspaceSnapshot | null;
  repositories?: NonNullable<GitWorkspaceSnapshot["repositories"]>;
  limits?: Partial<Record<keyof typeof SEED_SCAN_LIMITS, number>>;
}): Promise<{ verified: boolean; reason: "exact" | "content" | "identity"; controlBytes: number }> {
  if (!input.target.runner) throw new Error("native_workspace_seed_launch_unavailable");
  const expectedTree = await nativeWorkspaceSeedExpectedTree(input.localRoot, input.baseline);
  const nonce = randomUUID();
  const policy = JSON.stringify({ nonce, root: input.candidate.remoteRoot, repositories: input.candidate.repositories.map(repo => repo.path), limits: input.limits ?? {} });
  // Keep below Linux's per-argument limit and do not invoke the provider's
  // separate stdin-upload path before root ancestry is proved.
  if (Buffer.byteLength(policy) > 65536) throw new Error("native_workspace_seed_input_limit");
  let result;
  try {
    result = await input.target.runner.execute({ command: "/usr/bin/env", args: ["-i", "/usr/bin/python3", "-I", "-S", "-c", NATIVE_WORKSPACE_SEED_VERIFIER, policy],
      cwd: "/", bypassSession: true, timeoutMs: 20000 });
  } catch { throw new Error("native_workspace_seed_execution_unsettled"); }
  // The runner strips provider confirmation metadata. Never infer settlement
  // from a timeout or partial stdout. There is no stop/join API to use here.
  if (result.timedOut !== false || result.exitCode !== 0 || result.signal !== null || result.stderr !== ""
    || typeof result.stdout !== "string" || Buffer.byteLength(result.stdout) > 65536) throw new Error("native_workspace_seed_execution_unproved");
  let proof;
  try {
    proof = JSON.parse(result.stdout);
    // Canonical exact output rejects duplicate keys, partial/trailing records
    // and profile/banner contamination; never log raw provider output.
    if (JSON.stringify(proof) + "\n" !== result.stdout || Object.keys(proof).join(",") !== "v,nonce,safe,reason,tree,git,entries,bytes"
      || proof.v !== 1 || proof.nonce !== nonce || proof.safe !== true || proof.reason !== "complete"
      || !/^[a-f0-9]{64}$/.test(proof.tree) || !Array.isArray(proof.git) || proof.git.length !== input.candidate.repositories.length
      || proof.git.some((value: unknown) => typeof value !== "string" || !/^[a-f0-9]{64}$/.test(value))
      || !Number.isSafeInteger(proof.entries) || proof.entries < 1 || proof.entries > SEED_SCAN_LIMITS.entries
      || !Number.isSafeInteger(proof.bytes) || proof.bytes < 0 || proof.bytes > SEED_SCAN_LIMITS.bytes) throw new Error();
  } catch { throw new Error("native_workspace_seed_verification_unproved"); }
  const identity = seedRepositoryIdentityMatches(input.candidate.repositories, input.gitSnapshot, input.repositories);
  const content = proof.tree === expectedTree && input.candidate.repositories.every((repo, i) => repo.gitSha256 === proof.git[i]);
  return { verified: identity && content, reason: !identity ? "identity" : content ? "exact" : "content", controlBytes: Buffer.byteLength(policy) };
}
