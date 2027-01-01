import { Worker } from "node:worker_threads";
import { deflateRawSync } from "node:zlib";
import { workspaceArchiveFormat } from "./remote-workspace-archive-io.js";

/**
 * Bump when the capture policy starts accepting workspaces that an earlier
 * release refused. Saves that recovery exhausted under an older version are
 * retried once under the new one (workspace-recovery-capture-policy).
 * 2: absolute or escaping symlinks are dropped and recorded instead of refusing the save.
 * 3: named pipes are excluded and recorded like sockets.
 * 4: a pack without its index, left by a fetch that was cut off, is saved as a plain file instead of refusing the save.
 *    An empty folder and an empty list of other object stores, left by another agent program, are passed over.
 * 5: a repository that was fetched only in part is saved without a source that another machine cannot reach.
 */
export const REMOTE_WORKSPACE_CAPTURE_POLICY_VERSION = 5;

/**
 * A portable, streaming workspace archive. This function is intentionally
 * self-contained: the same implementation runs locally and in a sandbox.
 */
export async function workspaceArchive(input: {
  /**
   * `check` applies capture's own refusal rules to `cwd` without reading file
   * bodies or writing anything, so an agent can repair its workspace before the
   * save runs. It accepts and refuses exactly what capture does for these rules,
   * including the connectivity check for every reachable Git object. Its
   * connectivity check reads the source repository, so for a full clone it also
   * reads the index of every other linked worktree, which capture's copy does not
   * hold; a missing object there is refused here too.
   */
  kind: "capture" | "restore" | "check" | "rebuild";
  cwd?: string;
  archivePath: string;
  manifestPath?: string;
  targetDir?: string;
  expectedManifestDigest?: string;
  exclude?: string[];
  requireNoGit?: boolean;
  gitSourceRoots?: string[];
  signal?: AbortSignal;
  /**
   * The whole archive command's budget. Each Git child gets what remains of it instead of its own
   * fixed 300 s, so one large repository cannot fail a capture that still has time.
   */
  timeoutMs?: number;
  maxEntries?: number;
  maxManifestBytes?: number;
  singlePass?: boolean;
  /**
   * Restore only: reclaim space from the end of the archive. Release each
   * buffered round before writing it, but keep a streamed file until it is
   * written. Only use a disposable copy of a durably saved archive: even a
   * failed restore can leave it truncated.
   */
  consumeArchive?: boolean;
  /**
   * Capture only: write the compressed format (COMPRESSED_WORKSPACE_ARCHIVE_FORMAT, whose layout
   * remote-workspace-archive-io.ts describes). The list and its digest are the same in both formats.
   */
  compressFiles?: boolean;
  /** Optional inclusive bounds on the v1 size, including the header and manifest. */
  minExpandedBytes?: number;
  maxExpandedBytes?: number;
  /** Capture only: write how many objects each repository has here, for a delta of this archive, and how long that took. Failing to does not fail the capture. */
  countsPath?: string;
  countsMs?: number;
  /**
   * Capture only: what the capture of the parent save checked in its Git repositories, from the server's own record
   * of that save (remote-workspace-git-check.ts). Never pass anything that was read from a file in the sandbox.
   */
  checkedGit?: { states: string[]; packs: string[] };
  /**
   * Rebuild only, in the box: write the delta of the whole archive in `archivePath`, without each file that the base has
   * with the same bytes at the same path. The folder is not read again. The server names the base and the digest of its
   * list. `listPath` is what this box kept of that list. If the two don't name the same base, or the folder is not within
   * the two limits, nothing is written (`byteSize` 0) and the box keeps the list of this save, `saveId`, instead.
   */
  delta?: { saveId: string; base: { snapshotId: string; manifestDigest: string } | null; listPath: string; countsPath: string; overBytes: number; upToBytes: number };
  /**
   * Rebuild only: write the full archive of an archive that needs a base. Every file is checked against the list, and
   * the base has to be the named one. With `baseListPath` alone nothing is written: it checks that each file is either
   * in the archive or in that list.
   */
  baseSnapshotId?: string;
  /** The files that the save before this one still took from the base. A file that was changed or removed once is not taken from there again. */
  stillFromBase?: ReadonlySet<string>;
  basePath?: string;
  baseListPath?: string;
  outputPath?: string;
  /** Rebuild only: write nothing, and compare what the two parts make with this whole archive of the same moment, file by file. */
  wholePath?: string;
  /** Restore only: count each repository's objects again, if the archive says how many there were. This runs Git. */
  countGitObjects?: boolean;
}): Promise<{ schema: "paperclip.remote-workspace-archive.v1" | "paperclip.remote-workspace-archive.v2" | "paperclip.remote-workspace-archive.v3"; manifestDigest: string; byteSize: number; sha256: string; entries: number;
  /** Check only: false when a repository gave no answer whether an object is missing. */
  everyRepositoryAsked?: boolean;
  /** Set when the capture checked every Git repository it saved: the repositories and packs that passed, by content. */
  gitCheck?: { schema: "paperclip.workspace-git-check.v1"; states: string[]; packs: string[] };
  /** How much of that check had to run: repositories saved, histories connected, packs verified. */
  gitCheckRuns?: { repositories: number; histories: number; packs: number };
  /** Older stashes that a capture couldn't fetch from a borrowed store, or not in time. The save goes on without them. */
  stashesNotFetched?: number }> {
  const fs = await import("node:fs/promises");
  const { createReadStream, openSync, writeFileSync, fchmodSync, closeSync } = await import("node:fs");
  const path = await import("node:path");
  const os = await import("node:os");
  const crypto = await import("node:crypto");
  const child = await import("node:child_process");
  const zlib = await import("node:zlib");
  const { pipeline } = await import("node:stream/promises");
  // The list names this schema in both formats; the archive's first bytes tell the formats apart.
  const schema = "paperclip.remote-workspace-archive.v1" as const, compressedSchema = "paperclip.remote-workspace-archive.v2" as const;
  const deltaSchema = "paperclip.remote-workspace-archive.v3" as const, baseListSchema = "paperclip.remote-workspace-base-list.v1";
  const magic = Buffer.from("PCWS1\n"), compressedMagic = Buffer.from("PCWS2\n"), deltaMagic = Buffer.from("PCWS3\n");
  const totalBytes = 8, rowBytes = 7, maxNotesBytes = 1024 * 1024, chunkBytes = 1024 * 1024, roundBytes = 8 * chunkBytes;
  const singlePass = input.singlePass === true || input.kind === "check";
  type Entry = { path: string; type: "directory" | "file" | "symlink"; mode?: number; size?: number; sha256?: string; target?: string };
  const fail = (reason: string): never => { throw new Error(`remote_workspace_archive_${reason}`); };
  // Never attach raw source paths, stat values, or Git contents to a refusal. The
  // one path a refusal may name is a Git repository's path inside the workspace,
  // in a closed character set (failGitSetting below). Ours: a changed file is
  // named by nothing: any hash of a path tells which path.
  let captureRoot = ".";
  const failChanged = (check: string, key: string, _relative?: string): never => fail(`changed: check=${check} key=${key}`);
  // A refused Git setting names the repository's path in the workspace and the
  // setting's config key or Git file, never a value. A name outside a small safe
  // set is replaced: a repository path by its place in capture's order (`#2 of 3`,
  // never a hash of it), a remote or branch name by `(url)` or `(name)`, because a
  // remote can be named by a URL with a credential.
  const repositoryNames = new Map<string, string>();
  let repositoryOrder: string[] = [];
  const repositoryField = (repo: string) => {
    const relative = repositoryNames.get(repo) ?? (path.relative(captureRoot, repo).split(path.sep).join("/") || ".");
    return relative.length <= 256 && /^(?:\.|[A-Za-z0-9._@+-]{1,128}(?:\/[A-Za-z0-9._@+-]{1,128}){0,31})$/u.test(relative)
      && !relative.split("/").includes("..")
      ? `repo=${relative}` : `repo=#${repositoryOrder.indexOf(relative) + 1} of ${repositoryOrder.length}`;
  };
  const settingName = (key: string) => {
    const parts = /^([a-z0-9-]{1,32})\.(?:(.+)\.)?([a-z0-9-]{1,32})$/iu.exec(key);
    if (!parts) return "(unprintable)";
    const name = parts[2];
    const shown = name === undefined ? ""
      : name.length <= 64 && /^[A-Za-z0-9_-][A-Za-z0-9._-]*(?:\/[A-Za-z0-9_-][A-Za-z0-9._-]*)*$/u.test(name) ? `${name}.`
      : /[:@]/u.test(name) ? "(url)." : "(name).";
    return `${parts[1]!.toLowerCase()}.${shown}${parts[3]!.toLowerCase()}`;
  };
  const gitFileName = (relative: string) => /^[A-Za-z0-9._-]{1,64}(?:\/[A-Za-z0-9._-]{1,64}){0,3}$/u.test(relative) ? relative : "(name)";
  const failGitSetting = (repo: string, key: string, reason: string): never =>
    fail(`unsupported_git_setting: ${repositoryField(repo)} key=${settingName(key)} reason=${reason}`);
  const failGitFile = (repo: string, file: string, reason: string): never =>
    fail(`unsupported_git_setting: ${repositoryField(repo)} file=objects/${gitFileName(file)} reason=${reason}`);
  // Git's checks of the finished copies run beside the rest of a capture, one after the other in their usual order: a
  // walk through a history keeps one processor busy, and reading the workspace another. The first failure ends the
  // capture at its next step with that check's own error, and an archive counts only after the last check has passed.
  let gitChecks: Promise<void> = Promise.resolve(), gitCheckFailure: { error: unknown; repository?: string } | undefined;
  const checkBeside = (repo: string, work: () => Promise<void>) => {
    gitChecks = gitChecks.then(() => gitCheckFailure ? undefined : work()).catch((error: unknown) => {
      gitCheckFailure ??= { error, repository: repositoryField(repo) };
    });
  };
  // Why a capture failed, once no check of it runs any more: the first check that failed counts, also for whatever it cut off
  // elsewhere. Whatever it cut off throws this same error and may have put the name of its own repository on it, so the name
  // of the one that failed is put back. Whoever asks Git again after that (refuseUnreadable) gets Git's answer and not this
  // failure.
  const endGitChecks = async (error: unknown) => {
    const first = gitCheckFailure ?? { error };
    gitCheckFailure = first; await gitChecks; gitCheckFailure = undefined;
    return first.repository && first.error instanceof Error ? Object.assign(first.error, { repository: first.repository }) : first.error;
  };
  const check = () => { input.signal?.throwIfAborted(); if (gitCheckFailure) throw gitCheckFailure.error; };
  let deadline = typeof input.timeoutMs === "number" && Number.isSafeInteger(input.timeoutMs) && input.timeoutMs > 0
    ? Date.now() + input.timeoutMs : undefined, leastGitMs = 1_000;
  const gitTimeoutMs = () => deadline === undefined ? 300_000 : Math.max(leastGitMs, deadline - Date.now());
  check();
  const hashFile = async (file: string) => {
    check();
    const handle = await fs.open(file, fs.constants.O_RDONLY);
    try {
      const hash = crypto.createHash("sha256"), buffer = Buffer.allocUnsafe(1024 * 1024);
      let size = 0;
      for (;;) {
        check();
        const { bytesRead } = await handle.read(buffer, 0, buffer.length, size);
        if (!bytesRead) break;
        hash.update(buffer.subarray(0, bytesRead));
        size += bytesRead;
      }
      return { sha256: hash.digest("hex"), byteSize: size };
    } finally { await handle.close(); }
  };
  const safeRelative = (value: unknown): value is string => typeof value === "string" && value.length > 0
    && !value.includes("\\") && !/[\u0000-\u001f\u007f]/u.test(value) && !path.posix.isAbsolute(value)
    && value.split("/").every(part => part !== "" && part !== "." && part !== "..");
  const safeLink = (relative: string, target: string) => {
    if (typeof target !== "string" || !target || target.includes("\\") || /[\u0000-\u001f\u007f]/u.test(target) || path.posix.isAbsolute(target)) return false;
    const resolved = path.posix.normalize(path.posix.join(path.posix.dirname(relative), target));
    return resolved !== ".." && !resolved.startsWith("../");
  };
  // How to ask the same again, for each command of Git that failed (refuseUnreadable). A command with input writes the
  // references of the copy: when Git rejects those, that says nothing about reading the repository.
  const repeats = new WeakMap<object, () => Promise<string>>();
  // The commit-graph and the multi-pack-index are optional caches over the object store (git-config core.commitGraph,
  // core.multiPackIndex): ignoring them changes no object, ref or index, and a stale or damaged one cannot refuse a save
  // or make the check disagree with capture, whose copy holds neither cache.
  // The box uses one Git command policy for both buffered replies and streaming inventories.
  // No hooks, inherited repository selection, or lazy fetches when counting objects at restore.
  const gitCommand = <T>(cwd: string, args: string[], start: (file: string, argv: string[],
    options: { signal: AbortSignal | undefined; timeout: number; killSignal: NodeJS.Signals; env: NodeJS.ProcessEnv }) => T, environment = process.env, setOnTop: NodeJS.ProcessEnv = {}, limitMs = Infinity): T => {
    check();
    return start("git", ["-c", "core.fsmonitor=false", "-c", "core.commitGraph=false", "-c", "core.multiPackIndex=false", "-c", "pack.threads=1", "-c", "gc.auto=0", "-c", "maintenance.auto=false", "-c", "protocol.allow=never", "-c", `core.hooksPath=${os.devNull}`, "-C", cwd, ...args], {
      signal: input.signal, timeout: Math.max(1, Math.min(gitTimeoutMs(), limitMs)), killSignal: limitMs === Infinity ? "SIGTERM" : "SIGKILL",
      env: { ...environment, GIT_CONFIG_NOSYSTEM: "1", GIT_CONFIG_GLOBAL: os.devNull, GIT_TERMINAL_PROMPT: "0", GIT_OPTIONAL_LOCKS: "0",
        GIT_DIR: undefined, GIT_COMMON_DIR: undefined, GIT_WORK_TREE: undefined, GIT_INDEX_FILE: undefined,
        GIT_OBJECT_DIRECTORY: undefined, GIT_ALTERNATE_OBJECT_DIRECTORIES: undefined, GIT_CONFIG_PARAMETERS: undefined, GIT_CONFIG_COUNT: "0", GIT_TEMPLATE_DIR: undefined,
        GIT_AUTHOR_NAME: "Paperclip", GIT_COMMITTER_NAME: "Paperclip", GIT_AUTHOR_EMAIL: "workspace@paperclip.invalid", GIT_COMMITTER_EMAIL: "workspace@paperclip.invalid",
        GIT_AUTHOR_DATE: "@0 +0000", GIT_COMMITTER_DATE: "@0 +0000", GIT_NO_LAZY_FETCH: "1", ...setOnTop },
    });
  };
  const git = (cwd: string, args: string[], stdin?: string, output?: { stdout: string; stderr: string }, environment?: NodeJS.ProcessEnv, limitMs?: number) => new Promise<string>((resolve, reject) => {
    const command = gitCommand(cwd, args, (file, argv, options) => child.execFile(file, argv,
      { ...options, maxBuffer: 64 * 1024 * 1024 }, (error, stdout, stderr) => {
        if (output) Object.assign(output, { stdout, stderr });
        if (error && stdin === undefined) repeats.set(error, () => git(cwd, args));
        return error ? reject(error) : inputError ? reject(inputError) : resolve(stdout);
      }), process.env, environment, limitMs);
    // Git can exit before it reads all of its input, for example when it
    // rejects a ref update. The write then fails with EPIPE. Report git's own
    // failure; the input error matters only if git claims success.
    let inputError: Error | undefined;
    if (stdin !== undefined) {
      command.stdin?.on("error", error => { inputError = error; });
      command.stdin?.end(stdin);
    }
  });
  // Every object the repository has, reachable or not. Git's own checks pass when an unreachable one is lost, such as a
  // dropped stash. Git lists the names in order and without doubles, so the digest depends on the names only.
  type GitObjects = { path: string; count: number; digest: string };
  const gitObjectNames = async (repo: string, relative: string): Promise<GitObjects> => {
    const names = gitCommand(repo, ["cat-file", "--batch-all-objects", "--batch-check=%(objectname)"],
      (file, argv, options) => child.spawn(file, argv, { ...options, stdio: ["ignore", "pipe", "ignore"] }),
      { PATH: process.env.PATH, HOME: process.env.HOME });
    const closed = new Promise<number>((resolve, reject) => {
      names.once("error", reject);
      names.once("close", (code, signal) => {
        // Only Git's own verdict can reject a repository. A timeout or signal interrupted the check.
        if (code === null || signal || names.killed) {
          reject(Object.assign(new Error("Git inventory interrupted"), { signal, killed: names.killed }));
        } else resolve(code);
      });
    });
    closed.catch(() => undefined);
    const digest = crypto.createHash("sha256"); let count = 0;
    for await (const bytes of names.stdout as AsyncIterable<Buffer>) {
      digest.update(bytes);
      for (let at = bytes.indexOf(10); at >= 0; at = bytes.indexOf(10, at + 1)) count++;
    }
    if (await closed !== 0) fail("invalid_git_repository");
    return { path: relative, count, digest: digest.digest("hex") };
  };
  const portableRemoteUrl = (value: string) => {
    if (!value || /[\u0000-\x20\u007f\\]/u.test(value)) return false;
    if (/^[a-z][a-z0-9+.-]*:\/\//iu.test(value)) {
      let url: URL; try { url = new URL(value); } catch { return false; }
      if (!["http:", "https:", "ssh:", "git:"].includes(url.protocol)) return false;
      if (url.password || (url.username && url.protocol !== "ssh:") || url.search || url.hash) fail("credential_in_git_remote");
      return Boolean(url.hostname);
    }
    if (/^[a-z]:[\/\\]/iu.test(value)) return false;
    return /^(?:[a-z0-9._-]+@)?(?:[a-z0-9._-]+|\[[a-f0-9:]+\]):[^\s]+$/iu.test(value);
  };
  const portableGitSettings = async (repo: string) => {
    // Read only the repository's own allowlisted values. Includes, execution
    // hooks, filters, credential helpers, and machine-specific paths stay out.
    const read = (scope: string, pattern: string) => git(repo, ["config", "--null", scope, "--no-includes", "--get-regexp", pattern])
      .catch((error: { code?: number }) => { if (error.code === 1) return ""; throw error; });
    const sparsePattern = "^(core\\.(sparsecheckout|sparsecheckoutcone)|index\\.sparse)$";
    const perWorktree = await git(repo, ["config", "--local", "--no-includes", "--bool", "--get", "extensions.worktreeConfig"])
      .catch((error: { code?: number }) => { if (error.code === 1) return "false"; throw error; });
    const raw = await read("--local", "^(remote\\..*\\.(url|pushurl|fetch|promisor|partialclonefilter)|branch\\..*\\.(remote|merge|rebase)|user\\.(name|email)|extensions\\.partialclone|core\\.(sparsecheckout|sparsecheckoutcone)|index\\.sparse)$")
      + (perWorktree.trim() === "true" ? await read("--worktree", sparsePattern) : "");
    const refuse = (key: string, reason: string) => failGitSetting(repo, key, reason);
    // Only Git's own verdict refuses a setting: `check-ref-format` exits 1 for an
    // invalid ref. Any other exit (128 when Git cannot start in the repository), a
    // signal, a timeout or a spawn failure keeps its error, which recovery may retry.
    const gitVerdict = (refusal: () => never) => (error: { code?: unknown; killed?: unknown; signal?: unknown }) =>
      error?.code === 1 && error.killed !== true && !error.signal ? refusal() : Promise.reject(error);
    const boolean = (key: string, value: string) => /^(true|yes|on|1|)$/iu.test(value) ? "true"
      : /^(false|no|off|0)$/iu.test(value) ? "false" : refuse(key, "value_not_boolean");
    const rows = raw.split("\0").filter(Boolean).map(row => {
      const split = row.indexOf("\n"), key = row.slice(0, split), value = row.slice(split + 1);
      if (split < 1 || /[\u0000-\x20\u007f\\]/u.test(key)) refuse(split < 1 ? "" : key, "key_not_printable");
      if (/[\u0000-\u001f\u007f\\]/u.test(value)) refuse(key, "value_not_printable");
      return { key, value, remote: /^remote\.(.+)\.(url|pushurl|fetch|promisor|partialclonefilter)$/.exec(key),
        branch: /^branch\.(.+)\.(remote|merge|rebase)$/.exec(key), identity: /^user\.(name|email)$/.test(key),
        sparse: /^(core\.(sparsecheckout|sparsecheckoutcone)|index\.sparse)$/.test(key) };
    });
    const settings = rows.filter((row, index) => !row.sparse || rows.findLastIndex(other => other.key === row.key) === index);
    const remotes = new Set(settings.flatMap(item => item.remote?.[2] === "url" ? [item.remote[1]!] : []));
    for (const setting of settings) if (setting.remote && ["url", "pushurl"].includes(setting.remote[2]!)) {
      if (!portableRemoteUrl(setting.value)) remotes.delete(setting.remote[1]!);
    }
    // `git fetch --filter <URL>` without a named remote records what it left out under the URL itself, with no `url` key, and
    // Git fetches from that name. It is kept if another machine can reach it, and never with a credential.
    const reachable = (name: string) => { try { return portableRemoteUrl(name); } catch { return false; } };
    for (const { remote } of settings) if (remote && ["promisor", "partialclonefilter"].includes(remote[2]!) && reachable(remote[1]!)
      && !settings.some(other => other.remote?.[1] === remote[1] && ["url", "pushurl"].includes(other.remote![2]!))) remotes.add(remote[1]!);
    const branches = new Map<string, boolean>();
    for (const setting of settings) if (setting.branch?.[2] === "remote") {
      const name = setting.branch[1]!;
      branches.set(name, (branches.get(name) ?? true) && (setting.value === "." || remotes.has(setting.value)));
    }
    const retained: Array<{ key: string; value: string }> = [];
    for (const setting of settings) {
      if (setting.remote) {
        // A source that only this machine reaches stays out of the copy, also when it still owes objects: a repository that was
        // fetched only in part is saved with what it has (verifyGitConnectivity).
        if (!remotes.has(setting.remote[1]!)) continue;
        if (setting.remote[2] === "promisor") setting.value = boolean(setting.key, setting.value);
        if (setting.remote[2] === "partialclonefilter" && !setting.value.replace(/^combine:/iu, "").split("+")
          .every(filter => /^(blob:none|blob:limit=[0-9]+[kmg]?|tree:[0-9]+|object:type=(?:blob|tree|commit|tag))$/iu.test(filter))) refuse(setting.key, "filter_not_supported");
        if (setting.remote[2] === "fetch") {
          const refs = setting.value.replace(/^[+^]/u, "").split(":");
          if (refs.length > 2 || !refs.some(Boolean)) refuse(setting.key, "refspec_invalid");
          for (const ref of refs.filter(Boolean)) {
            if (ref.startsWith("-")) refuse(setting.key, "refspec_invalid");
            await git(repo, ["check-ref-format", "--allow-onelevel", "--refspec-pattern", ref]).catch(gitVerdict(() => refuse(setting.key, "refspec_invalid")));
          }
        }
      } else if (setting.branch) {
        if (!(branches.get(setting.branch[1]!) ?? remotes.has("origin"))) continue;
        if (setting.branch[2] === "merge") {
          if (setting.value.startsWith("-")) refuse(setting.key, "ref_invalid");
          await git(repo, ["check-ref-format", "--allow-onelevel", setting.value]).catch(gitVerdict(() => refuse(setting.key, "ref_invalid")));
        }
        if (setting.branch[2] === "rebase" && !["true", "false", "merges", "interactive", "preserve", "yes", "no", "on", "off", "1", "0", ""].includes(setting.value)) refuse(setting.key, "value_not_supported");
      } else if (setting.sparse) setting.value = boolean(setting.key, setting.value);
      else if (setting.key === "extensions.partialclone") {
        if (!remotes.has(setting.value)) continue;
      } else if (!setting.identity) refuse(setting.key, "setting_not_supported");
      retained.push({ key: setting.key, value: setting.value });
    }
    return retained;
  };
  // A repository that Git cannot read fails the same way on every try, so its refusal is final and names the folder. An exit of
  // Git says that only if the same command, asked once more, ends with the same words, while Git itself still answers. A stopped,
  // timed-out or full sandbox, and a disk that is still being restored (FUSE), stay failures that a later try may get past.
  const refuseUnreadable = async (error: unknown, repo: string | undefined): Promise<never> => {
    const failed = error as { message?: unknown; code?: unknown; killed?: unknown; signal?: unknown; repository?: string };
    const field = failed.repository ?? (repo === undefined ? null : repositoryField(repo)), repeat = repeats.get(error as object);
    const disk = typeof fs.statfs === "function" ? await fs.statfs(captureRoot).catch(() => null) : null;
    if (!field || disk?.type === 0x65735546) throw error;
    let reason = /^remote_workspace_archive_(git_object_missing|invalid_git_repository)$/u.exec(String(failed.message))?.[1];
    if (!reason && repeat && typeof failed.code === "number" && failed.killed !== true && !failed.signal
      && !/No space left on device|Disk quota exceeded|paperclip_git_storage_limit:|out of memory|cannot allocate|cannot fork|unable to create thread|Resource temporarily unavailable|Too many open files|Input\/output error/iu.test(String(failed.message))) {
      const second = await repeat().then(() => null, (again: typeof failed) => again);
      if (second?.code === failed.code && second.message === failed.message
        && await git(os.tmpdir(), ["version"]).then(() => true, () => false)) reason = "git_repository_unreadable";
    }
    if (!reason) throw error;
    // Before the walk has found every repository, one whose path is not shown has no place in the order yet.
    return fail(`${reason}: ${field.startsWith("repo=#0 ") ? "repo=(name)" : field}`);
  };
  const assertRepositoryRoot = async (repo: string) => {
    // A damaged `.git` entry, such as a partly removed worktree, is not this
    // directory's repository. Git would fail with a raw command error that
    // names local paths, or discover an enclosing repository and save that
    // repository's settings, refs and index as this directory's state.
    // Git's error wording differs by version and locale, and a valid repository
    // can also fail for other reasons, such as unsafe ownership or a full disk.
    // Those keep their existing diagnostic; only a damaged entry is named here.
    const top = await git(repo, ["rev-parse", "--path-format=absolute", "--show-toplevel"])
      .catch(async (error: unknown) => {
        check();
        if (await damagedGitEntry(repo)) fail("invalid_git_repository");
        throw error;
      });
    if (await fs.realpath(top.trim()).catch(() => null) !== repo) fail("invalid_git_repository");
  };
  const damagedGitEntry = async (repo: string) => {
    // Git's own test for a repository: a `gitdir:` file or a directory with a
    // valid HEAD, and objects and refs in its common directory.
    const isDirectory = (directory: string) => fs.stat(directory).then(entry => entry.isDirectory(), () => false);
    // A non-blocking open never waits on a named pipe; only a regular file is read.
    const readSmall = async (file: string) => {
      check();
      const handle = await fs.open(file, fs.constants.O_RDONLY | fs.constants.O_NONBLOCK).catch(() => null);
      if (!handle) return null;
      try {
        if (!(await handle.stat()).isFile()) return null;
        const bytes = Buffer.alloc(4096), { bytesRead } = await handle.read(bytes, 0, bytes.length, 0);
        return bytes.subarray(0, bytesRead).toString("utf8");
      } finally { await handle.close(); }
    };
    const entry = path.join(repo, ".git");
    let gitDir = entry;
    if ((await fs.lstat(entry).catch(() => null))?.isFile()) {
      const link = /^gitdir: (.+)$/mu.exec(await readSmall(entry) ?? "");
      if (!link) return true;
      gitDir = path.resolve(repo, link[1]!.trim());
    }
    const head = await readSmall(path.join(gitDir, "HEAD"));
    if (!/^(ref: refs\/\S+|[0-9a-f]{40}|[0-9a-f]{64})\s*$/u.test(head ?? "")) return true;
    let common = gitDir;
    if (await fs.lstat(path.join(gitDir, "commondir")).then(() => true, () => false)) {
      const value = await readSmall(path.join(gitDir, "commondir"));
      if (!value?.trim()) return true;
      common = path.resolve(gitDir, value.trim());
    }
    return !await isDirectory(path.join(common, "objects")) || !await isDirectory(path.join(common, "refs"));
  };
  const assertGitOperationComplete = async (repo: string) => {
    await assertRepositoryRoot(repo);
    const gitDir = (await git(repo, ["rev-parse", "--absolute-git-dir"])).trim();
    // A mirror plus the selected index is not a portable continuation of an
    // unfinished Git operation. Never acknowledge a copy that drops its todo,
    // scripts, autostash, or operation-only object references. Inspect the
    // selected worktree's administration directory without following links.
    for (const name of ["rebase-merge", "rebase-apply", "sequencer", "CHERRY_PICK_HEAD",
      "REVERT_HEAD", "MERGE_AUTOSTASH", "BISECT_START"]) {
      const state = await fs.lstat(path.join(gitDir, name)).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "ENOENT") throw error;
        return null;
      });
      if (state) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
    }
    const readState = async (name: string, limit: number) => {
      const file = path.join(gitDir, name), entry = await fs.lstat(file).catch((error: NodeJS.ErrnoException) => {
        if (error.code !== "ENOENT") throw error;
        return null;
      });
      if (!entry) return null;
      if (!entry.isFile() || entry.isSymbolicLink() || entry.size > limit) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      const chunks: Buffer[] = []; let size = 0;
      const saved = await readStableFile(file, async chunk => {
        size += chunk.length;
        if (size > limit) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
        chunks.push(Buffer.from(chunk));
      });
      return { name, sha256: saved.sha256, text: Buffer.concat(chunks).toString("utf8") };
    };
    const mergeHead = await readState("MERGE_HEAD", 8192);
    if (mergeHead) {
      for (const name of ["MERGE_RR", "REBASE_HEAD"]) {
        const exists = await fs.lstat(path.join(gitDir, name)).then(() => true, (error: NodeJS.ErrnoException) => {
          if (error.code !== "ENOENT") throw error;
          return false;
        });
        if (exists) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      }
      if (await git(repo, ["ls-files", "--unmerged", "-z"])) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      const mode = await readState("MERGE_MODE", 16), message = await readState("MERGE_MSG", 4 * 1024 * 1024);
      const original = await readState("ORIG_HEAD", 128), automatic = await readState("AUTO_MERGE", 128);
      if (!original || !message || mode && !["", "no-ff"].includes(mode.text.trim())) return fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      const objects = [...mergeHead.text.trim().split("\n").map(object => ({ object, type: "commit" })),
        { object: original.text.trim(), type: "commit" }, ...(automatic ? [{ object: automatic.text.trim(), type: "tree" }] : [])];
      for (const { object, type } of objects) {
        if (!/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/u.test(object)
          || await git(repo, ["rev-parse", "--verify", `${object}^{${type}}`]).then(value => value.trim()).catch(() => null) !== object) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      }
      return { objects, metadata: ([["MERGE_HEAD", mergeHead], ["MERGE_MODE", mode], ["MERGE_MSG", message], ["ORIG_HEAD", original], ["AUTO_MERGE", automatic]] as const)
        .map(([name, entry]) => ({ name, sha256: entry?.sha256 ?? null })) };
    }
    const bookmark = path.join(gitDir, "REBASE_HEAD");
    const state = await fs.lstat(bookmark).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
      return null;
    });
    if (!state) return null;
    if (!state.isFile() || state.isSymbolicLink() || state.size > 128) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
    const bytes: Buffer[] = []; let size = 0;
    const entry = await readStableFile(bookmark, async chunk => {
      size += chunk.length;
      if (size > 128) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
      bytes.push(Buffer.from(chunk));
    });
    const object = Buffer.concat(bytes).toString("utf8").trim();
    if (!/^(?:[a-f0-9]{40}|[a-f0-9]{64})$/u.test(object)
      || await git(repo, ["rev-parse", "--verify", "REBASE_HEAD^{commit}"]).then(value => value.trim()).catch(() => null) !== object
      || await git(repo, ["ls-files", "--unmerged", "-z"])) fail("git_operation_in_progress: finish or abort the Git operation before saving the workspace");
    return { objects: [{ object, type: "commit" }], metadata: [{ name: "REBASE_HEAD", sha256: entry.sha256 }] };
  };
  const readStableFile = async (source: string, consume?: (bytes: Buffer) => Promise<void>, verifySource = true, logicalPath?: string) => {
    const changed = (check: string, key: string) => failChanged(check, key, logicalPath ?? path.relative(captureRoot, source));
    check();
    if (!verifySource) {
      const handle = await fs.open(source, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
      try {
        const stat = await handle.stat();
        if (!stat.isFile()) changed("file_open", "type");
        if (await fs.realpath(source) !== source) changed("file_open", "realpath");
        const digest = crypto.createHash("sha256"); let size = 0;
        const buffer = Buffer.allocUnsafe(Math.max(1, Math.min(stat.size || 65536, 1024 * 1024)));
        for (;;) {
          check();
          const { bytesRead } = await handle.read(buffer, 0, buffer.length, size);
          if (!bytesRead) break;
          const chunk = buffer.subarray(0, bytesRead);
          digest.update(chunk); size += bytesRead; await consume?.(chunk);
        }
        return { sha256: digest.digest("hex"), size, mode: stat.mode & 0o777 };
      } finally { await handle.close(); }
    }
    const original = await fs.lstat(source, { bigint: true });
    const handle = await fs.open(source, fs.constants.O_RDONLY | fs.constants.O_NOFOLLOW | fs.constants.O_NONBLOCK);
    try {
      const before = await handle.stat({ bigint: true });
      if (!before.isFile()) changed("file_open", "type");
      if (original.dev !== before.dev || original.ino !== before.ino) {
        changed("file_open", (["dev", "ino"] as const).filter(key => original[key] !== before[key]).join(","));
      }
      if (await fs.realpath(source) !== source) changed("file_open", "realpath");
      const digest = crypto.createHash("sha256"); let size = 0;
      const expectedBytes = Number(before.size);
      const buffer = Buffer.allocUnsafe(Math.max(1, Math.min(expectedBytes || 65536, 1024 * 1024)));
      for (;;) {
        check();
        const { bytesRead } = await handle.read(buffer, 0, buffer.length, size);
        if (!bytesRead) break;
        const chunk = buffer.subarray(0, bytesRead);
        digest.update(chunk); size += bytesRead;
        await consume?.(chunk);
      }
      const after = await handle.stat({ bigint: true }), current = await fs.lstat(source, { bigint: true });
      if (size !== expectedBytes) changed("file_read", "size");
      if (await fs.realpath(source) !== source) changed("file_read", "realpath");
      const keys = ["dev", "ino", "size", "mode", "mtimeNs", "ctimeNs"] as const;
      const differs = (key: typeof keys[number]) => before[key] !== after[key] || after[key] !== current[key];
      if (keys.some(differs)) changed("file_read", keys.filter(differs).join(","));
      return { sha256: digest.digest("hex"), size, mode: Number(before.mode & 0o777n) };
    } finally { await handle.close(); }
  };
  /** Returns the sha256 of the bytes that it copied, or null if there is no such file. */
  const copyGitFile = async (source: string, destination: string) => {
    const entry = await fs.lstat(source).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return null; });
    if (!entry) return null;
    if (!entry.isFile() || entry.isSymbolicLink()) fail("unsafe_git_link");
    await fs.mkdir(path.dirname(destination), { recursive: true, mode: 0o700 });
    const output = await fs.open(destination, "w", 0o600);
    try { return (await readStableFile(source, bytes => output.writeFile(bytes))).sha256; } finally { await output.close(); }
  };
  /** Up to 16 at a time. After the first failure nothing new begins, and it is thrown once everything has ended. */
  const inParallel = async <T>(items: T[], work: (item: T) => Promise<void>) => {
    let next = 0, failed = false, failure: unknown;
    await Promise.all(Array.from({ length: Math.min(16, items.length) }, async () => {
      while (!failed && next < items.length) {
        try { await work(items[next++]!); } catch (error) { if (!failed) { failed = true; failure = error; } }
      }
    }));
    if (failed) throw failure;
  };
  const assertGitSourceFence = async (repo: string) => {
    if (!input.gitSourceRoots) return null;
    if (!input.gitSourceRoots.length || input.gitSourceRoots.length > 1536
      || input.gitSourceRoots.some(root => !path.isAbsolute(root) || path.resolve(root) !== root)) fail("online_source_git_requires_shared_fence");
    const directory = async (target: string) => {
      const actual = await fs.realpath(target), entry = await fs.lstat(target, { bigint: true });
      if (!entry.isDirectory() || entry.isSymbolicLink()
        || !input.gitSourceRoots!.some(root => actual === root || actual.startsWith(`${root}${path.sep}`))) {
        fail("online_source_git_requires_shared_fence");
      }
      return { path: actual, device: String(entry.dev), inode: String(entry.ino) };
    };
    const gitDirectory = await directory((await git(repo, ["rev-parse", "--absolute-git-dir"])).trim());
    const commonDirectory = await directory((await git(repo, ["rev-parse", "--path-format=absolute", "--git-common-dir"])).trim());
    const stores: unknown[] = [], seen = new Set<string>();
    const visit = async (target: string, depth: number): Promise<void> => {
      if (depth > 4 || seen.size >= 32) fail("online_source_git_requires_shared_fence");
      const current = await directory(target);
      if (seen.has(current.path)) return;
      seen.add(current.path);
      if (await fs.lstat(path.join(current.path, "info", "http-alternates")).then(() => true,
        (error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return false; })) fail("online_source_git_requires_shared_fence");
      const alternatePath = path.join(current.path, "info", "alternates");
      const entry = await fs.lstat(alternatePath).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return null; });
      if (!entry) { stores.push(current); return; }
      if (!entry.isFile() || entry.isSymbolicLink() || entry.size > 64 * 1024) fail("online_source_git_requires_shared_fence");
      const chunks: Buffer[] = []; let size = 0;
      const saved = await readStableFile(alternatePath, async bytes => {
        size += bytes.length;
        if (size > 64 * 1024) fail("online_source_git_requires_shared_fence");
        chunks.push(Buffer.from(bytes));
      });
      const values = Buffer.concat(chunks).toString("utf8").split("\n").filter(Boolean);
      if (values.length > 32 || values.some(value => /[\0\r]/.test(value) || value.startsWith('"'))) fail("online_source_git_requires_shared_fence");
      stores.push({ ...current, alternatesSha256: saved.sha256 });
      for (const value of values) await visit(path.resolve(current.path, value), depth + 1);
    };
    await visit(path.join(commonDirectory.path, "objects"), 0);
    return { gitDirectory, commonDirectory, stores };
  };
  const gitStatePath = async (repo: string, name: string) => (await git(repo, ["rev-parse", "--path-format=absolute", "--git-path", name])).trim();
  // The same connectivity check the save runs: every reachable object (refs, index, saved Git state) is
  // present, and the save's heavier hashing of every loose object and pack stays at the save. Only Git's own
  // report of a missing object refuses (an fsck exit code below 128 with its missing-object bit 02 set, and a
  // line naming the object or a ref/index entry pointing at one); a killed or timed-out child, Git dying (128),
  // or any other fsck error is not a refusal and the save after the turn decides. The check reads no reflogs, as
  // capture's copy has none; a shallow or partial clone is checked in place with the same rule.
  const verifyGitConnectivity = async (repo: string) => {
    const missesObjects = async (...promised: string[]) => {
      const fsck = { stdout: "", stderr: "" };
      return git(repo, [...promised, "fsck", "--connectivity-only", "--no-dangling", "--no-reflogs"], undefined, fsck)
        .then(() => false, (error: { code?: unknown; killed?: unknown; signal?: unknown }) => {
          if (typeof error?.code !== "number" || error.code >= 128 || (error.code & 2) === 0 || error.killed === true || error.signal) throw error;
          if (/^missing (?:commit|tree|blob|tag) (?:[0-9a-f]{40}|[0-9a-f]{64})$/mu.test(fsck.stdout)
            || /^error: [^\s:]+: invalid sha1 pointer (?!0+$)(?:[0-9a-f]{40}|[0-9a-f]{64})$/mu.test(fsck.stderr)) return true;
          // `git remote remove` can leave the name of the remote's main branch behind. It names no object, so none is missing.
          if (error.code === 2 && !fsck.stdout.trim()
            && fsck.stderr.trim().split("\n").every(line => /^(?:notice: .*|error: [^\s:]+: invalid sha1 pointer 0+)$/u.test(line))) return false;
          throw error;
        });
    };
    // A repository that was fetched only in part and no longer names its source misses objects too, but it lost none. Git marks
    // the packs of such a fetch and knows from them what was never fetched. Asked again with a source that exists only for this
    // command, it reports what is missing beyond that: an object this repository really lost.
    if (await missesObjects() && await missesObjects("-c", "remote.paperclip-save.promisor=true")) fail("git_object_missing");
  };
  // What the finish asks before the save: whether an object is missing that capture's copy of this folder needs. It starts
  // at every ref and at this worktree's own HEAD and index. git fsck reads every linked worktree's, in the workspace or not,
  // and capture copies neither those nor a graft, and its fsck reads no replacement: none of them may add or hide a missing
  // object here. What a fetch in part never had is not missing, as above, and Git need not list all of that first, which
  // takes fsck 12 s in a partial Paperclip clone. Only Git's own words for an object it cannot read are a yes; any other
  // failure is no answer.
  const copyWillMissObjects = (repo: string) => git(repo, ["--no-replace-objects", "-c", "remote.paperclip-save.promisor=true", "rev-list",
    "--exclude-promisor-objects", "--objects", "--quiet", "--single-worktree", "--all", "--indexed-objects"], undefined, undefined, { GIT_GRAFT_FILE: os.devNull })
    .then(() => false, (error: Error) => {
      if (/^fatal: (?:missing (?:commit|tree|blob|tag) object |bad (?:tree )?object |failed to traverse parents of commit )/imu.test(error.message)) return true;
      throw error;
    });
  // Raise this version, here and in remote-workspace-git-check.ts, whenever verifyGitObjects checks something else or
  // the digests below cover something else. It is part of every digest, so an earlier record then matches nothing.
  const gitCheckSchema = "paperclip.workspace-git-check.v1" as const;
  const checkedGit = new Set([...input.checkedGit?.states ?? [], ...input.checkedGit?.packs ?? []]);
  const gitStates = new Set<string>(), gitPacks = new Map<string, number>();
  const gitCheckRuns = { repositories: 0, histories: 0, packs: 0 };
  // What a capture may spend on older stashes that lie in a borrowed store, all its repositories together. A stash never
  // holds up a save: what isn't there by then stays out.
  let stashTimeMs = 10_000, stashesNotFetched = 0;
  let gitVersion: string | undefined;
  // The index's content without the file times, file numbers, owner and size of its entries. An ordinary `git status`
  // rewrites those after a restore, and the connectivity check doesn't read them. Everything else counts, byte for
  // byte: modes, objects, flags, names, the cache tree and the resolve-undo entries. Null, and so the whole check,
  // for a damaged index, one split over two files, and any layout this doesn't know. Git finds the end of a name by the
  // length in its flags, so an index whose names don't have that length is one that this reads differently from Git.
  const gitIndexDigest = (bytes: Buffer, format: string) => {
    const idBytes = format === "sha1" ? 20 : 32, end = bytes.length - idBytes;
    if (end < 12 || bytes.toString("latin1", 0, 4) !== "DIRC") return null;
    const version = bytes.readUInt32BE(4), count = bytes.readUInt32BE(8), trailer = bytes.subarray(end);
    if (version < 2 || version > 4) return null;
    if (trailer.some(byte => byte !== 0) && !crypto.createHash(format).update(bytes.subarray(0, end)).digest().equals(trailer)) return null;
    const digest = crypto.createHash("sha256").update(bytes.subarray(0, 12));
    let at = 12, length = 0;
    for (let entry = 0; entry < count; entry++) {
      // Times, device and file number (24 bytes), mode (4), owner, group and size (12), object, flags, name.
      const start = at, flags = start + 40 + idBytes;
      if (flags + 2 > end) return null;
      const word = bytes.readUInt16BE(flags);
      let name = flags + ((word & 0x4000) ? 4 : 2), kept = 0;
      if (version === 4) {
        // The name begins like the one before it, without as many bytes of its end as this number says.
        let byte = bytes[name++]!, dropped = byte & 127;
        while ((byte & 128) && name < end && dropped < 0x10000) { byte = bytes[name++]!; dropped = (dropped + 1) * 128 + (byte & 127); }
        if ((byte & 128) || dropped > length) return null;
        kept = length - dropped;
      }
      const nul = bytes.indexOf(0, name);
      if (nul < 0 || nul >= end) return null;
      length = kept + nul - name;
      if (Math.min(length, 0xfff) !== (word & 0xfff)) return null;
      at = version === 4 ? nul + 1 : start + ((nul - start + 8) & ~7);
      if (at > end) return null;
      digest.update(bytes.subarray(start + 24, start + 28)).update(bytes.subarray(start + 40, at));
    }
    for (const entriesEnd = at; at < end;) {
      if (at + 8 > end) return null;
      const signature = bytes.toString("latin1", at, at + 4), next = at + 8 + bytes.readUInt32BE(at + 4);
      if (next > end || signature === "link") return null;
      if (signature === "EOIE" && (next < at + 12 || bytes.readUInt32BE(at + 8) !== entriesEnd)) return null;
      // Untracked files, the file system monitor and where the entries end: rewritten with the times, never objects.
      if (!["UNTR", "FSMN", "EOIE"].includes(signature)) digest.update(bytes.subarray(at, next));
      at = next;
    }
    return digest.digest("hex");
  };
  // Every file in a copy's `.git`: the sha256 and size of its content, and where it is and when it last changed.
  type GitFiles = Map<string, { sha256: string; size: number; identity: string }>;
  const readGitFiles = async (repo: string) => {
    const root = path.join(repo, ".git"), names: string[] = [], index: Buffer[] = [];
    let regular = true;
    const visit = async (relative: string): Promise<void> => {
      for (const entry of (await fs.readdir(path.join(root, relative), { withFileTypes: true }))) {
        const next = relative ? `${relative}/${entry.name}` : entry.name;
        if (entry.isDirectory()) await visit(next); else if (entry.isFile()) names.push(next); else regular = false;
      }
    };
    await visit("");
    const files: GitFiles = new Map();
    let nextName = 0;
    const readers = await Promise.allSettled(Array.from({ length: Math.min(16, names.length) }, async () => {
      while (nextName < names.length) {
        const name = names[nextName++]!, file = path.join(root, name), stat = await fs.lstat(file, { bigint: true });
        const { sha256, size } = await readStableFile(file, name === "index" ? async bytes => { index.push(Buffer.from(bytes)); } : undefined, false);
        files.set(name, { sha256, size, identity: [stat.dev, stat.ino, stat.mode, stat.mtimeNs, stat.ctimeNs].join() });
      }
    }));
    for (const reader of readers) if (reader.status === "rejected") throw reader.reason;
    return { files, regular, index: files.has("index") ? Buffer.concat(index) : null };
  };
  // Names what the check below reads by content alone, never by a time or a file number. All of it is in the copy's
  // own `.git`: refs, HEAD, objects, shallow and promisor boundaries, settings and index. So every file there counts,
  // and nothing that this or a later Git reads can be forgotten in a list. A pack counts with its index files.
  const gitContents = async (repo: string, format: string) => {
    gitVersion ??= (await git(repo, ["version"])).trim();
    const digest = (kind: string, content: unknown) => crypto.createHash("sha256")
      .update(JSON.stringify([gitCheckSchema, gitVersion, format, kind, content])).digest("hex");
    const { files, regular, index } = await readGitFiles(repo), indexDigest = index && gitIndexDigest(index, format);
    const packs = new Map([...files].filter(([name]) => /^objects\/pack\/[^/]+\.pack$/u.test(name)).map(([name, pack]) =>
      [path.basename(name), { size: pack.size, digest: digest("pack", [".pack", ".idx", ".rev"]
        .map(extension => files.get(name.replace(/\.pack$/u, extension))?.sha256 ?? null)) }] as const));
    return { files, packs, state: !regular || index && !indexDigest ? null
      : digest("repository", [...files.keys()].sort().map(name => [name, name === "index" ? indexDigest : files.get(name)!.sha256])) };
  };
  // What passed belongs to the bytes that Git read, and Git and the archive read the copy by themselves, side by side. The
  // archive must hold what was read before the checks (assertCheckedCopies), and nothing may have changed that content by
  // their end. Otherwise nothing is saved. A record needs more: that nobody wrote to the copy in between, not even the same
  // bytes. Git itself does, although it only checks: to read a sparse index as a whole, it makes the lists of the folders
  // that the index leaves out. It writes those that aren't there and gives the others a new time. Such a repository is saved
  // without a record, and the next save checks it again.
  const checkedCopies = new Map<string, GitFiles>();
  const copyAfterChecks = async (repo: string, checked: GitFiles) => {
    const { files } = await readGitFiles(repo);
    let untouched = files.size === checked.size;
    for (const [name, { sha256, identity }] of checked) {
      const now = files.get(name);
      if (now?.sha256 !== sha256) failChanged("git_copy", "sha256");
      // Git gives the shared part of a split index a new time whenever it reads it. No record names a repository with one.
      if (now?.identity !== identity && !name.startsWith("sharedindex.")) untouched = false;
    }
    return { files, untouched };
  };
  // Git writes this extension, which has no content, into every sparse index. The same bytes elsewhere only cost time.
  const hasSparseIndex = async (repo: string) => (await fs.readFile(path.join(repo, ".git", "index"))
    .catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return null; }))?.includes("sdir\0\0\0\0") ?? false;
  const assertCheckedCopies = (tree: string, archived: Entry[]) => {
    const saved = new Map(archived.filter(entry => /(?:^|\/)\.git\//u.test(entry.path)).map(entry => [entry.path, entry.sha256]));
    let checked = 0;
    for (const [repo, files] of checkedCopies) for (const [name, { sha256 }] of files) {
      checked++;
      if (saved.get(path.relative(tree, path.join(repo, ".git", name)).split(path.sep).join("/")) !== sha256) failChanged("git_copy", "sha256");
    }
    if (checked !== saved.size) failChanged("git_copy", "entry");
  };
  // The checks of `git fsck --full --no-dangling` without its single-threaded
  // re-hash of every packed object, which took ~20 s for a Paperclip-sized
  // history on every save. Connectivity proves every reachable object (refs,
  // index, saved Git state) is present; each loose object must hash to its
  // name; index-pack --verify hashes every packed object on several threads.
  // Git reads a pack only through its .idx, and gives a received pack that name
  // last. A pack without one was left by a fetch that was cut off: no object the
  // connectivity check found came from it. It stays in the copy as it is, because
  // nothing here can tell whether another store has what it holds.
  // What the parent save's capture checked is not checked again if its content is the same: a whole repository, or a
  // pack in one that changed. The loose objects of one that changed are all hashed.
  const verifyGitObjects = async (repo: string, listed = true) => {
    const format = (await git(repo, ["rev-parse", "--show-object-format"])).trim();
    if (!["sha1", "sha256"].includes(format)) failGitSetting(repo, "extensions.objectformat", "value_not_supported");
    const contents = await gitContents(repo, format);
    const unchanged = contents.state !== null && checkedGit.has(contents.state);
    gitCheckRuns.repositories++;
    if (!unchanged) {
      gitCheckRuns.histories++;
      await verifyGitConnectivity(repo);
    }
    const objects = await gitStatePath(repo, "objects");
    const listing = async (directory: string) => fs.readdir(directory)
      .catch((error: NodeJS.ErrnoException) => { if (error.code === "ENOENT") return [] as string[]; throw error; });
    const loose = new RegExp(`^[0-9a-f]{${format === "sha1" ? 38 : 62}}$`, "u");
    for (const prefix of unchanged ? [] : (await listing(objects)).filter(name => /^[0-9a-f]{2}$/u.test(name)).sort()) {
      for (const rest of (await listing(path.join(objects, prefix))).filter(name => loose.test(name)).sort()) {
        check();
        const hash = crypto.createHash(format);
        // pipeline forwards read errors and cancellation from both streams and
        // closes them; only damaged zlib data names the entry as damaged Git.
        await pipeline(createReadStream(path.join(objects, prefix, rest), { signal: input.signal }), zlib.createInflate(),
          async (inflated: AsyncIterable<Buffer>) => { for await (const bytes of inflated) hash.update(bytes); },
        ).catch((error: NodeJS.ErrnoException) => { if (/^Z_/u.test(error?.code ?? "")) fail("invalid_git_repository"); throw error; });
        if (hash.digest("hex") !== prefix + rest) fail("invalid_git_repository");
      }
    }
    const packs = path.join(objects, "pack");
    const threads = Math.max(1, Math.min(8, os.availableParallelism?.() ?? os.cpus().length));
    const names = new Set(await listing(packs)), checkedPacks: Array<{ digest: string; size: number }> = [];
    for (const name of [...names].filter(name => name.endsWith(".pack") && names.has(`${name.slice(0, -5)}.idx`)).sort()) {
      const pack = contents.packs.get(name), known = pack && checkedGit.has(pack.digest);
      if (!unchanged && !known) {
        gitCheckRuns.packs++;
        await git(repo, ["index-pack", "--verify", `--threads=${threads}`, path.join(packs, name)]);
      }
      if (pack && known) gitPacks.set(pack.digest, pack.size); else if (pack) checkedPacks.push(pack);
    }
    checkedCopies.set(repo, contents.files);
    // Known content was named by the reading above and not by Git, so there is nothing to compare it with here.
    if (!unchanged) {
      const { files, untouched } = await copyAfterChecks(repo, contents.files);
      // A copy that isn't listed yet is saved with what Git added to it above, before the loose objects were hashed.
      if (!listed) checkedCopies.set(repo, files);
      if (!untouched) return;
    }
    for (const { digest, size } of checkedPacks) gitPacks.set(digest, size);
    if (contents.state !== null) gitStates.add(contents.state);
  };
  const gitStateHash = async (repo: string, name: string) => {
    const file = await gitStatePath(repo, name);
    return readStableFile(file).then(entry => entry.sha256).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error; return null;
    });
  };
  const gitObjectFiles = async (repo: string) => {
    const objects = await gitStatePath(repo, "objects");
    const files: Array<{ path: string; identity: string[]; times: string }> = [];
    const visit = async (relative: string) => {
      const directory = path.join(objects, relative), entry = await fs.lstat(directory);
      if (!entry.isDirectory() || entry.isSymbolicLink() || await fs.realpath(directory) !== directory) fail("unsafe_git_link");
      for (const name of (await fs.readdir(directory)).sort()) {
        const next = relative ? `${relative}/${name}` : name, stat = await fs.lstat(path.join(objects, next), { bigint: true });
        if (stat.isSymbolicLink()) fail("unsafe_git_link");
        if (!relative && (name === "pack" || name === "info" || /^[a-f0-9]{2}$/u.test(name))) { await visit(next); continue; }
        // Alternates are a separate local object store. The ordinary mirror
        // path still dissociates them; this offline path must not drop them.
        // Another agent program leaves an empty one behind, which names no store.
        if (relative === "info" && name === "alternates" && stat.isFile() && stat.size === 0n) continue;
        if (relative === "info" && ["alternates", "http-alternates"].includes(name)) failGitFile(repo, next, "alternate_object_store");
        if (relative === "info" && name === "commit-graphs" && stat.isDirectory()) continue;
        const object = /^[a-f0-9]{2}\/[a-f0-9]{38}(?:[a-f0-9]{24})?$/u.test(next)
          || /^pack\/pack-[a-f0-9]{40}(?:[a-f0-9]{24})?\.(pack|idx|promisor|rev|bitmap|keep)$/u.test(next);
        if (object) {
          if (!stat.isFile()) fail("unsafe_git_link");
          files.push({ path: next, identity: [stat.dev, stat.ino, stat.size, stat.mode].map(String), times: `${stat.mtimeNs} ${stat.ctimeNs}` });
        } else if (!stat.isFile()) {
          // The same program leaves an empty folder of this name. Nothing is lost without it.
          if (name === ".claude-sandbox-noreplace" && stat.isDirectory() && !(await fs.readdir(path.join(objects, next))).length) continue;
          failGitFile(repo, next, "not_a_regular_file");
        }
      }
    };
    await visit("");
    return { objects, files };
  };
  const directories: string[] = [];
  const excludedPaths = new Set<string>();
  for (const relative of input.exclude ?? []) {
    if (!safeRelative(relative)) fail("unsupported_filename");
    excludedPaths.add(relative);
  }
  const excluded = (next: string) => input.exclude?.some(item => next === item || next.startsWith(`${item}/`))
    || next === ".paperclip-runtime" || next.startsWith(".paperclip-runtime/");
  const walk = async (root: string, skipGit = false, statOnly = false) => {
    const entries: Entry[] = [];
    // One bound for the whole walk, including nested directories. Reserve each
    // entry's position before hashing so completion order cannot change identity.
    const pending = new Set<Promise<void>>();
    let failed = false, failure: unknown;
    const checkWalk = () => { if (failed) throw failure; check(); };
    const visit = async (relative: string, parentRepository: string | null = null) => {
      const directory = relative ? path.join(root, relative) : root;
      const directoryStat = await fs.lstat(directory);
      if (!directoryStat.isDirectory() || directoryStat.isSymbolicLink()) failChanged("directory", "type", relative);
      if (await fs.realpath(directory) !== directory) failChanged("directory", "realpath", relative);
      const names = (await fs.readdir(directory)).sort();
      if (skipGit && (input.requireNoGit || input.gitSourceRoots) && (names.includes("commondir") || names.includes("gitdir")
        || names.includes("objects") && names.some(name => ["HEAD", "refs", "packed-refs"].includes(name))
        || names.includes("HEAD") && names.includes("config")
        || path.basename(directory) === "info" && names.some(name => ["alternates", "http-alternates"].includes(name)))) {
        fail("online_source_git_requires_shared_fence");
      }
      const repository = names.includes(".git") ? directory : parentRepository;
      if (skipGit && names.includes(".git") && !excluded(relative ? `${relative}/.git` : ".git")) {
        if (input.requireNoGit) fail("online_source_git_requires_shared_fence");
        // Validate the repository before any Git read below, including the
        // tracked check for node_modules, can use a damaged entry. The finish
        // check names the linked or damaged repository in its feedback.
        await (async () => {
          if ((await fs.lstat(path.join(directory, ".git"))).isSymbolicLink()) fail("unsafe_git_link");
          await assertRepositoryRoot(directory);
        })().catch((error: unknown) => {
          throw error instanceof Error ? Object.assign(error, { repository: repositoryField(directory) }) : error;
        });
      }
      for (const name of names) {
        checkWalk();
        const next = relative ? `${relative}/${name}` : name;
        if (!safeRelative(next)) fail("unsupported_filename");
        if (excluded(next)) {
          excludedPaths.add(next); continue;
        }
        const source = path.join(root, next);
        const stat = await fs.lstat(source);
        if (skipGit && name === ".git") { if (stat.isSymbolicLink()) fail("unsafe_git_link"); directories.push(relative); continue; }
        if (stat.isDirectory()) {
          // Reinstallable dependency trees: npm packages beside package.json, and
          // a Python virtual environment, which links its interpreter by absolute
          // path and has a PEP 405 pyvenv.cfg at its root.
          const marker = await fs.lstat(name === "node_modules" ? path.join(directory, "package.json")
            : path.join(source, "pyvenv.cfg")).catch(() => null);
          if (marker?.isFile() && !marker.isSymbolicLink()) {
            // A failing Git read cannot establish that data is untracked.
            const tracked = repository ? await git(directory, ["ls-files", "-z", "--", name])
              .catch((error: Error) => { throw Object.assign(error, { repository: repositoryField(repository) }); }) : "";
            if (!tracked) { excludedPaths.add(next); continue; }
          }
        }
        if (stat.isSocket() || stat.isFIFO()) {
          // Runtime IPC endpoints have no portable file contents. Record the
          // exclusion without removing the endpoint or dropping adjacent work.
          excludedPaths.add(next); continue;
        }
        if (stat.isDirectory()) {
          entries.push({ path: next, type: "directory", mode: stat.mode & 0o777 });
          await visit(next, repository);
        } else if (stat.isSymbolicLink()) {
          // Links are recorded, never followed. A link that resolves inside the
          // workspace is kept. One that is absolute or leaves the workspace (a
          // browser profile's socket in /tmp, a sandbox cache, a `..` escape)
          // has no portable meaning: record its path as excluded and keep saving.
          const link = await fs.readlink(source);
          if (!safeLink(next, link)) { excludedPaths.add(next); continue; }
          entries.push({ path: next, type: "symlink", target: link });
        } else if (stat.isFile()) {
          const entry: Entry = { path: next, type: "file" };
          entries.push(entry);
          if (statOnly || singlePass) {
            Object.assign(entry, { sha256: "0".repeat(64), size: stat.size, mode: stat.mode & 0o777 });
            continue;
          }
          const read = readStableFile(source, undefined, true, next).then(value => { Object.assign(entry, value); }, error => {
            if (!failed) { failed = true; failure = error; }
          });
          pending.add(read);
          void read.then(() => pending.delete(read));
          if (pending.size >= 32) { await Promise.race(pending); checkWalk(); }
        } else fail("unsupported_entry");
      }
    };
    try {
      await visit("");
      await Promise.all(pending);
      checkWalk();
      return entries;
    } finally {
      // A rejected/cancelled walk must close every active stable read before its
      // caller removes scratch or returns control to a mutating source owner.
      await Promise.all(pending);
    }
  };
  const manifestHash = (manifest: { schema: string; entries: Entry[] }) => crypto.createHash("sha256").update(JSON.stringify(manifest)).digest("hex");
  if (input.kind === "check") {
    // Capture's walk (names, entry types, Git links and roots), then each
    // repository's settings, unfinished Git operation and object store, in
    // capture's order. A refusal also carries its repository's path in the
    // workspace and, for an unfinished operation, which one. Only then the slow
    // question, whether an object is missing, so that it cannot cost a refusal above.
    if (!input.cwd) fail("source_missing");
    const sourceEntry = await fs.lstat(input.cwd!);
    if (!sourceEntry.isDirectory() || sourceEntry.isSymbolicLink()) fail("source_invalid");
    const root = captureRoot = await fs.realpath(input.cwd!);
    const entries = await walk(root, true);
    repositoryOrder = [...new Set(directories)];
    for (const relative of repositoryOrder) {
      const repo = path.join(root, relative);
      repositoryNames.set(repo, relative || ".");
      try {
        const settings = await portableGitSettings(repo);
        await assertGitOperationComplete(repo);
        const offline = await gitStateHash(repo, "shallow") !== null
          || settings.some(setting => /^remote\..*\.promisor$/u.test(setting.key) && setting.value === "true");
        if (offline) await gitObjectFiles(repo);
      } catch (error) {
        if (!(error instanceof Error) || !error.message.startsWith("remote_workspace_archive_")) throw error;
        let operation: string | null = null, linkedWorktree = false;
        if (error.message.startsWith("remote_workspace_archive_git_operation_in_progress")) {
          const gitDir = (await git(repo, ["rev-parse", "--absolute-git-dir"]).catch(() => "")).trim();
          const commonDir = (await git(repo, ["rev-parse", "--path-format=absolute", "--git-common-dir"]).catch(() => "")).trim();
          linkedWorktree = Boolean(gitDir && commonDir && gitDir !== commonDir);
          const has = (name: string) => gitDir ? fs.lstat(path.join(gitDir, name)).then(() => true, () => false) : Promise.resolve(false);
          operation = await has("rebase-apply/applying") ? "am"
            : await has("rebase-merge") || await has("rebase-apply") || await has("REBASE_HEAD") ? "rebase"
            : await has("CHERRY_PICK_HEAD") ? "cherry-pick" : await has("REVERT_HEAD") ? "revert"
            : await has("MERGE_HEAD") || await has("MERGE_AUTOSTASH") ? "merge" : await has("BISECT_START") ? "bisect"
            : await has("sequencer") ? "sequencer" : null;
        }
        throw Object.assign(error, { repository: repositoryField(repo), operation, linkedWorktree });
      }
    }
    // The smallest object store first: a large history can use up the time (about 4 s for a full Paperclip clone), and a
    // small broken repository must be heard before it. What has not answered by then is left to the save.
    const expired = () => deadline !== undefined && Date.now() >= deadline;
    const sized: Array<{ repo: string; kilobytes: number }> = [];
    let everyRepositoryAsked = true;
    for (const relative of repositoryOrder) {
      if (expired()) { everyRepositoryAsked = false; break; }
      const repo = path.join(root, relative), counted = await git(repo, ["count-objects", "-v"]).catch(() => "");
      sized.push({ repo, kilobytes: [...counted.matchAll(/^size(?:-pack)?: (\d+)$/gmu)].reduce((sum, match) => sum + Number(match[1]), 0) });
    }
    for (const { repo } of sized.sort((a, b) => a.kilobytes - b.kilobytes)) {
      if (expired()) { everyRepositoryAsked = false; break; }
      const missing = await copyWillMissObjects(repo).catch(() => null);
      if (missing === null) everyRepositoryAsked = false;
      if (missing) throw Object.assign(new Error("remote_workspace_archive_git_object_missing"), { repository: repositoryField(repo) });
    }
    return { schema, manifestDigest: "", byteSize: 0, sha256: "", entries: entries.length, everyRepositoryAsked };
  }
  if (input.kind === "capture") {
    if (!input.cwd) fail("source_missing");
    const sourceEntry = await fs.lstat(input.cwd!);
    if (!sourceEntry.isDirectory() || sourceEntry.isSymbolicLink()) fail("source_invalid");
    const root = captureRoot = await fs.realpath(input.cwd!);
    if (!(await fs.lstat(root)).isDirectory()) fail("source_invalid");
    const scratch = await fs.realpath(await fs.mkdtemp(path.join(os.tmpdir(), "pc-workspace-capture-")));
    let archiveCreated = false, completed = false, reading: string | undefined;
    try {
      const tree = path.join(scratch, "tree"); await fs.mkdir(tree, { mode: 0o700 });
      const before = await walk(root, true, true);
      const repositories = repositoryOrder = [...new Set(directories)];
      const gitSignatures = new Map<string, Awaited<ReturnType<typeof signature>>>(), checkedBefore = new Set<string>();
      const copiedObjects = new Map<string, Map<string, string | null>>();
      const signature = async (repo: string, settings?: Awaited<ReturnType<typeof portableGitSettings>>) => {
        const fence = await assertGitSourceFence(repo);
        const operation = await assertGitOperationComplete(repo);
        const [[format, index], config, shallow, sparse, statusOut, refsOut, headOut] = await Promise.all([
          git(repo, ["rev-parse", "--show-object-format", "--path-format=absolute", "--git-path", "index"])
            .then(answer => [answer.slice(0, answer.indexOf("\n")), answer.slice(answer.indexOf("\n") + 1).trim()] as const),
          settings ? Promise.resolve(settings) : portableGitSettings(repo),
          gitStateHash(repo, "shallow"),
          gitStateHash(repo, "info/sparse-checkout"),
          // A partial fetch can leave out the commit's own folder lists. Then there is nothing to compare the index with.
          git(repo, ["status", "--porcelain=v2", "-z", "--untracked-files=no"]).catch(async (error: unknown) => {
            if (await git(repo, ["ls-tree", "-r", "--name-only", "HEAD"]).then(() => true, (tree: { code?: unknown }) => typeof tree?.code !== "number")) throw error;
            return null;
          }),
          git(repo, ["for-each-ref", "--format=%(objectname) %(refname)"]),
          git(repo, ["symbolic-ref", "-q", "HEAD"]).catch(() => git(repo, ["rev-parse", "HEAD"])),
        ]);
        const partial = config.some(setting => /^remote\..*\.promisor$/u.test(setting.key) && setting.value === "true");
        const [indexSays, stored] = await Promise.all([
          // An agent's editor or a program of the sandbox asks for the status at any moment, and Git then writes down the new
          // times of the files that it looked at. So the index counts by what it says, as in gitIndexDigest, and byte for byte
          // only where that can't be told.
          fs.readFile(index).then(bytes => gitIndexDigest(bytes, format) ?? crypto.createHash("sha256").update(bytes).digest("hex"),
            (error: NodeJS.ErrnoException) => error.code === "ENOENT" ? null : Promise.reject(error)),
          shallow || partial ? gitObjectFiles(repo) : Promise.resolve(null),
        ]);
        const objectFiles = stored?.files.map(file => [file.path, file.identity]) ?? null;
        return { state: JSON.stringify([statusOut, refsOut, headOut, indexSays, config, shallow, sparse, objectFiles, operation, fence]),
          objects: stored?.objects ?? "", times: new Map(stored?.files.map(file => [file.path, file.times])) };
      };
      // Git gives a pack or an object a new time without changing it: to compare a sparse index with a file outside the chosen
      // folders, even `git status` makes all folder lists again, and those that are there count as used. The signature runs that
      // command itself. So a new time alone refuses nothing, but the file must still hold the bytes that were copied from it.
      const assertSourceUnchanged = async (repo: string, relative: string, at: "git_copy" | "git_recheck") => {
        const before = gitSignatures.get(relative)!, now = await signature(repo), copied = copiedObjects.get(relative);
        if (now.state !== before.state) failChanged(at, "signature", relative);
        await inParallel([...now.times].filter(([name, times]) => before.times.get(name) !== times), async ([name]) => {
          if ((await readStableFile(path.join(now.objects, name))).sha256 !== copied?.get(name)) failChanged(at, "signature", relative);
        });
      };
      for (let index = 0; index < repositories.length; index++) {
        const relative = repositories[index]!, repo = path.join(root, relative), normalized = path.join(scratch, `repo-${index}.git`);
        repositoryNames.set(repo, relative || "."); repositoryNames.set(path.join(tree, relative), relative || ".");
        reading = repo;
        if (singlePass) await assertGitSourceFence(repo);
        const settings = await portableGitSettings(repo);
        if (!singlePass) gitSignatures.set(relative, await signature(repo, settings));
        const offline = await gitStateHash(repo, "shallow") !== null
          || settings.some(setting => /^remote\..*\.promisor$/u.test(setting.key) && setting.value === "true");
        if (offline) {
          // A shallow local clone uses upload-pack. It drops index-only objects
          // and asks a filtered source for promised blobs it never downloaded.
          // Preserve its existing stores and promisor boundaries without fetch;
          // verifyGitObjects(restoredRepo) verifies the copied objects below.
          const format = (await git(repo, ["rev-parse", "--show-object-format"])).trim();
          if (!["sha1", "sha256"].includes(format)) failGitSetting(repo, "extensions.objectformat", "value_not_supported");
          await git(root, ["init", "--bare", "--template=", `--object-format=${format}`, normalized]);
          const { objects, files } = await gitObjectFiles(repo), copied = new Map<string, string | null>();
          copiedObjects.set(relative, copied);
          await inParallel(files, async file => {
            copied.set(file.path, await copyGitFile(path.join(objects, file.path), path.join(normalized, "objects", file.path)));
          });
        } else {
          await git(root, ["-c", "protocol.file.allow=always", "clone", "--mirror", "--no-hardlinks", "--template=", "--", repo, normalized]);
        }
        const destination = path.join(tree, relative, ".git");
        await fs.mkdir(path.dirname(destination), { recursive: true, mode: 0o700 });
        await fs.rename(normalized, destination);
        const sourceGit = (await git(repo, ["rev-parse", "--absolute-git-dir"])).trim();
        const sourceCommon = (await git(repo, ["rev-parse", "--path-format=absolute", "--git-common-dir"])).trim();
        for (const name of ["HEAD", "index", "ORIG_HEAD", "MERGE_HEAD", "MERGE_MSG", "CHERRY_PICK_HEAD", "REVERT_HEAD"]) {
          await fs.copyFile(path.join(sourceGit, name), path.join(destination, name)).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
        }
        for (const name of ["REBASE_HEAD", "MERGE_MODE", "AUTO_MERGE"]) await copyGitFile(path.join(sourceGit, name), path.join(destination, name));
        for (const directory of new Set([sourceGit, sourceCommon])) {
          for (const name of await fs.readdir(directory)) if (/^sharedindex\.[a-f0-9]+$/.test(name)) await fs.copyFile(path.join(directory, name), path.join(destination, name));
        }
        const borrows = path.join(destination, "objects", "info", "alternates");
        if (!offline && (await fs.stat(borrows).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return null; }))?.size) {
          // The copy still borrows objects. Git packs all that the copy needs into it, as `git clone --dissociate` does. But that
          // command knows no index yet, and would drop what only the index names: a staged file, or the list of a folder that a
          // sparse index leaves out.
          const pack = (...promised: string[]) => git(path.join(tree, relative), [...promised, "repack", "-a", "-d"]);
          await pack().catch(async (error: { code?: unknown }) => {
            if (typeof error?.code !== "number") throw error;
            // Objects borrowed from a repository that was fetched only in part: Git packs them only if it may pass over what was
            // never fetched. verifyGitObjects(restoredRepo) tells that from an object that was lost.
            await pack("-c", "remote.paperclip-save.promisor=true", "-c", "repack.writeBitmaps=false").catch(async () => {
              // If the source lost an object, that is the reason, and it says so. A single pass checks nothing: it takes a
              // repository whose index can't be read as it is, with what its references name.
              if (!singlePass) { await verifyGitConnectivity(repo); throw error; }
              const index = path.join(destination, "index"), aside = path.join(scratch, "index");
              await fs.rename(index, aside).catch(() => { throw error; });
              await pack().catch(() => { throw error; });
              await fs.rename(aside, index);
            });
          });
        }
        await fs.rm(borrows, { force: true });
        for (const name of ["exclude", "attributes"]) {
          await fs.mkdir(path.join(destination, "info"), { recursive: true });
          await fs.copyFile(path.join(sourceCommon, "info", name), path.join(destination, "info", name)).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; });
        }
        await copyGitFile(await gitStatePath(repo, "shallow"), path.join(destination, "shallow"));
        await copyGitFile(await gitStatePath(repo, "info/sparse-checkout"), path.join(destination, "info", "sparse-checkout"));
        const restoredRepo = path.join(tree, relative);
        await git(restoredRepo, ["config", "core.bare", "false"]);
        await git(restoredRepo, ["config", "--unset-all", "remote.origin.mirror"]).catch(() => undefined);
        await git(restoredRepo, ["remote", "remove", "origin"]).catch(() => undefined);
        for (const setting of settings) await git(restoredRepo, ["config", "--add", setting.key, setting.value]);
        // Removing the source-only remote also removes its refs. Restore every
        // source ref without using the network; objects are already self-contained.
        const refs = await git(repo, ["for-each-ref", "--format=%(objectname) %(refname)"]);
        const updates = refs.split("\n").filter(Boolean).map(row => {
          const [object, ref] = row.split(" "); return `update ${ref} ${object}\n`;
        }).join("");
        // All refs go into one file, without a reflog line for each ref that this copy writes: with thousands of
        // refs, those files were half of the archive's entries. The copy is scratch, so nothing is flushed to disk.
        const scratchRefs = ["-c", "core.logAllRefUpdates=false", "-c", "core.fsync=none"];
        if (updates) {
          await git(restoredRepo, [...scratchRefs, "update-ref", "--stdin"], updates).catch(async (error: { code?: unknown }) => {
            // Git also rejects a reference whose object it cannot read. Then the objects are the reason, and they say so. Where the
            // reference never came into being, only the source still tells what it names.
            if (typeof error?.code === "number") { await verifyGitObjects(restoredRepo); await verifyGitConnectivity(repo); }
            throw error;
          });
          await git(restoredRepo, [...scratchRefs, "pack-refs", "--all"]);
        }
        // The list of stashes is the reflog of refs/stash and nothing else, so this one reflog is saved, byte for byte. Git passes
        // over lines in it that make no sense. A file that is no list, or far too long for one, stays out and refuses nothing.
        if (/ refs\/stash$/mu.test(refs)) {
          const lines: Buffer[] = []; let size = 0;
          const listed = await readStableFile(path.join(sourceCommon, "logs", "refs", "stash"), async bytes => {
            size += bytes.length; if (size > 4 * 1024 * 1024) fail("unsupported_entry");
            lines.push(Buffer.from(bytes));
          }, false).then(() => true, () => false);
          check();
          if (listed) {
            await fs.mkdir(path.join(destination, "logs", "refs"), { recursive: true, mode: 0o700 });
            await fs.writeFile(path.join(destination, "logs", "refs", "stash"), Buffer.concat(lines), { mode: 0o600 });
          }
          // Only that list names the older stashes. The clone of a repository that borrows objects packs what a reference names and
          // leaves them out, so the copy packs them itself while it sees the source's objects. What the source has lost stays out.
          const borrows = await fs.stat(path.join(await gitStatePath(repo, "objects"), "info", "alternates")).then(file => file.size > 0, () => false);
          if (listed && borrows && !offline) {
            const started = Date.now(), objects = path.join(destination, "objects"), packs = path.join(objects, "pack");
            // Neither Git's "no" nor the end of the time refuses anything here. The end of the whole capture still does.
            const inTime = async (cwd: string, args: string[], stdin?: string) => {
              const limitMs = stashTimeMs - (Date.now() - started);
              const answer = limitMs > 0 ? await git(cwd, args, stdin, undefined, undefined, limitMs).catch(() => null) : null;
              check(); return answer;
            };
            for (const directory of [packs, path.join(objects, "info")]) await fs.mkdir(directory, { recursive: true, mode: 0o700 });
            const complete = new Set(await fs.readdir(packs));
            const pack = async (stashes: string[]) => {
              const packed = await inTime(restoredRepo, ["pack-objects", "-q", "--revs", "--non-empty", "--missing=allow-any", path.join(packs, "pack")],
                `${[...stashes, "--not", ...new Set(refs.split("\n").filter(Boolean).map(row => row.split(" ")[0]!))].join("\n")}\n`);
              // A command that failed or was stopped can leave a part of a pack. None of it gets into the save.
              for (const name of await fs.readdir(packs)) if (packed !== null) complete.add(name); else if (!complete.has(name)) await fs.rm(path.join(packs, name));
              return packed !== null;
            };
            // One that can't be read keeps only itself away: what doesn't go together is tried in halves.
            const take = async (stashes: string[]): Promise<void> => {
              if (await pack(stashes)) return;
              if (stashes.length === 1) { stashesNotFetched++; return; }
              await take(stashes.slice(0, stashes.length >> 1)); await take(stashes.slice(stashes.length >> 1));
            };
            const list = await inTime(repo, ["rev-list", "--walk-reflogs", "refs/stash"]), stashes = [...new Set(list?.split("\n").filter(Boolean))];
            if (list === null) stashesNotFetched++;
            if (stashes.length) {
              await fs.writeFile(path.join(objects, "info", "alternates"), `${await gitStatePath(repo, "objects")}\n`);
              await take(stashes);
              await fs.rm(path.join(objects, "info", "alternates"));
            }
            stashTimeMs -= Date.now() - started;
          }
        }
        const operation = await assertGitOperationComplete(repo);
        for (const entry of operation?.metadata ?? []) {
          if (await gitStateHash(restoredRepo, entry.name) !== entry.sha256) failChanged("git_state", "sha256", relative);
        }
        for (const { object, type } of operation?.objects ?? []) {
          const present = await git(restoredRepo, ["cat-file", "-e", `${object}^{${type}}`]).then(() => true).catch(() => false);
          if (!present && !offline) await git(restoredRepo, ["-c", "protocol.file.allow=always", "fetch", "--no-tags", "--no-recurse-submodules",
            "--no-write-fetch-head", "--no-auto-maintenance", "--", repo, object]);
          await git(restoredRepo, ["cat-file", "-e", `${object}^{${type}}`]);
        }
        if (!singlePass) {
          // What Git writes for a sparse index while it checks belongs into the archive, so this copy is checked before it is
          // listed. A list that got lost comes back that way. In a repository that was fetched only in part, Git also makes one
          // that leaves out what was never fetched, reports it as missing and then finds it. That is no loss.
          if (await hasSparseIndex(restoredRepo)) { await verifyGitObjects(restoredRepo, false); checkedBefore.add(relative); }
          await assertSourceUnchanged(repo, relative, "git_copy");
        }
      }
      reading = undefined;
      const originals = new Map(before.map(entry => [entry.path, entry])), copied = await walk(tree, false, true);
      // From here on the checks read the other copies while the archive is written (copyAfterChecks).
      for (const relative of singlePass ? [] : repositories.filter(name => !checkedBefore.has(name)))
        checkBeside(path.join(root, relative), () => verifyGitObjects(path.join(tree, relative)));
      const entries = [...before, ...copied.filter(entry => !originals.has(entry.path))]
        .sort((a, b) => a.path < b.path ? -1 : a.path > b.path ? 1 : 0);
      const manifest = { schema, exclusionPolicy: "paperclip.remote-workspace-exclusions.v1", excluded: [...excludedPaths].sort(), entries };
      let body = Buffer.from(JSON.stringify(manifest));
      if (body.length > 64 * 1024 * 1024) fail("manifest_too_large");
      const length = Buffer.alloc(4); length.writeUInt32BE(body.length);
      const output = await fs.open(input.archivePath, "wx", 0o600);
      archiveCreated = true;
      const writeBuf = Buffer.allocUnsafe(1024 * 1024);
      let writeUsed = 0;
      const writeAllBytes = async (buf: Buffer, byteLength = buf.length, position?: number) => {
        if (position === undefined) { await output.writeFile(byteLength === buf.length ? buf : buf.subarray(0, byteLength)); return; }
        for (let written = 0; written < byteLength;) {
          const result = await output.write(buf, written, byteLength - written, position + written);
          if (!result.bytesWritten) failChanged("archive_write", "size", ".");
          written += result.bytesWritten;
        }
      };
      const flushWrite = async () => { if (!writeUsed) return; const count = writeUsed; writeUsed = 0; await writeAllBytes(writeBuf, count); };
      const appendWrite = async (chunk: Buffer) => {
        if (chunk.length >= writeBuf.length) { await flushWrite(); await writeAllBytes(chunk); return; }
        if (writeUsed + chunk.length > writeBuf.length) await flushWrite();
        chunk.copy(writeBuf, writeUsed); writeUsed += chunk.length;
      };
      const fileEntries = entries.filter(entry => entry.type === "file");
      const fileBytes = input.compressFiles ? fileEntries.reduce((sum, entry) => sum + entry.size!, 0) : 0;
      const expanded = magic.length + length.length + body.length + fileBytes;
      const compress = input.compressFiles === true && expanded >= (input.minExpandedBytes ?? 0) && expanded <= (input.maxExpandedBytes ?? Infinity);
      const table = Buffer.alloc(compress ? totalBytes + rowBytes * fileEntries.length : 0);
      // Git objects are already packed. Independent, byte-aligned chunks can share a final empty block.
      const deflate = (bytes: Buffer, finishFlush: number = zlib.constants.Z_SYNC_FLUSH) => new Promise<Buffer>((resolve, reject) =>
        zlib.deflateRaw(bytes, { finishFlush, level: zlib.constants.Z_BEST_SPEED, chunkSize: bytes.length > 65536 ? 131072 : 16384 },
          (error, packed) => error ? reject(error) : resolve(packed)));
      const deflates = (entry: Entry) => compress && entry.size! > 0 && !/(?:^|\/)\.git\/objects\//u.test(entry.path);
      const writeRow = (index: number, deflated: boolean, stored: number) => {
        if (!compress) return;
        table.writeUInt8(deflated ? 1 : 0, totalBytes + rowBytes * index); table.writeUIntBE(stored, totalBytes + rowBytes * index + 1, 6);
      };
      const prefetched = new Map<number, { bytes: number; promise: Promise<{ sha256: string; size: number; mode: number; chunks: Buffer[]; deflated: boolean }> }>();
      let prefetchCursor = 0, prefetchBytes = 0;
      const fillPrefetch = () => {
        while (prefetchCursor < fileEntries.length && prefetched.size < 16) {
          const nextEntry = fileEntries[prefetchCursor]!, size = nextEntry.size ?? 0;
          if (size > 512 * 1024 || prefetched.size > 0 && prefetchBytes + size > 8 * 1024 * 1024) break;
          const idx = prefetchCursor++, sourcePath = path.join(originals.has(nextEntry.path) ? root : tree, nextEntry.path);
          prefetchBytes += size;
          const promise = (async () => {
            const chunks: Buffer[] = []; let buffered = 0;
            const observed = await readStableFile(sourcePath, async bytes => {
              buffered += bytes.length; if (buffered > size) failChanged("archive_entry", "size", nextEntry.path);
              chunks.push(Buffer.from(bytes));
            }, !singlePass && originals.has(nextEntry.path), nextEntry.path);
            const packed = deflates(nextEntry) ? await deflate(chunks.length === 1 ? chunks[0]! : Buffer.concat(chunks), zlib.constants.Z_FINISH) : null;
            return packed && packed.length < buffered ? { ...observed, chunks: [packed], deflated: true } : { ...observed, chunks, deflated: false };
          })();
          promise.catch(() => undefined);
          prefetched.set(idx, { bytes: size, promise });
        }
      };
      try {
        await appendWrite(compress ? compressedMagic : magic); await appendWrite(length); await appendWrite(body);
        if (compress) await appendWrite(table);
        for (let i = 0; i < fileEntries.length; i++) {
          const entry = fileEntries[i]!;
          if (prefetchCursor < i) prefetchCursor = i;
          fillPrefetch();
          const slot = prefetched.get(i);
          if (slot) {
            prefetched.delete(i); prefetchBytes -= slot.bytes;
            const observed = await slot.promise;
            if (observed.size !== entry.size) failChanged("archive_entry", "size", entry.path);
            if (observed.mode !== entry.mode) failChanged("archive_entry", "mode", entry.path);
            entry.sha256 = observed.sha256;
            for (const chunk of observed.chunks) await appendWrite(chunk);
            writeRow(i, observed.deflated, observed.chunks.reduce((sum, chunk) => sum + chunk.length, 0));
          } else {
            // Let the first chunk decide, then deflate up to four 1 MiB chunks in parallel, writing in order.
            const batch: Buffer[] = [];
            let packed: boolean | undefined, stored = 0;
            const append = async (bytes: Buffer) => { stored += bytes.length; await appendWrite(bytes); };
            const drain = async () => {
              for (const part of await Promise.all(batch.splice(0).map(bytes => deflate(bytes)))) await append(part);
            };
            const observed = await readStableFile(path.join(originals.has(entry.path) ? root : tree, entry.path), !deflates(entry) ? appendWrite : async bytes => {
              if (packed === undefined) {
                const first = await deflate(bytes);
                packed = first.length < bytes.length;
                await append(packed ? first : bytes);
              } else if (!packed) await appendWrite(bytes);
              else if (batch.push(Buffer.from(bytes)) === 4) await drain();
            }, !singlePass && originals.has(entry.path), entry.path);
            if (packed) { await drain(); await append(Buffer.from([3, 0])); }
            writeRow(i, packed === true, packed ? stored : observed.size);
            if (observed.size !== entry.size) failChanged("archive_entry", "size", entry.path);
            if (observed.mode !== entry.mode) failChanged("archive_entry", "mode", entry.path);
            entry.sha256 = observed.sha256;
          }
        }
        await flushWrite();
        body = Buffer.from(JSON.stringify(manifest));
        if (body.length !== length.readUInt32BE(0)) failChanged("manifest_write", "size", ".");
        await writeAllBytes(body, body.length, magic.length + 4);
        if (compress) {
          table.writeBigUInt64BE(BigInt(fileBytes), 0);
          await writeAllBytes(table, table.length, magic.length + 4 + body.length);
        }
      } finally {
        await Promise.allSettled([...prefetched.values()].map(slot => slot.promise));
        await output.close();
      }
      directories.length = 0;
      if (!singlePass) {
        const after = await walk(root, true);
        if (JSON.stringify(before) !== JSON.stringify(after)) {
          const mismatch = before.findIndex((entry, index) => JSON.stringify(entry) !== JSON.stringify(after[index]));
          const relative = mismatch < 0 ? after[before.length]?.path : before[mismatch]?.path;
          failChanged("tree_compare", "entry", relative ?? ".");
        }
      }
      for (const relative of singlePass ? [] : repositories) await assertSourceUnchanged(path.join(root, relative), relative, "git_recheck");
      const content = await hashFile(input.archivePath), manifestDigest = manifestHash(manifest);
      await gitChecks; check();
      if (!singlePass) assertCheckedCopies(tree, fileEntries);
      if (input.manifestPath) await fs.writeFile(input.manifestPath, body, { flag: "wx", mode: 0o600 });
      if (input.countsPath) {
        // Nothing after this needs the budget, and the whole archive never waits longer than this for its delta.
        const began = Date.now(), counts: GitObjects[] = [], end = Math.min(deadline ?? Infinity, began + (input.countsMs ?? 30_000)); deadline = end; leastGitMs = 1;
        const counted = await (async () => {
          for (const relative of repositories) { if (Date.now() >= end) return false; counts.push(await gitObjectNames(path.join(tree, relative), relative)); }
          return true;
        })().catch(() => false);
        await fs.writeFile(input.countsPath, JSON.stringify({ ms: Date.now() - began, git: counted ? counts : null }), { flag: "wx", mode: 0o600 }).catch(() => undefined);
      }
      // The receipt that carries this record holds 16 KiB. What doesn't fit is left out, smallest packs first, and is
      // checked again at the next save. Without the source checks of a full capture there is no record.
      const states = [...gitStates].slice(0, 150);
      const packs = [...gitPacks].sort((a, b) => b[1] - a[1]).slice(0, 150 - states.length).map(([digest]) => digest);
      completed = true;
      return { schema: compress ? compressedSchema : schema, manifestDigest, ...content, entries: entries.length,
        ...(gitCheckRuns.repositories ? { gitCheckRuns, ...(states.length || packs.length ? { gitCheck: { schema: gitCheckSchema, states, packs } } : {}) } : {}),
        ...(stashesNotFetched ? { stashesNotFetched } : {}) };
    } catch (error) {
      // A capture that fails elsewhere starts no further check, and the running one ends before its copy is removed.
      return await refuseUnreadable(await endGitChecks(error), reading);
    } finally {
      if (archiveCreated && !completed) await fs.rm(input.archivePath, { force: true });
      await fs.rm(scratch, { recursive: true, force: true });
    }
  }
  if (!/^[a-f0-9]{64}$/.test(input.expectedManifestDigest ?? "") || (input.kind === "restore" ? !input.targetDir : !(input.outputPath ?? input.wholePath) !== !(input.basePath ?? input.delta))) fail("restore_binding_invalid");
  if (input.maxEntries !== undefined && (!Number.isSafeInteger(input.maxEntries) || input.maxEntries < 0)) fail("restore_binding_invalid");
  if (input.maxManifestBytes !== undefined && (!Number.isSafeInteger(input.maxManifestBytes) || input.maxManifestBytes < 0)) fail("restore_binding_invalid");
  type Stored = { offset: number; size: number; deflated: boolean };
  type Notes = { base: { snapshotId: string; manifestDigest: string } | null; git: GitObjects[] };
  const readManifest = (bytes: Buffer, expectedDigest: string) => {
    const manifest = JSON.parse(bytes.toString("utf8")) as { schema: string; entries: Entry[] };
    if (manifest.schema !== schema || !Array.isArray(manifest.entries) || manifestHash(manifest) !== expectedDigest) fail("manifest_mismatch");
    return manifest;
  };
  /** Checks an archive's list and layout. No file's bytes are read until `readBody` asks for them. */
  const openArchive = async (archivePath: string, mode: "r" | "r+", expectedDigest: string) => {
    const archive = await fs.open(archivePath, mode);
    try {
      const prefix = Buffer.alloc(magic.length + 4);
      if ((await archive.read(prefix, 0, prefix.length, 0)).bytesRead !== prefix.length) fail("invalid_header");
      const delta = prefix.subarray(0, magic.length).equals(deltaMagic);
      const compressed = delta || prefix.subarray(0, magic.length).equals(compressedMagic);
      if (!compressed && !prefix.subarray(0, magic.length).equals(magic)) fail("invalid_header");
      check();
      const manifestSize = prefix.readUInt32BE(magic.length);
      if (manifestSize > 64 * 1024 * 1024 || input.maxManifestBytes !== undefined && manifestSize > input.maxManifestBytes) fail("manifest_too_large");
      const bytes = Buffer.alloc(manifestSize);
      if ((await archive.read(bytes, 0, manifestSize, prefix.length)).bytesRead !== manifestSize) fail("truncated");
      check();
      const manifest = readManifest(bytes, expectedDigest);
      if (input.maxEntries !== undefined && manifest.entries.length > input.maxEntries) fail("entry_limit");
      const kinds = new Map<string, string>(); let bodySize = 0;
      for (const entry of manifest.entries) {
        check();
        if (!entry || !safeRelative(entry.path) || kinds.has(entry.path)) fail("invalid_entry");
        const parent = path.posix.dirname(entry.path);
        if (parent !== "." && kinds.get(parent) !== "directory") fail("invalid_parent");
        if (entry.type === "file") {
          if (!Number.isSafeInteger(entry.size) || entry.size! < 0 || !/^[a-f0-9]{64}$/.test(entry.sha256 ?? "")) fail("invalid_file");
          bodySize += entry.size!;
        } else if (entry.type === "symlink") { if (!safeLink(entry.path, entry.target!)) fail("unsafe_symlink"); }
        else if (entry.type !== "directory") fail("invalid_type");
        if (entry.type !== "symlink" && (!Number.isInteger(entry.mode) || entry.mode! < 0 || entry.mode! > 0o777)) fail("invalid_mode");
        kinds.set(entry.path, entry.type);
      }
      // Where each file is in the archive, how long it is there, and whether it must be inflated.
      // Each stored file starts where the previous one ends.
      const files = manifest.entries.filter(entry => entry.type === "file");
      const table = Buffer.alloc(compressed ? totalBytes + rowBytes * files.length : 0);
      if (table.length && (await archive.read(table, 0, table.length, prefix.length + manifestSize)).bytesRead !== table.length) fail("truncated");
      if (compressed && table.readBigUInt64BE(0) !== BigInt(bodySize)) fail("size_mismatch");
      let archiveSize = prefix.length + manifestSize + table.length, notes: Notes | null = null;
      if (delta) {
        const notesLength = Buffer.alloc(4);
        if ((await archive.read(notesLength, 0, 4, archiveSize)).bytesRead !== 4 || notesLength.readUInt32BE(0) > maxNotesBytes) fail("invalid_notes");
        const notesBytes = Buffer.alloc(notesLength.readUInt32BE(0));
        if ((await archive.read(notesBytes, 0, notesBytes.length, archiveSize + 4)).bytesRead !== notesBytes.length) fail("truncated");
        notes = JSON.parse(notesBytes.toString("utf8")) as Notes;
        if (!notes || !Array.isArray(notes.git) || notes.base !== null && (typeof notes.base?.snapshotId !== "string" || !/^[a-f0-9]{64}$/.test(notes.base.manifestDigest))
          || notes.git.some(repo => typeof repo?.path !== "string" || repo.path !== "" && !safeRelative(repo.path)
            || !Number.isSafeInteger(repo.count) || !/^[a-f0-9]{64}$/.test(repo.digest))) fail("invalid_notes");
        // The inventory must cover exactly the repositories in this tree. Otherwise removing the
        // inventory along with an unreachable object would silently disable its check in the box.
        const repositories = new Set<string>();
        for (const [name, kind] of kinds) if (name === ".git" || name.endsWith("/.git")) {
          if (kind !== "directory") fail("invalid_notes");
          repositories.add(name === ".git" ? "" : name.slice(0, -5));
        }
        for (const repo of notes.git) if (repo.count < 0 || !repositories.delete(repo.path)) fail("invalid_notes");
        if (repositories.size) fail("invalid_notes");
        archiveSize += 4 + notesBytes.length;
      }
      const bodies = new Map<Entry, Stored | null>();
      for (const [index, entry] of files.entries()) {
        const row = totalBytes + rowBytes * index, how = compressed ? table.readUInt8(row) : 0, deflated = how === 1;
        const size = compressed ? table.readUIntBE(row + 1, 6) : entry.size!;
        if (how === 2 ? !notes?.base || size !== 0 : how > 1 || (deflated ? !size || !entry.size : size !== entry.size)) fail("invalid_file");
        bodies.set(entry, how === 2 ? null : { offset: archiveSize, size, deflated });
        archiveSize += size;
      }
      if (!Number.isSafeInteger(bodySize) || !Number.isSafeInteger(archiveSize) || (await archive.stat()).size !== archiveSize) fail("size_mismatch");
      const buffer = Buffer.alloc(chunkBytes);
      async function* storedBytes(body: { offset: number; size: number }, tap?: (part: Buffer) => Promise<void>) {
        for (let done = 0; done < body.size;) {
          check(); const read = await archive.read(buffer, 0, Math.min(buffer.length, body.size - done), body.offset + done);
          if (!read.bytesRead) fail("truncated");
          done += read.bytesRead; await tap?.(buffer.subarray(0, read.bytesRead)); yield buffer.subarray(0, read.bytesRead);
        }
      }
      // A compressed file never yields a byte past its listed size. Damaged data, and bytes left behind
      // the end of the compressed data, are named as every other damaged file is.
      const inflateFailed = (error: { code?: unknown }): never => {
        if (error?.code === "ERR_BUFFER_TOO_LARGE") fail("file_size_exceeded");
        if (/^Z_/u.test(String(error?.code))) fail("file_hash_mismatch");
        throw error;
      };
      async function* inflated(entry: Entry, body: Stored, tap?: (part: Buffer) => Promise<void>) {
        if (Math.max(entry.size!, body.size) <= chunkBytes) {
          const stored = Buffer.allocUnsafe(body.size); let used = 0;
          for await (const part of storedBytes(body, tap)) used += part.copy(stored, used);
          const { buffer: whole, engine } = zlib.inflateRawSync(stored, { maxOutputLength: entry.size!, info: true }) as unknown as
            { buffer: Buffer; engine: { bytesWritten: number } };
          if (engine.bytesWritten !== body.size) fail("file_hash_mismatch");
          yield whole; return;
        }
        const inflate = zlib.createInflateRaw({ chunkSize: 256 * 1024 });
        const settled = pipeline(async function* () { for await (const part of storedBytes(body, tap)) yield Buffer.from(part); }, inflate).catch(() => undefined);
        let size = 0;
        try {
          for await (const part of inflate as AsyncIterable<Buffer>) {
            size += part.length;
            if (size > entry.size!) fail("file_size_exceeded");
            yield part;
          }
          if (inflate.bytesWritten !== body.size) fail("file_hash_mismatch");
        } finally { inflate.destroy(); await settled; }
      }
      // Hands over one file's own bytes (or, to `tap`, its bytes as they are stored), and fails unless they are exactly the listed ones.
      const readBody = async (entry: Entry, consume?: (part: Buffer) => Promise<void>, tap?: (part: Buffer) => Promise<void>) => {
        const body = bodies.get(entry) ?? fail("base_not_applied"), digest = crypto.createHash("sha256");
        let expanded = 0;
        try {
          for await (const part of body.deflated ? inflated(entry, body, tap) : storedBytes(body, tap)) {
            await consume?.(part); digest.update(part); expanded += part.length;
          }
        } catch (error) { inflateFailed(error as { code?: unknown }); }
        if (expanded !== entry.size || digest.digest("hex") !== entry.sha256) fail("file_hash_mismatch");
      };
      return { archive, compressed, delta, manifest, manifestBytes: bytes, table, notes, files, bodies, bodySize, archiveSize, readBody, inflateFailed };
    } catch (error) { await archive.close(); throw error; }
  };
  // What is written on the server's disk must leave 5% of the disk free, 256 MiB at least, or nothing is written.
  const roomFor = async (directory: string, bytes: number) => {
    const disk = await fs.statfs(directory);
    return bytes <= disk.bavail * disk.bsize - Math.max(2 ** 28, disk.blocks * disk.bsize / 20);
  };
  type Archive = Awaited<ReturnType<typeof openArchive>>;
  type Source = { from: Archive | null; entry: Entry };
  /** Writes an archive with notes. Every body is copied as its source stores it, and checked against the list. Without a source it is left to the base. */
  const writeSources = async (outputPath: string | undefined, listed: Archive, sources: Source[], notes: Buffer, limitBytes: number,
    failed: (source: Source) => (error: unknown) => never) => {
    const table = Buffer.alloc(totalBytes + rowBytes * sources.length), numbers = [Buffer.alloc(4), Buffer.alloc(4)] as const;
    table.writeBigUInt64BE(BigInt(listed.bodySize), 0);
    let size = magic.length + 8 + listed.manifestBytes.length + table.length + notes.length;
    for (const [index, { from, entry }] of sources.entries()) {
      const body = from?.bodies.get(entry); size += body?.size ?? 0;
      table.writeUInt8(!body ? 2 : body.deflated ? 1 : 0, totalBytes + rowBytes * index); table.writeUIntBE(body?.size ?? 0, totalBytes + rowBytes * index + 1, 6);
    }
    if (size > limitBytes) throw new Error("remote_workspace_snapshot_delta_invalid");
    if (outputPath && !await roomFor(path.dirname(outputPath), size)) fail("no_room_to_expand");
    const output = outputPath ? await fs.open(outputPath, "wx", 0o600) : null; let finished = false;
    try {
      const digest = crypto.createHash("sha256"), held: Buffer[] = []; let heldBytes = 0, written = 0;
      const flush = async () => { for (const part of held.splice(0)) { await output?.writeFile(part); } heldBytes = 0; };
      const write = async (part: Buffer) => {
        if (!output) return;
        digest.update(part); written += part.length;
        // The reader uses its buffer again, so small parts are copied and written together.
        if (part.length < chunkBytes / 4) { held.push(Buffer.from(part)); heldBytes += part.length; if (heldBytes < chunkBytes) return; }
        if (held.length) { const whole = Buffer.concat(held.splice(0)); heldBytes = 0; await output.writeFile(whole); }
        if (part.length >= chunkBytes / 4) await output.writeFile(part);
      };
      numbers[0].writeUInt32BE(listed.manifestBytes.length); numbers[1].writeUInt32BE(notes.length);
      for (const part of [deltaMagic, numbers[0], listed.manifestBytes, table, numbers[1], notes]) await write(part);
      for (const source of sources) if (source.from) await source.from.readBody(source.entry, undefined, write).catch(failed(source));
      await flush();
      if (output && written !== size) fail("size_mismatch");
      finished = true;
      return { sha256: digest.digest("hex"), byteSize: written };
    } finally {
      await output?.close();
      if (output && !finished) await fs.rm(outputPath!, { force: true });
    }
  };
  if (input.delta) {
    const { base, listPath, saveId, countsPath, overBytes, upToBytes } = input.delta;
    const whole = await openArchive(input.archivePath, "r", input.expectedManifestDigest!);
    try {
      let failure: unknown;
      const text = !base || whole.bodySize <= overBytes || magic.length + 4 + whole.manifestBytes.length + whole.bodySize > upToBytes ? null : await fs.readFile(listPath, "utf8").catch(() => null);
      const made = !base || text === null ? null : await (async () => {
        const list = JSON.parse(text) as { schema?: unknown; snapshotId?: unknown; manifestDigest?: unknown; files: [string, number, string][] };
        if (list.schema !== baseListSchema || list.snapshotId !== base.snapshotId || list.manifestDigest !== base.manifestDigest) return null;
        const inBase = new Map(list.files.map(([name, size, sha256]) => [name, `${size} ${sha256}`]));
        const notes = Buffer.from(JSON.stringify({ base: { snapshotId: base.snapshotId, manifestDigest: base.manifestDigest }, git: (JSON.parse(await fs.readFile(countsPath, "utf8")) as { git: GitObjects[] | null }).git ?? fail("git_not_counted") }));
        if (notes.length > maxNotesBytes) return null;
        const sources = whole.files.map(entry => ({ from: inBase.get(entry.path) === `${entry.size} ${entry.sha256}` ? null : whole, entry }));
        return { ...await writeSources(input.outputPath, whole, sources, notes, Infinity, () => error => { throw error; }), sources };
      })().catch((error: unknown) => { failure = error; return null; });
      // After a delta, only what still equals the base is kept. A file that was changed or removed once is not looked for
      // in the base again, and its name and hash don't stay in the box.
      const list = { schema: baseListSchema, ...(made ? base : { snapshotId: saveId, manifestDigest: input.expectedManifestDigest }),
        files: (made ? made.sources.filter(source => !source.from).map(source => source.entry) : whole.files).map(entry => [entry.path, entry.size, entry.sha256]) };
      const next = `${listPath}.${crypto.randomUUID()}`;
      // Without a list the next save is whole, so failing to keep it does not fail this one. An older one must not stay.
      await (async () => {
        await fs.mkdir(path.dirname(next), { recursive: true, mode: 0o700 });
        await fs.writeFile(next, JSON.stringify(list), { flag: "wx", mode: 0o600 }); await fs.rename(next, listPath);
      })().catch(async () => { await fs.rm(next, { force: true }).catch(() => undefined); await fs.rm(listPath, { force: true }); });
      if (failure) throw failure;
      return { schema: made ? deltaSchema : whole.compressed ? compressedSchema : schema, manifestDigest: input.expectedManifestDigest!,
        sha256: made?.sha256 ?? "", byteSize: made?.byteSize ?? 0, entries: whole.manifest.entries.length };
    } finally { await whole.archive.close(); }
  }
  if (input.kind === "rebuild") {
    // A refusal says which of the two is wrong. A full disk, a cancel or a failing read is neither.
    const blame = (which: "base" | "delta" | "whole") => (error: unknown): never => {
      throw error instanceof SyntaxError || error instanceof Error && error.message.startsWith("remote_workspace_archive_")
        ? new Error(`remote_workspace_snapshot_${which}_invalid`, { cause: error }) : error;
    };
    const delta = await openArchive(input.archivePath, "r", input.expectedManifestDigest!).catch(blame("delta"));
    let base: Archive | null = null;
    try {
      const named = delta.notes?.base;
      if (!named || named.snapshotId !== input.baseSnapshotId) throw new Error("remote_workspace_snapshot_delta_invalid");
      if (input.basePath) base = await openArchive(input.basePath, "r", named.manifestDigest).catch(blame("base"));
      if (base?.notes?.base) throw new Error("remote_workspace_snapshot_base_invalid");
      const baseEntries = base ? base.manifest.entries
        : await fs.readFile(input.baseListPath!).then(bytes => readManifest(bytes, named.manifestDigest).entries).catch(blame("base"));
      const inBase = new Map(baseEntries.filter(entry => entry.type === "file").map(entry => [entry.path, entry]));
      const sources = delta.files.map(entry => {
        if (delta.bodies.get(entry)) return { from: delta, entry };
        const same = inBase.get(entry.path);
        if (!same || same.size !== entry.size || same.sha256 !== entry.sha256 || input.stillFromBase && !input.stillFromBase.has(entry.path)) throw new Error("remote_workspace_snapshot_delta_invalid");
        return { from: base, entry: same };
      });
      // Every stored body comes from one input, at most once. Files reserves at most their combined
      // size for this output. Do not let re-encoding noncanonical notes break that bound.
      const content = await writeSources(input.outputPath, delta, sources, Buffer.from(JSON.stringify({ ...delta.notes, base: null })),
        base ? base.archiveSize + delta.archiveSize : Infinity, source => blame(source.from === delta ? "delta" : "base"));
      if (input.wholePath) {
        // Both lists have the expected digest, so they are the same, and the two parts were just checked against it, file by file. Now the other side.
        const whole = await openArchive(input.wholePath, "r", input.expectedManifestDigest!).catch(blame("whole"));
        try { for (const entry of whole.files) await whole.readBody(entry).catch(blame("whole")); } finally { await whole.archive.close(); }
        // The last check of a start: each repository has the objects that the box counted. Git sees only the objects here, never the folder's own settings.
        const scratch = await fs.mkdtemp(`${input.wholePath}-git-`);
        try {
          for (const [index, expected] of delta.notes!.git.entries()) {
            const inside = expected.path ? `${expected.path}/.git/` : ".git/", repo = path.join(scratch, String(index)), own = sources.filter(({ entry }) => entry.path.startsWith(inside));
            const objects = own.filter(({ entry }) => entry.path.startsWith(`${inside}objects/`) && !/\/info\/(?:http-)?alternates$/u.test(entry.path)), config = own.find(({ entry }) => entry.path === `${inside}config`);
            if (!await roomFor(scratch, objects.reduce((sum, { entry }) => sum + entry.size!, 0))) fail("no_room_to_expand");
            const settings: Buffer[] = []; if (config) await config.from!.readBody(config.entry, async part => { settings.push(Buffer.from(part)); });
            await git(scratch, ["init", "--quiet", "--bare", "--template=", `--object-format=${/^\s*objectformat\s*=\s*"?sha256"?\s*$/imu.test(Buffer.concat(settings).toString()) ? "sha256" : "sha1"}`, repo]);
            for (const { from, entry } of objects) {
              const target = path.join(repo, entry.path.slice(inside.length)); await fs.mkdir(path.dirname(target), { recursive: true });
              const output = await fs.open(target, "wx", 0o600); try { await from!.readBody(entry, part => output.writeFile(part)); } finally { await output.close(); }
            }
            const found = await gitObjectNames(repo, expected.path).catch((error: Error) => { if (error.message.endsWith("invalid_git_repository")) return null; throw error; });
            if (found?.count !== expected.count || found.digest !== expected.digest) throw new Error("remote_workspace_snapshot_git_invalid");
          }
        } finally { await fs.rm(scratch, { recursive: true, force: true }); }
      }
      return { schema: deltaSchema, manifestDigest: input.expectedManifestDigest!, ...content, entries: delta.manifest.entries.length };
    } finally { await base?.archive.close(); await delta.archive.close(); }
  }
  const { archive, compressed, delta, manifest, notes, files, bodies, bodySize, archiveSize, readBody, inflateFailed } =
    await openArchive(input.archivePath, input.consumeArchive === true ? "r+" : "r", input.expectedManifestDigest!);
  let staging: string | undefined;
  const stagedDirectories: string[] = [];
  try {
    if (notes?.base) fail("base_not_applied");
    const parent = await fs.realpath(path.dirname(input.targetDir!));
    const existing = await fs.lstat(input.targetDir!).catch((error: NodeJS.ErrnoException) => { if (error.code !== "ENOENT") throw error; return null; });
    // A compressed archive can hold far more than its own size. A consuming restore runs in the sandbox, not on the server's disk.
    if (compressed && input.consumeArchive !== true && !await roomFor(parent, bodySize)) fail("no_room_to_expand");
    if (existing && (!existing.isDirectory() || existing.isSymbolicLink() || (await fs.readdir(input.targetDir!)).length)) fail("target_not_empty");
    check();
    const consume = input.consumeArchive === true;
    const buffer = Buffer.alloc(roundBytes);
    // What `readBody` does, for a small file whose stored bytes are at hand.
    const wholeBody = (entry: Entry, stored: Buffer) => {
      let whole = stored;
      if (bodies.get(entry)!.deflated) {
        try {
          const { buffer: expanded, engine } = zlib.inflateRawSync(stored, { maxOutputLength: entry.size!, info: true }) as unknown as
            { buffer: Buffer; engine: { bytesWritten: number } };
          if (engine.bytesWritten !== stored.length) fail("file_hash_mismatch");
          whole = expanded;
        } catch (error) { inflateFailed(error as { code?: unknown }); }
      }
      if (whole.length !== entry.size || crypto.createHash("sha256").update(whole).digest("hex") !== entry.sha256) fail("file_hash_mismatch");
      return whole;
    };
    // A file above 1 MiB, stored or expanded, is a round of its own. Small neighbors share rounds of up to 8 MiB,
    // where each counts as 4 KiB at least, so a round has at most 2,048 files.
    const weight = (entry: Entry) => Math.max(entry.size!, bodies.get(entry)!.size, 4096);
    const rounds: Entry[][] = []; let room = 0;
    for (const entry of files) {
      const size = weight(entry), large = size > chunkBytes;
      if (large || size > room) { rounds.push([]); room = large ? 0 : roundBytes; }
      rounds.at(-1)!.push(entry); room -= size;
    }
    rounds.reverse();
    // Writes the files into `folder`, the last round first; without one it only checks the compressed ones. Small
    // files take one read, then synchronous calls: waiting for the thread pool at each step of each file took
    // most of a restore. A stop gets its turn between two rounds.
    const eachFile = async (folder?: string) => {
      for (const round of rounds) {
        await new Promise(resolve => setImmediate(resolve)); check();
        const first = round[0]!, start = bodies.get(first)!.offset;
        if (weight(first) > chunkBytes) {
          if (folder) {
            const target = path.join(folder, first.path), output = await fs.open(target, "wx", 0o600);
            try { await readBody(first, part => output.writeFile(part)); } finally { await output.close(); }
            await fs.chmod(target, first.mode!);
          } else if (bodies.get(first)!.deflated) await readBody(first);
          if (consume) await archive.truncate(start);
        } else {
          const last = bodies.get(round.at(-1)!)!, stored = last.offset + last.size - start;
          for (let done = 0; done < stored;) {
            const { bytesRead } = await archive.read(buffer, done, stored - done, start + done);
            if (!bytesRead) fail("truncated");
            done += bytesRead;
          }
          // The whole tail is in memory. Give its space back before the first write, even for compressed files.
          if (consume) await archive.truncate(start);
          for (const entry of round) {
            const { offset, size, deflated } = bodies.get(entry)!;
            if (!folder && !deflated) continue;
            const whole = wholeBody(entry, buffer.subarray(offset - start, offset - start + size));
            if (!folder) continue;
            const output = openSync(path.join(folder, entry.path), "wx", 0o600);
            try { writeFileSync(output, whole); fchmodSync(output, entry.mode!); } finally { closeSync(output); }
          }
        }
      }
    };
    // On the server every compressed file is checked before anything is written. A consuming restore, in the
    // sandbox, expands each file once and finds a damaged one on the way, as in the first format.
    if (compressed && !consume) await eachFile();
    staging = await fs.mkdtemp(path.join(parent, ".workspace-restore-"));
    for (const entry of manifest.entries) {
      if (entry.type === "file") continue;
      check(); const target = path.join(staging, entry.path);
      if (entry.type === "directory") { await fs.mkdir(target, { mode: 0o700 }); stagedDirectories.push(target); }
      else await fs.symlink(entry.target!, target);
    }
    await eachFile(staging);
    for (const entry of manifest.entries.filter(entry => entry.type === "directory").reverse()) {
      check(); await fs.chmod(path.join(staging, entry.path), entry.mode!);
    }
    // Every body was checked against the manifest, whose digest was checked
    // against the expected one; a consumed archive has no bytes left to hash.
    const content = consume ? { sha256: "", byteSize: archiveSize } : await hashFile(input.archivePath);
    check();
    if (input.countGitObjects) for (const expected of notes?.git ?? []) {
      const restored = await gitObjectNames(path.join(staging, expected.path), expected.path);
      if (restored.count !== expected.count || restored.digest !== expected.digest) fail("git_objects_missing");
    }
    await fs.rename(staging, input.targetDir!); staging = undefined;
    return { schema: delta ? deltaSchema : compressed ? compressedSchema : schema, manifestDigest: input.expectedManifestDigest!, ...content, entries: manifest.entries.length };
  } finally {
    await archive.close();
    if (staging) {
      for (const directory of stagedDirectories) await fs.chmod(directory, 0o700).catch(() => undefined);
      await fs.rm(staging, { recursive: true, force: true });
    }
  }
}

type ArchiveInput = Parameters<typeof workspaceArchive>[0];
let activeArchiveWorkers = 0;
const archiveWaiters: Array<() => void> = [];

async function archiveWorkerSlot(signal?: AbortSignal): Promise<() => void> {
  signal?.throwIfAborted();
  await new Promise<void>((resolve, reject) => {
    const start = () => {
      signal?.removeEventListener("abort", abort);
      activeArchiveWorkers++;
      resolve();
    };
    const abort = () => {
      const index = archiveWaiters.indexOf(start);
      if (index >= 0) archiveWaiters.splice(index, 1);
      reject(signal!.reason);
    };
    if (activeArchiveWorkers < 8) start();
    else {
      archiveWaiters.push(start);
      signal?.addEventListener("abort", abort, { once: true });
    }
  });
  return () => { activeArchiveWorkers--; archiveWaiters.shift()?.(); };
}

async function runArchiveWorker(input: ArchiveInput): ReturnType<typeof workspaceArchive> {
  const release = await archiveWorkerSlot(input.signal);
  let workerScratch: string | undefined;
  const fs = await import("node:fs/promises");
  try {
    input.signal?.throwIfAborted();
    const path = await import("node:path"), os = await import("node:os");
    workerScratch = await fs.mkdtemp(path.join(os.tmpdir(), "pc-workspace-archive-worker-"));
    await fs.chmod(workerScratch, 0o700);
    const { signal, ...parameters } = input;
    const source = workspaceArchive.toString().replaceAll("__vite_ssr_dynamic_import__", "import");
    const worker = new Worker(`const {parentPort,workerData}=require("node:worker_threads");
const __name=value=>value;
const controller=new AbortController();
parentPort.on("message",()=>controller.abort());
const archive=${source};
archive({...workerData,signal:controller.signal}).then(result=>parentPort.postMessage({result}),error=>parentPort.postMessage({error:{...error,name:error.name,message:error.message,...(error.cause?.message?{cause:error.cause.message}:{})}})).finally(()=>parentPort.close());`, {
      eval: true, workerData: parameters, execArgv: [], stdout: true, stderr: true,
      env: { ...process.env, TMPDIR: workerScratch, TMP: workerScratch, TEMP: workerScratch },
      resourceLimits: { maxOldGenerationSizeMb: 1024, maxYoungGenerationSizeMb: 64, stackSizeMb: 4 },
    });
    worker.stdout.resume(); worker.stderr.resume();
    const abort = () => worker.postMessage("abort");
    signal?.addEventListener("abort", abort, { once: true });
    if (signal?.aborted) abort();
    try {
      return await new Promise<Awaited<ReturnType<typeof workspaceArchive>>>((resolve, reject) => {
        let result: Awaited<ReturnType<typeof workspaceArchive>> | undefined, failure: Error | undefined;
        worker.once("message", (message: { result?: typeof result; error?: Record<string, unknown> }) => {
          result = message.result;
          // The posted message is applied once: a refused Git setting keeps the bare code as the message.
          if (message.error) {
            const { message: text, ...fields } = message.error;
            failure = Object.assign(remoteWorkspaceArchiveError(String(text)), fields);
          }
        });
        worker.once("error", error => { failure = error; });
        worker.once("exit", code => {
          if (signal?.aborted) reject(signal.reason);
          else if (failure) reject(failure);
          else if (code === 0 && result) resolve(result);
          else reject(new Error("remote_workspace_archive_worker_failed"));
        });
      });
    } finally { signal?.removeEventListener("abort", abort); }
  } finally {
    try { if (workerScratch) await fs.rm(workerScratch, { recursive: true, force: true }); }
    finally { release(); }
  }
}

export const REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE = "remote_workspace_archive_unsupported_git_setting";
export const REMOTE_WORKSPACE_GIT_OBJECT_MISSING_CODE = "remote_workspace_archive_git_object_missing";

/**
 * The error for an archive refusal read back from a worker or a sandbox. A
 * refused Git setting keeps its stable code as the message, as callers compare
 * it; the text that names the repository and the setting is the error's cause.
 */
export function remoteWorkspaceArchiveError(text: string): Error {
  return text.startsWith(`${REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE}: `) && remoteWorkspaceCaptureFailureMessage({ message: text }) === text
    ? new Error(REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE, { cause: new Error(text) })
    : new Error(text);
}

/**
 * The refusal of a Git setting that an error or a recorded cause carries: the
 * text that names the repository and the setting when there is one, else the
 * bare code. Only the archive's allowlisted grammar is returned; otherwise null.
 */
export function remoteWorkspaceGitSettingRefusal(value: unknown): string | null {
  const allowed = (text: unknown) => typeof text === "string"
    && (text === REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE || text.startsWith(`${REMOTE_WORKSPACE_UNSUPPORTED_GIT_SETTING_CODE}: `))
    && remoteWorkspaceCaptureFailureMessage({ message: text }) === text ? text : null;
  if (!(value instanceof Error)) return allowed(typeof value === "string" ? value.trim() : value);
  const message = allowed(value.message.trim());
  if (!message) return null;
  return (value.cause instanceof Error ? allowed(value.cause.message) : null) ?? message;
}

/** The refusal of a repository that is damaged or cannot be read, if it names that repository; otherwise null. */
export function remoteWorkspaceGitRepositoryRefusal(value: unknown): string | null {
  const text = (value instanceof Error ? value.message : typeof value === "string" ? value : "").trim();
  return /^remote_workspace_archive_(?:git_object_missing|invalid_git_repository|git_repository_unreadable): /.test(text)
    && remoteWorkspaceCaptureFailureMessage({ message: text }) === text ? text : null;
}

/** The repository that such a refusal names, in words for people. */
export function refusedGitRepositoryInWords(refusal: unknown): string {
  const name = remoteWorkspaceGitRepositoryRefusal(refusal)?.split(": repo=")[1];
  return !name ? "a repository in the workspace" : name === "." ? "the Git repository at the workspace root"
    : name === "(name)" ? "a Git repository in the workspace, whose path is not shown"
    : name.startsWith("#") ? `the workspace's Git repository ${name}, whose path is not shown` : `the Git repository at ${name}`;
}

export function captureRemoteWorkspaceDirectory(input: { cwd: string; archivePath: string; manifestPath?: string; exclude?: string[]; requireNoGit?: boolean; gitSourceRoots?: string[]; signal?: AbortSignal; singlePass?: boolean }) {
  return runArchiveWorker({ ...input, kind: "capture" });
}

export const readRemoteWorkspaceArchiveDirectories = async (archivePath: string, expectedManifestDigest: string) =>
  (await readRemoteWorkspaceArchiveList(archivePath, expectedManifestDigest)).directories;

export async function readRemoteWorkspaceArchiveList(archivePath: string, expectedManifestDigest: string) {
  const fs = await import("node:fs/promises");
  const crypto = await import("node:crypto");
  const archive = await fs.open(archivePath, "r");
  try {
    const header = Buffer.alloc(10);
    if ((await archive.read(header, 0, 10, 0)).bytesRead !== 10 || !workspaceArchiveFormat(header)) {
      throw new Error("remote_workspace_archive_invalid_header");
    }
    const size = header.readUInt32BE(6);
    if (size > 64 * 1024 * 1024) throw new Error("remote_workspace_archive_manifest_too_large");
    const bytes = Buffer.alloc(size);
    if ((await archive.read(bytes, 0, size, 10)).bytesRead !== size) throw new Error("remote_workspace_archive_truncated");
    if (crypto.createHash("sha256").update(bytes).digest("hex") !== expectedManifestDigest) {
      throw new Error("remote_workspace_archive_manifest_mismatch");
    }
    const manifest = JSON.parse(bytes.toString()) as { schema: string; entries: Array<{ type: string; path: string; size?: number }> };
    if (manifest.schema !== "paperclip.remote-workspace-archive.v1" || !Array.isArray(manifest.entries)) {
      throw new Error("remote_workspace_archive_manifest_mismatch");
    }
    const files = manifest.entries.filter(entry => entry.type === "file");
    return { directories: new Set(manifest.entries.filter(entry => entry.type === "directory").map(entry => entry.path)),
      folder: { bytes: files.reduce((sum, entry) => sum + entry.size!, 0), files: files.length } };
  } finally { await archive.close(); }
}

export function restoreRemoteWorkspaceArchive(input: { archivePath: string; targetDir: string; expectedManifestDigest: string; signal?: AbortSignal; maxEntries?: number; maxManifestBytes?: number }) {
  return runArchiveWorker({ ...input, kind: "restore" });
}

/** Writes the full archive of one that needs a base. Everything is checked against the list before the file counts as written. */
export function rebuildRemoteWorkspaceArchive(input: { archivePath: string; basePath: string; outputPath: string; expectedManifestDigest: string;
  baseSnapshotId: string; signal?: AbortSignal }) {
  return runArchiveWorker({ ...input, kind: "rebuild" });
}

/** Compares an archive that needs a base, together with it, with the whole archive of the same folder at the same moment: the list, and every file's bytes. */
export function compareRemoteWorkspaceArchives(input: { archivePath: string; basePath: string; wholePath: string; expectedManifestDigest: string;
  baseSnapshotId: string; signal?: AbortSignal }) {
  return runArchiveWorker({ ...input, kind: "rebuild" });
}

/** Checks an archive that needs a base when it is received: each file is in it, whole, or in the base's list. Writes nothing. */
export function checkRemoteWorkspaceDelta(input: { archivePath: string; baseListPath: string; expectedManifestDigest: string;
  baseSnapshotId: string; stillFromBase?: ReadonlySet<string>; signal?: AbortSignal }) {
  return runArchiveWorker({ ...input, kind: "rebuild" });
}

export function remoteWorkspaceCaptureFailureMessage(error: unknown): string | null {
  if (!error || typeof error !== "object") return null;
  const failure = error as { message?: unknown; code?: unknown; stderr?: unknown };
  const diskFull = "remote_workspace_sandbox_disk_full: the sandbox disk is full; free space in the sandbox before saving the workspace";
  const validation = [
    "remote_workspace_archive_changed", "remote_workspace_archive_unsupported_filename",
    "remote_workspace_archive_online_source_git_requires_shared_fence",
    "remote_workspace_archive_unsafe_git_link", "remote_workspace_archive_invalid_git_repository",
    "remote_workspace_archive_git_object_missing",
    "remote_workspace_archive_unsafe_symlink",
    "remote_workspace_archive_unsupported_entry", "remote_workspace_archive_source_missing",
    "remote_workspace_archive_source_invalid", "remote_workspace_archive_credential_in_git_remote",
    "remote_workspace_archive_unsupported_git_setting", "remote_workspace_archive_manifest_too_large",
    "remote_workspace_archive_git_operation_in_progress: finish or abort the Git operation before saving the workspace",
    "remote_workspace_sandbox_restoring: the workspace disk was still restoring after 120 s; nothing was saved", "remote_workspace_sandbox_restore_pending", diskFull,
  ];
  if (typeof failure.message === "string" && (validation.includes(failure.message)
    // This allowlist also runs in the relay and controller; a bare prefix
    // match there would copy untrusted sandbox text into save receipts.
    || /^remote_workspace_archive_changed: check=(?:file_open|file_read|directory|git_state|git_copy|archive_entry|manifest_write|tree_compare|git_recheck) key=(?:type|dev|ino|realpath|size|mode|mtimeNs|ctimeNs|sha256|signature|entry)(?:,(?:dev|ino|size|mode|mtimeNs|ctimeNs)){0,5}$/.test(failure.message)
    // A repository that is damaged or cannot be read: only its path in the workspace.
    || failure.message.length <= 640
      && /^remote_workspace_archive_(?:git_object_missing|invalid_git_repository|git_repository_unreadable): (?:repo=(?:\.|(?!\.\.?(?:\/|$))[A-Za-z0-9._@+-]{1,128}(?:\/(?!\.\.?(?:\/|$))[A-Za-z0-9._@+-]{1,128}){0,31})|repo=#[1-9][0-9]{0,5} of [1-9][0-9]{0,5}|repo=\(name\))$/.test(failure.message)
    // A refused Git setting: the repository's path in the workspace and the
    // setting's key or Git file, in the closed grammar workspaceArchive writes.
    || failure.message.length <= 640
      && /^remote_workspace_archive_unsupported_git_setting: (?:repo=(?:\.|(?!\.\.?[/ ])[A-Za-z0-9._@+-]{1,128}(?:\/(?!\.\.?[/ ])[A-Za-z0-9._@+-]{1,128}){0,31})|repo=#[1-9][0-9]{0,5} of [1-9][0-9]{0,5}) (?:key=(?:[a-z0-9-]{1,32}\.(?:[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}(?:\/[A-Za-z0-9_-][A-Za-z0-9._-]{0,63}){0,31}\.|\(url\)\.|\(name\)\.)?[a-z0-9-]{1,32}|\(unprintable\))|file=objects\/(?:[A-Za-z0-9._-]{1,64}(?:\/[A-Za-z0-9._-]{1,64}){0,3}|\(name\))) reason=[a-z_]{1,48}$/.test(failure.message))) {
    return failure.message;
  }
  const childText = (typeof failure.stderr === "string" ? failure.stderr : "")
    + (typeof failure.message === "string" ? failure.message : "");
  if (failure.code === "ENOSPC" || failure.code === "EDQUOT"
    || /No space left on device|Disk quota exceeded|paperclip_git_storage_limit:[^\n]*(?:too little free disk space|too few free inodes|stopped at its storage budget)/i.test(childText)) return diskFull;
  for (const code of ["EACCES", "EPERM", "ENOENT", "ENOTDIR", "EISDIR", "ELOOP", "EMFILE", "ENFILE", "EIO", "EROFS", "EEXIST"]) {
    const message = `remote_workspace_archive_fs_${code.toLowerCase()}`;
    if (failure.code === code || failure.message === message) return message;
  }
  return null;
}

/**
 * A bounded cause for an unclassified sandbox failure. It runs in the sandbox,
 * so it is self-contained. Each field has a fixed key and a value of at most 64
 * `[A-Za-z0-9_]` characters taken from structured error properties; it never
 * includes error text, command lines, or paths.
 */
export function remoteWorkspaceFailureDetail(error: unknown): string {
  if (!error || typeof error !== "object") return "";
  const failure = error as { code?: unknown; signal?: unknown; syscall?: unknown; killed?: unknown; cmd?: unknown; name?: unknown; message?: unknown; stderr?: unknown };
  const fields: string[] = [];
  if (typeof failure.code === "string" && /^(E[A-Z0-9]{1,20}|ERR_[A-Z0-9_]{1,56})$/.test(failure.code)) fields.push(`code=${failure.code}`);
  if (typeof failure.code === "number" && Number.isSafeInteger(failure.code) && failure.code >= 0 && failure.code <= 255) fields.push(`exit=${failure.code}`);
  if (typeof failure.signal === "string" && /^SIG[A-Z0-9]{1,12}$/.test(failure.signal)) fields.push(`signal=${failure.signal}`);
  if (typeof failure.syscall === "string" && /^[a-z_]{1,24}$/.test(failure.syscall)) fields.push(`syscall=${failure.syscall}`);
  if (failure.killed === true) fields.push("killed=true");
  const isGit = typeof failure.cmd === "string" && failure.cmd.startsWith("git ");
  if (isGit) fields.push("program=git");
  if (typeof failure.name === "string" && ["TypeError", "RangeError", "SyntaxError", "ReferenceError", "AbortError"].includes(failure.name)) {
    fields.push(`name=${failure.name}`);
  }
  const reason = typeof failure.message === "string" ? /^(?:remote_workspace_archive_)?([a-z_]{1,48})$/.exec(failure.message)?.[1] : undefined;
  if (reason && (failure.message !== reason || ["unsafe", "unsafe_capture", "invalid_capture", "capture_missing"].includes(reason))) {
    fields.push(`reason=${reason}`);
  } else if (isGit) {
    const childText = (typeof failure.stderr === "string" ? failure.stderr : "")
      + (typeof failure.message === "string" ? failure.message : "");
    if (/paperclip_git_storage_limit:/i.test(childText)
      && !/paperclip_git_storage_limit:[^\n]*(?:too little free disk space|too few free inodes|stopped at its storage budget)/i.test(childText)) {
      fields.push("reason=git_storage_guard_unavailable");
    }
  }
  return fields.join(" ");
}

const REMOTE_WORKSPACE_CHECK_OPERATIONS = ["am", "rebase", "cherry-pick", "revert", "merge", "bisect", "sequencer"] as const;
export type RemoteWorkspaceSaveCheck = {
  refusal: string;
  repository: string | null;
  operation: typeof REMOTE_WORKSPACE_CHECK_OPERATIONS[number] | null;
  linkedWorktree: boolean;
};

/**
 * Runs in the sandbox: capture's refusal rules on one directory, without
 * writing. Prints `{"ok":true}`, with `"everyRepositoryAsked":false` when a
 * repository gave no answer in time, or the refusal, its repository and operation.
 */
export function remoteWorkspaceCheckScript(): string {
  const source = workspaceArchive.toString().replaceAll("__vite_ssr_dynamic_import__", "import");
  return `const __name = (value) => value;\nconst captureFailure = ${remoteWorkspaceCaptureFailureMessage.toString()};\nconst archive = ${source};\nconst budget = Number(process.env.PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS), started = Date.now(), timeoutMs = Number.isSafeInteger(budget) && budget > 0 ? budget : undefined;\narchive({kind:'check',cwd:process.argv[1],archivePath:'',timeoutMs}).then(result=>process.stdout.write(JSON.stringify(result.everyRepositoryAsked === false ? {ok:true,everyRepositoryAsked:false} : {ok:true}))).catch(error=>{const refusal = captureFailure(error);process.stdout.write(JSON.stringify({ok:false,refusal,repository:typeof error?.repository==='string'?error.repository:null,operation:typeof error?.operation==='string'?error.operation:null,linkedWorktree:error?.linkedWorktree===true,timedOut:refusal === null && error?.killed === true && timeoutMs !== undefined && Date.now() - started >= timeoutMs}));});\n`;
}

/**
 * The check script failed without a refusal because a Git child was killed
 * after its budget ran out. The check did not finish; nothing was refused.
 */
export function remoteWorkspaceSaveCheckTimedOut(stdout: string): boolean {
  try {
    const record = JSON.parse(stdout) as Record<string, unknown> | null;
    return record?.ok === false && record.refusal === null && record.timedOut === true;
  } catch { return false; }
}

/**
 * Reads the check script's output. Sandbox text is untrusted: the refusal must
 * be one capture can write, the repository must be in capture's closed
 * grammar, and the operation one of a fixed set. Anything else reads as null.
 */
export function readRemoteWorkspaceSaveCheck(stdout: string): RemoteWorkspaceSaveCheck | null {
  let value: unknown;
  try { value = JSON.parse(stdout); } catch { return null; }
  const record = value && typeof value === "object" ? value as Record<string, unknown> : {};
  if (record.ok !== false || typeof record.refusal !== "string") return null;
  if (remoteWorkspaceCaptureFailureMessage({ message: record.refusal }) !== record.refusal) return null;
  const repository = typeof record.repository === "string" && record.repository.length <= 300
    && /^(?:repo=(?:\.|(?!\.\.?[/ ])[A-Za-z0-9._@+-]{1,128}(?:\/(?!\.\.?[/ ])[A-Za-z0-9._@+-]{1,128}){0,31})|repo=#[1-9][0-9]{0,5} of [1-9][0-9]{0,5})$/.test(record.repository)
    // Capture never names a repository through a `.` or `..` segment.
    && (record.repository === "repo=." || !record.repository.slice("repo=".length).split("/").some(part => part === "." || part === ".."))
    ? record.repository : null;
  const operation = REMOTE_WORKSPACE_CHECK_OPERATIONS.find(name => name === record.operation) ?? null;
  return { refusal: record.refusal, repository, operation, linkedWorktree: record.linkedWorktree === true };
}

/**
 * The same CommonJS program, as a short one that unpacks it and runs it in its own module, with the same arguments. It runs
 * from a file and through `node -e`, where the file's name is only "[eval]": Node before 20.12 can't import() from a name
 * that isn't a full path.
 */
export function packedNodeProgram(source: string): string {
  return `module._compile(require("node:zlib").inflateRawSync(Buffer.from("${deflateRawSync(source).toString("base64")}","base64")).toString(),require("node:path").resolve(__filename));\n`;
}

export function remoteWorkspaceArchiveScript(): string {
  // tsx's function-name preservation helper may appear in Function#toString.
  const source = workspaceArchive.toString().replaceAll("__vite_ssr_dynamic_import__", "import");
  return `const __name = (value) => value;\nconst captureFailure = ${remoteWorkspaceCaptureFailureMessage.toString()};\nconst failureDetail = ${remoteWorkspaceFailureDetail.toString()};\nconst archive = ${source};\nconst [kind, first, second, digestOrMax, modeOrMin, checkedGit] = process.argv.slice(2), budget = Number(process.env.PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS), timeoutMs = Number.isSafeInteger(budget) && budget > 0 ? budget : undefined;\narchive(kind === 'capture' ? {kind,cwd:first,archivePath:second,timeoutMs,countsPath:process.env.PAPERCLIP_WORKSPACE_GIT_COUNTS,countsMs:Number(process.env.PAPERCLIP_WORKSPACE_GIT_COUNTS_MS)||undefined,compressFiles:Number(digestOrMax)>0,maxExpandedBytes:Number(digestOrMax),minExpandedBytes:Number(modeOrMin),checkedGit:checkedGit ? JSON.parse(checkedGit) : undefined} : kind === 'delta' ? {kind:'rebuild',archivePath:first,outputPath:second,expectedManifestDigest:digestOrMax,delta:JSON.parse(modeOrMin)} : {kind,archivePath:first,targetDir:second,expectedManifestDigest:digestOrMax,consumeArchive:modeOrMin === 'consume',countGitObjects:true,timeoutMs}).then(value=>process.stdout.write(JSON.stringify(value))).catch(error=>{const detail = failureDetail(error);process.stderr.write(kind === 'capture' ? captureFailure(error) ?? ('remote_workspace_archive_failed' + (detail ? ': ' + detail : '')) : kind === 'delta' ? detail : error.message);process.exitCode=1;});\n`;
}
