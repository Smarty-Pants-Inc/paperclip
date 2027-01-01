import { and, eq, sql } from "drizzle-orm";
import { executionWorkspaces, heartbeatRunEvents, heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { readRemoteWorkspaceAuthority } from "@paperclipai/shared";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import { logger } from "../../middleware/logger.js";
import { redactNativeReplyText } from "../../redaction.js";
import { maskProviderCredentials, providerInputRedactor } from "../provider-input-redaction.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { readRemoteWorkspaceSaveCheck, remoteWorkspaceCheckScript, remoteWorkspaceSaveCheckTimedOut, type RemoteWorkspaceSaveCheck } from "../remote-workspace-snapshot-archive.js";

// A check costs about one `git fsck --connectivity-only` per repository: well under
// a second for a small history, about 1.5 s for a Paperclip-sized clone, and more for
// many deep histories, linked worktrees or a cold disk. A check cut at this time-out,
// or by a stop of the run, lets the finish go on as when the check cannot run: the
// save after the turn stays the authority.
const SAVE_CHECK_TIMEOUT_MS = 15_000;
export const WORKSPACE_SAVE_CHECK_EVENT_TYPE = "workspace.save_check";

type SaveCheckOutcome = { outcome: "passed" | "refused" | "skipped" | "timed_out"; reason: string | null };

/**
 * The finish's workspace save check. The workspace is saved after the turn; a
 * state the save refuses then holds the task for a person. Throws the refusal
 * back to the agent while it can still repair it. A blocker report is checked
 * too, but hears a refusal only once per run: after the repair, or after that
 * one hand-back, it goes through and hands the task to its owner unchanged.
 * Files the save cannot read are named once per run too, whatever the report
 * says: an agent that cannot change another user's file must still finish.
 * Every finish leaves one run event: its outcome (a skip and why included), the
 * refusal's reason code, and its duration. The event never holds file contents,
 * the environment, or a path.
 */
export async function finishWorkspaceSaveCheck(input: {
  db: Db; binding: { companyId: string; agentId: string; executionWorkspaceId?: string | null }; runId: string;
  pluginTask: unknown; remoteTarget: { leaseId?: string | null } | null | undefined;
  runner: Pick<CommandManagedRuntimeRunner, "execute"> | null | undefined;
  result: { reportedWorkDisposition?: string | null }; session?: { cancelRequested: boolean; admissionAbort?: AbortController };
}): Promise<void> {
  const blocked = input.result.reportedWorkDisposition === "blocked";
  const startedAt = Date.now();
  const record = (outcome: SaveCheckOutcome["outcome"], reason: string | null, handedBack = false, handedBackReason?: string, db = input.db) => {
    const durationMs = Date.now() - startedAt;
    return appendHeartbeatRunEvent(db, { companyId: input.binding.companyId, agentId: input.binding.agentId, runId: input.runId,
      eventType: WORKSPACE_SAVE_CHECK_EVENT_TYPE, stream: "system", level: outcome === "refused" || outcome === "timed_out" ? "warn" : "info",
      message: `workspace save check: ${outcome}${reason ? ` (${reason})` : ""} in ${durationMs} ms`,
      payload: { schema: "paperclip.workspace-save-check.v1", outcome, reason, durationMs, startedAt: new Date(startedAt).toISOString(),
        ...(blocked ? { disposition: "blocked" } : {}),
        ...(blocked || reason === "unreadable_file" ? { handedBack, ...(handedBackReason ? { handedBackReason } : {}) } : {}) },
    }).then(() => true, () => false); // The record cannot change the finish.
  };
  const workspaceId = input.binding.executionWorkspaceId, leaseId = input.remoteTarget?.leaseId;
  const unreachable = input.pluginTask ? "plugin_task" : !input.remoteTarget ? "no_remote_target" : !input.runner ? "no_runner"
    : !workspaceId ? "no_workspace" : !leaseId ? "no_lease" : null;
  if (unreachable || !input.runner || !workspaceId || !leaseId) {
    await record("skipped", unreachable);
    return;
  }
  const checked = await nativeWorkspaceSaveCheck({ db: input.db, companyId: input.binding.companyId, workspaceId, leaseId,
    runner: input.runner, stop: runStopSignal(input.session) });
  const closed = "refusal" in checked ? checked.closed : undefined;
  const refusal = closed ? await unreadableFilesFeedback(input.db, input.binding.companyId, input.runId, closed)
    : "refusal" in checked ? workspaceSaveCheckFeedback(checked) : null;
  const { outcome, reason } = "refusal" in checked
    ? { outcome: refusal ? "refused" as const : "skipped" as const, reason: refusalReason(checked.refusal) } : checked;
  if (!refusal) {
    await record(outcome, reason);
    return;
  }
  if (!blocked && !closed) {
    await record(outcome, reason);
    throw new Error(refusal);
  }
  // Serialize the mark check with its event on the same run row the append will update.
  // Two overlapping reports must not both see an empty history. Never hold the lock across sandbox I/O.
  const handBack = await input.db.transaction(async tx => {
    const db = tx as unknown as Db;
    // An owned event append checks the coordinator under KEY SHARE. Take that lock before
    // the run, in takeover order; the append still verifies the current boot and generation.
    await tx.select({ id: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, input.binding.companyId), eq(nativeRunFinalizations.runId, input.runId))).for("key share");
    await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(
      eq(heartbeatRuns.companyId, input.binding.companyId), eq(heartbeatRuns.id, input.runId))).for("no key update");
    const first = !await refusalHandedBack(db, input.binding.companyId, input.runId, Boolean(closed));
    return await record(outcome, reason, first, undefined, db) && first;
  }).catch(async (error: unknown) => {
    // An unreadable mark must not trap the agent. Capture still runs after the turn.
    logger.warn({ runId: input.runId, ...errorKind(error) }, "workspace save check: the refusal's hand-back mark is unreadable");
    await record(outcome, reason, false, "check_unreadable");
    return false;
  });
  if (handBack) throw new Error(refusal);
}

async function refusalHandedBack(db: Db, companyId: string, runId: string, unreadable: boolean): Promise<boolean> {
  const [row] = await db.select({ id: heartbeatRunEvents.id }).from(heartbeatRunEvents).where(and(
    eq(heartbeatRunEvents.companyId, companyId), eq(heartbeatRunEvents.runId, runId),
    eq(heartbeatRunEvents.eventType, WORKSPACE_SAVE_CHECK_EVENT_TYPE),
    // A blocked Git refusal doesn't count as the run's one chance to repair permissions.
    unreadable ? sql`${heartbeatRunEvents.payload}->>'reason' = 'unreadable_file'`
      : sql`${heartbeatRunEvents.payload}->>'disposition' = 'blocked'`,
    sql`${heartbeatRunEvents.payload}->'handedBack' = 'true'::jsonb`)).limit(1);
  return Boolean(row);
}

/** An error's SQLSTATE code (from it or a cause) and its class: never its message, query, parameters or a path. */
function errorKind(error: unknown): { code: string | null; errorClass: string } {
  const seen = new Set<object>();
  let code: string | null = null;
  for (let at = error; typeof at === "object" && at !== null && !seen.has(at) && !code; at = (at as { cause?: unknown }).cause) {
    seen.add(at);
    const candidate = (at as { code?: unknown }).code;
    if (typeof candidate === "string" && /^[0-9A-Z]{5}$/.test(candidate)) code = candidate;
  }
  return { code, errorClass: error instanceof Error ? error.constructor.name : typeof error };
}

/**
 * The run's stop signal. A Stop aborts it, then cancels the session. When that
 * cancel fails, the run goes on and a later Stop may retry, but the signal stays
 * aborted: it then marks no stop, and the check runs without it. A later Stop
 * during that check is not seen: the check runs to its end, at most its wait.
 */
function runStopSignal(session: { cancelRequested: boolean; admissionAbort?: AbortController } | undefined): AbortSignal | undefined {
  const signal = session?.admissionAbort?.signal;
  return signal?.aborted && !session!.cancelRequested ? undefined : signal;
}

/** The refusal's code, and a refused Git setting's reason: no path, no name. */
function refusalReason(refusal: string): string | null {
  const code = /^remote_workspace_(?:archive_)?([a-z_]+)/.exec(refusal)?.[1];
  const detail = code === "unsupported_git_setting" ? / reason=([a-z_]+)$/.exec(refusal)?.[1] : undefined;
  return code ? (detail ? `${code}:${detail}` : code) : null;
}

/**
 * Runs the workspace save's refusal rules in the run's own sandbox while the
 * run is live, on the directory the save will capture. Returns the refusal, or
 * the outcome when the save would accept the workspace, when this sandbox is
 * not the one the save reads, or when the check cannot run.
 */
export async function nativeWorkspaceSaveCheck(input: {
  db: Db; companyId: string; workspaceId: string; leaseId: string; runner: Pick<CommandManagedRuntimeRunner, "execute">; stop?: AbortSignal;
}): Promise<RemoteWorkspaceSaveCheck | SaveCheckOutcome> {
  let release = () => {};
  try {
    const workspace = await input.db.select({ metadata: executionWorkspaces.metadata }).from(executionWorkspaces)
      .where(and(eq(executionWorkspaces.id, input.workspaceId), eq(executionWorkspaces.companyId, input.companyId)))
      .then(rows => rows[0]);
    const location = workspace ? readRemoteWorkspaceAuthority(workspace.metadata)?.location : null;
    if (!location?.remoteCwd || location.leaseId !== input.leaseId) return { outcome: "skipped", reason: "other_sandbox" };
    // The command may outlive the wait: nothing here can end it in the sandbox.
    const running = input.runner.execute({ command: "node", args: ["-e", remoteWorkspaceCheckScript(), location.remoteCwd],
      cwd: location.remoteCwd, timeoutMs: SAVE_CHECK_TIMEOUT_MS, bypassSession: true,
      env: { NODE_OPTIONS: "", NODE_PATH: "", NODE_NO_WARNINGS: "1", PAPERCLIP_WORKSPACE_ARCHIVE_BUDGET_MS: String(SAVE_CHECK_TIMEOUT_MS - 5_000) } });
    running.catch(() => undefined);
    const result = await Promise.race([running, new Promise<"timed_out" | "run_stopped">(resolve => {
      const timer = setTimeout(() => resolve("timed_out"), SAVE_CHECK_TIMEOUT_MS);
      const stopped = () => resolve("run_stopped");
      input.stop?.addEventListener("abort", stopped, { once: true });
      release = () => { clearTimeout(timer); input.stop?.removeEventListener("abort", stopped); };
      if (input.stop?.aborted) stopped();
    })]);
    if (result === "run_stopped") return { outcome: "skipped", reason: result };
    if (result === "timed_out" || result.timedOut) return { outcome: "timed_out", reason: null };
    if (result.exitCode !== 0) return { outcome: "skipped", reason: "check_failed" };
    const stdout = result.stdout.trim();
    if (stdout === JSON.stringify({ ok: true })) return { outcome: "passed", reason: null };
    return readRemoteWorkspaceSaveCheck(stdout)
      ?? (remoteWorkspaceSaveCheckTimedOut(stdout) ? { outcome: "timed_out", reason: "check_budget" } : { outcome: "skipped", reason: "check_unreadable" });
  } catch {
    return { outcome: "skipped", reason: "check_failed" };
  } finally {
    release();
  }
}

const OPERATION_REPAIR: Record<NonNullable<RemoteWorkspaceSaveCheck["operation"]>, (repo: string) => string> = {
  am: repo => `git -C ${repo} am --abort`,
  rebase: repo => `git -C ${repo} rebase --abort (or --quit to keep the files as they are)`,
  "cherry-pick": repo => `git -C ${repo} cherry-pick --abort (or --quit to keep the files as they are)`,
  revert: repo => `git -C ${repo} revert --abort (or --quit to keep the files as they are)`,
  merge: repo => `git -C ${repo} merge --abort, or resolve the conflicts and commit`,
  bisect: repo => `git -C ${repo} bisect reset`,
  sequencer: repo => `git -C ${repo} cherry-pick --quit, or git -C ${repo} revert --quit`,
};

/**
 * The finish feedback for a workspace the save would refuse, or null when the
 * refusal is not a fixed state of the workspace (a file that changed while it
 * was read, a full disk, a time-out) and the save should simply run. It never
 * offers to remove the workspace root: that would delete the workspace.
 */
export function workspaceSaveCheckFeedback(check: RemoteWorkspaceSaveCheck): string | null {
  const reason = /^remote_workspace_archive_([a-z_]+)/.exec(check.refusal)?.[1];
  const named = check.repository?.startsWith("repo=") ? check.repository.slice("repo=".length) : null;
  // Ours: a repository whose path the save does not print is named by its place in the save's order (#2 of 3).
  const ordinal = named?.startsWith("#") ? named : null;
  const repoPath = ordinal ? null : named;
  const repo = repoPath ?? "<repository>", root = repoPath === ".";
  const where = root ? "the Git repository at the workspace root"
    : repoPath ? `the Git repository at ${repoPath}`
    : ordinal ? `the workspace's Git repository ${ordinal}, whose path is not shown` : "a Git repository in the workspace";
  const setting = /\bkey=(\S+) reason=([a-z_]+)$/.exec(check.refusal);
  const file = /\bfile=(\S+) reason=([a-z_]+)$/.exec(check.refusal);
  // A file the refusal names under objects/ is in the repository's Git directory.
  const gitPath = (name: string) => `git -C ${repo} rev-parse --path-format=absolute --git-path ${name} prints where it is`;
  const keepRoot = " Do not remove the workspace root: that would delete the workspace.";
  let repair: string;
  switch (reason) {
    case "git_operation_in_progress":
      repair = `A Git operation is unfinished in ${where}. Run ${check.operation ? OPERATION_REPAIR[check.operation](repo) : `git -C ${repo} status to see which one, then finish or abort it`}.`
        + (!check.linkedWorktree ? "" : root ? ` The workspace root is itself a linked worktree.${keepRoot}`
          : ` If you no longer need this linked worktree, git -C ${repo} worktree remove --force . removes it instead.`);
      break;
    case "unsupported_git_setting":
      repair = setting?.[2] === "promisor_remote_url_not_portable"
        ? `In ${where}, the partial-clone remote has a fetch or push URL that a restored copy cannot use. Give it a portable https or ssh URL; for a no-push guard use git -C ${repo} remote set-url --push <remote> https://no-push.invalid/<name>.git.`
        : setting?.[2] === "promisor_remote_without_url"
          ? `In ${where}, a filtered fetch by URL recorded a partial-clone remote with no url setting. If you fetched from an https or ssh URL, name it: git -C ${repo} config remote.<URL>.url <URL>. A local path or file:// URL is not carried; fetch from a portable URL instead.`
          : file?.[2] === "alternate_object_store"
            ? `In ${where}, the object store borrows objects from another store. Run git -C ${repo} repack -a -d, then remove the file ${file[1]} in the repository's Git directory; ${gitPath(file[1]!)}.`
            : file && !file[1]!.includes("(")
              ? `In ${where}, the entry ${file[1]} in the repository's Git directory is not a regular file. Remove it; ${gitPath(file[1]!)}.`
              : file
                ? `In ${where}, an entry under objects/ in the repository's Git directory is not a regular file; its name is hidden here. Remove it; ${gitPath("objects")}.`
                : setting && !/\(/u.test(setting[1]!)
                  ? `In ${where}, the setting ${setting[1]} has a value the save does not carry. Correct it, or remove it with git -C ${repo} config --unset-all ${setting[1]}.`
                  : `In ${where}, a setting has a value the save does not carry; its remote or branch name is hidden here. Find it with git -C ${repo} config --local --list, then correct or remove it.`;
      repair += root ? keepRoot : " A repository you do not need can be removed instead.";
      break;
    case "credential_in_git_remote":
      repair = `A remote URL in ${where} holds a credential, a user name, a query or a fragment. Set it without them: git -C ${repo} remote set-url [--push] <remote> <url>.`;
      break;
    case "invalid_git_repository":
      repair = `${where[0]!.toUpperCase()}${where.slice(1)} is damaged, for example a removed worktree's .git file. Run git worktree prune in its main repository and remove the stale .git entry`
        + (root ? `.${keepRoot}` : ", or remove the directory.");
      break;
    case "git_object_missing":
      // Never offer to remove the .git or the directory here: the repository's commits are real, and removing it loses them.
      repair = `Git reports an object missing from ${where}; run git -C ${repo} fsck --connectivity-only --no-dangling to list what is missing. `
        + "Do not remove the repository's .git or its directory: that would lose its commits. "
        + "Restore the missing object only from a trusted copy of this repository, for example its remote, if you can.";
      break;
    case "unsafe_git_link":
      repair = `${repoPath ? `In ${where}, the .git entry or a file in the repository's Git directory` : "A .git entry, or a file inside one,"} is a symbolic link. Replace it with the real directory or file${root ? `.${keepRoot}` : ", or remove the repository."}`;
      break;
    case "unsupported_filename":
      repair = "A path in the workspace has a control character or a backslash in its name. Rename or remove it.";
      break;
    case "unsupported_entry":
      repair = "The workspace holds a device file. Remove it.";
      break;
    default:
      return null;
  }
  const paths = !repoPath ? "" : file ? " The repository's path is relative to the workspace root."
    : " Paths here are relative to the workspace root.";
  return `Paperclip saves this workspace when your turn ends, and the save would refuse it as it is now (${check.refusal}). `
    + `${repair}${paths} Then check that your work is still in place and submit the same report again in this turn. `
    + "If you cannot repair it, report it with paperclip_block. "
    + "Unrepaired, the save is refused after your turn and the task waits on the board.";
}

/** The provider's session cuts a refused report's text at 1,024 characters (codex-driver-values.ts boundedText). */
const REPORT_REFUSAL_MAX_CHARS = 1_024;

/** The agent alone reads this. What to do and how many there are come first: it hears this once, and a long name must not
 * push them out. Then the files with their owner and rights, each one whole, while there is room. */
async function unreadableFilesFeedback(db: Db, companyId: string, runId: string, closed: NonNullable<RemoteWorkspaceSaveCheck["closed"]>) {
  const say = `The save after your turn cannot read ${closed.count === 1 ? "1 entry" : `${closed.count} entries`} of this workspace. `
    + "If authorized, give your user read access (and search access to folders), or move the affected entries outside the workspace. "
    + "Do not expose private files. Then submit the same report again in this turn. If you cannot fix it, submit it again anyway: "
    + "the report will go through, but the workspace changes will not be saved and the task will wait for Retry.";
  // Names are untrusted provider input. Mask the whole path before quoting or fitting it to the report.
  // If the registries are unavailable, still report the count and repair, never the raw names.
  let entries: typeof closed.entries = [];
  try {
    const mask = await providerInputRedactor(db, { companyId, runId });
    entries = closed.entries.map(entry => ({ ...entry, path: maskProviderCredentials(entry.path, mask, redactNativeReplyText) }));
  } catch {
    logger.warn({ runId }, "workspace save check: names withheld because masking was unavailable");
  }
  const list = (names: string[]) => {
    const more = closed.count - names.length;
    return `${say}${names.length ? ` From the workspace root: ${names.join(", ")}.` : ""}${
      more ? ` ${more}${names.length ? " more" : ""} not named here; check permissions locally without printing private names.` : ""}`;
  };
  const named: string[] = [];
  // Masking and quoting can change the order by length. Fit the shortest whole names first.
  const labels = entries.map(({ path, uid, mode }) =>
    `${JSON.stringify(path)} (owner ${uid === 0 ? "root" : `uid ${uid}`}, rights ${mode.toString(8).padStart(4, "0")})`);
  for (const name of labels.sort((a, b) => a.length - b.length)) {
    if (list([...named, name]).length <= REPORT_REFUSAL_MAX_CHARS) named.push(name);
  }
  return list(named);
}
