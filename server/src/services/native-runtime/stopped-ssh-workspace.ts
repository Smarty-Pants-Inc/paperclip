import { createHash } from "node:crypto";
import { posix } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { and, eq, sql } from "drizzle-orm";
import { environmentLeases, environments, executionWorkspaces, heartbeatRuns, issueRecoveryActions, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { remoteWorkspaceRunReferenceSchema } from "@paperclipai/shared";
import { hasAcknowledgedNativeRunStopRequest, isAcknowledgedNativeStop } from "../acknowledged-native-stop.js";
import { resolveEnvironmentExecutionTarget } from "../environment-execution-target.js";
import { environmentService } from "../environments.js";
import { preparedRemoteWorkspaceSource } from "../remote-workspace-lifecycle.js";
import { saveRemoteWorkspace } from "../remote-workspaces.js";
import { createNativeSshCommandRunner } from "./native-ssh-command-runner.js";
import { NativeWorkspaceFinalizationBusyError, tryLockNativeWorkspaceFinalization, withNativeWorkspaceFinalizationOwnership } from "./native-workspace-finalization-ownership.js";
import { inspectSandboxSessionRunner } from "./sandbox-runner-port-holders.js";

// A detached tool can outlive Runner. Inspect from outside the task directory;
// never return process data to the controller. An incomplete view is not proof.
// Only this check's own ancestors may live under the owner's account: any other
// live process could open, write and close a task file between two samples.
// The digest covers each saved entry's identity, size, mode and change times.
const CHECK_DIRECTORY = String.raw`
const fs = require('node:fs');
const root = process.argv[1];
function busy() { process.exit(1); }
function files() {
  const digest = require('node:crypto').createHash('sha256');
  const add = (path, s) => digest.update(JSON.stringify([path, s.dev, s.ino, s.mode, s.nlink, s.uid, s.gid, s.size,
    s.mtimeNs, s.ctimeNs].map(String)) + '\n');
  add('', fs.lstatSync(root, { bigint: true }));
  const walk = relative => {
    for (const name of fs.readdirSync(relative ? root + '/' + relative : root).sort()) {
      const path = relative ? relative + '/' + name : name;
      if (path === '.paperclip-runtime') continue;
      const s = fs.lstatSync(root + '/' + path, { bigint: true });
      add(path, s);
      if (s.isDirectory()) walk(path);
    }
  };
  walk('');
  return digest.digest('hex');
}
function inspect() {
  if (process.platform !== 'linux' || root === '/' || fs.realpathSync(root) !== root ||
      !fs.statSync(root).isDirectory() || !fs.existsSync('/proc/self/fd') ||
      !fs.readFileSync('/proc/mounts','utf8').split('\n').some(row => {
        const [, mount, type, options] = row.split(' ');
        return mount === '/proc' && type === 'proc' && !options.includes('hidepid');
      })) busy();
  const inside = name => name === root || name.startsWith(root + '/');
  const owners = new Set([fs.statSync(root).uid, process.getuid()]);
  const chain = new Set();
  for (let pid = process.pid; pid > 0 && !chain.has(pid);) {
    chain.add(pid);
    const stat = fs.readFileSync('/proc/' + pid + '/stat', 'utf8');
    pid = Number(stat.slice(stat.lastIndexOf(')') + 2).split(' ')[1]);
  }
  for (const pid of fs.readdirSync('/proc').filter(p => /^\d+$/.test(p))) {
    const dir = '/proc/' + pid;
    try {
      const status = fs.readFileSync(dir + '/status', 'utf8');
      if (/^State:\s+[ZX]/m.test(status)) continue;
      const ids = (/^Uid:\s+(.*)$/m.exec(status)?.[1] ?? '').trim().split(/\s+/);
      if (ids.length !== 4 || !chain.has(Number(pid)) && ids.some(id => owners.has(Number(id)))) busy();
      if (inside(fs.readlinkSync(dir + '/cwd'))) busy();
      for (const fd of fs.readdirSync(dir + '/fd')) {
        try { if (inside(fs.readlinkSync(dir + '/fd/' + fd))) busy(); }
        catch (e) { if (e.code !== 'ENOENT') throw e; }
      }
      if (fs.readFileSync(dir + '/maps','utf8').includes(root + '/')) busy();
    } catch (e) {
      if (e.code !== 'ENOENT' && e.code !== 'ESRCH') throw e;
      // A vanished process or a zombie cannot hold files. A live process
      // with an unreadable cwd or descriptor table is ambiguous.
      try {
        const stat = fs.readFileSync(dir + '/stat','utf8');
        if (!stat.slice(stat.lastIndexOf(')') + 1).startsWith(' Z ')) busy();
      }
      catch (again) { if (again.code !== 'ENOENT' && again.code !== 'ESRCH') busy(); }
    }
  }
  process.stdout.write('quiet ' + files());
}
try { inspect(); } catch { busy(); }`;

type Run = typeof heartbeatRuns.$inferSelect;
type Lease = typeof environmentLeases.$inferSelect;
type Source = { run: Run; lease: Lease; issueId: string; workspaceId: string; epoch: number; remoteCwd: string };
const fingerprint = (runId: string) => `stopped-ssh-workspace:${runId}`;
const repairWhere = ({ run, issueId }: Source) => and(eq(issueRecoveryActions.companyId, run.companyId),
  eq(issueRecoveryActions.sourceIssueId, issueId), eq(issueRecoveryActions.fingerprint, fingerprint(run.id)));

// As for a held sandbox export, use a resolved no-replay decision. It can
// coexist with a different active incident and belongs to this Stop only.
async function recordRepair(db: Db, source: Source, reason: string) {
  const { run, issueId, workspaceId, epoch, remoteCwd, lease } = source;
  const { companyId, id: runId } = run;
  await db.transaction(async tx => {
    const [task] = await tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.id, issueId), eq(issues.companyId, companyId))).for("update");
    if (!task) throw new Error("ssh_workspace_task_missing");
    if ((await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(repairWhere(source)).limit(1)).length) return;
    const [current] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId))).for("update");
    if (!current || current.status !== "cancelled" || current.nativeIssueId !== issueId) throw new Error("ssh_workspace_stop_changed");
    const ref = remoteWorkspaceRunReferenceSchema.safeParse(current.runnerProfileJson?.remoteWorkspace);
    if (ref.success && ref.data.state === "saved") return;
    const now = new Date();
    const pi = reason === "history_unverified";
    const nextAction = "Stopped. Changes on the SSH host could not be saved. Your next message will wait. " +
      "Ask the host operator to verify the writer stopped and copy the task directory to a separate recovery location. " +
      "Recording an outcome for the stopped run does not release this hold." +
      (pi ? " Pi conversation seal not verified. Preserve the session file and check its end too." : "");
    await tx.insert(issueRecoveryActions).values({ companyId, sourceIssueId: issueId, fingerprint: fingerprint(runId),
      kind: "active_run_watchdog", cause: "native_continuation_requires_reconciliation", status: "resolved", outcome: "blocked",
      ownerType: "board", nextAction, resolvedAt: now, attemptCount: 1, evidence: { runId, workspaceRestoreFailure: "restore_failed",
        sshWorkspaceRepair: { reason, workspaceId, epoch, leaseId: lease.id, environmentId: lease.environmentId,
          host: lease.metadata?.host, remoteCwd, sessionId: run.nativeSessionId },
        automaticRecovery: { policy: "preserve_without_replay_v1", runId, replay: "blocked", actionOutcome: "unknown", recordedAt: now.toISOString() } } });
  });
}

/** A stopped SSH save reads the source; it never copies back into it. On
 * loss of its lock, fence that exact claim into a board hold. This is not
 * proof of process exit and grants no write, export or cleanup authority. */
export async function handOffInterruptedSshStop(db: Db, selected: Run) {
  const prior = selected.runnerProfileJson?.nativeWorkspaceFinalizationOwner as
    { token?: string; stoppedSsh?: { issueId: string; reference: unknown } } | undefined;
  if (!prior?.stoppedSsh || !prior.token) return false;
  const { companyId, id: runId, nativeIssueId: issueId } = selected;
  const ref = remoteWorkspaceRunReferenceSchema.safeParse(selected.runnerProfileJson?.remoteWorkspace);
  if (!issueId || prior.stoppedSsh.issueId !== issueId || !ref.success || ref.data.state !== "prepared"
    || !isDeepStrictEqual(prior.stoppedSsh.reference, ref.data)) return false;
  const { workspaceId, epoch, remoteCwd, leaseId } = ref.data;
  return db.transaction(async transaction => {
    const tx = transaction as unknown as Db;
    // Only a claim whose lock session has ended. A live owner keeps its save.
    if (!await tryLockNativeWorkspaceFinalization(tx, { companyId, runId })) return false;
    // The save's own lock order: task, coordinator, run.
    const [task] = await tx.select({ id: issues.id }).from(issues).where(and(eq(issues.companyId, companyId),
      eq(issues.id, issueId), eq(issues.executionWorkspaceId, workspaceId))).for("update");
    const [coordinator] = await tx.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
      eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.issueId, issueId))).for("update");
    const [run] = await tx.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
      eq(heartbeatRuns.id, runId))).for("update");
    if (!task || !coordinator || coordinator.resultId || coordinator.leaseOwner || !run || run.status !== "cancelled"
      || run.runtimeMode !== "native" || run.nativeIssueId !== issueId || run.resultJson?.cancelledByActorType !== "user"
      || !hasAcknowledgedNativeRunStopRequest(run)
      || !isDeepStrictEqual(run.runnerProfileJson?.nativeWorkspaceFinalizationOwner, prior)
      || !isDeepStrictEqual(run.runnerProfileJson?.remoteWorkspace, selected.runnerProfileJson?.remoteWorkspace)) return false;
    const [lease] = await tx.select().from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
      eq(environmentLeases.id, leaseId), eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.provider, "ssh")));
    if (!lease || !await preparedRemoteWorkspaceSource(tx, lease)) return false;
    await recordRepair(tx, { run, lease, issueId, workspaceId, epoch, remoteCwd }, "interrupted");
    // The stale claim can no longer pass its own publication or cleanup check.
    await tx.update(heartbeatRuns).set({
      runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'nativeWorkspaceFinalizationOwner'`,
    }).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId),
      sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceFinalizationOwner,token}' = ${prior.token}`));
    return true;
  });
}

/** A run Stop has no accepted result to drive the ordinary export. An SSH
 * lease is only a binding, not a sandbox with a stop-and-retain receipt. */
export async function settleStoppedSshWorkspace(db: Db, selected: Pick<Run, "companyId" | "id" | "runnerProfileJson">,
  liveHeartbeat: boolean) {
  const { companyId, id: runId } = selected;
  const ref = remoteWorkspaceRunReferenceSchema.safeParse(selected.runnerProfileJson?.remoteWorkspace);
  if (!ref.success || ref.data.state !== "prepared" || selected.runnerProfileJson?.nativeWorkspaceSync != null) return;
  const { leaseId, workspaceId, epoch, remoteCwd } = ref.data;
  const binding = and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.id, leaseId),
    eq(environmentLeases.heartbeatRunId, runId), eq(environmentLeases.provider, "ssh"));
  const [lease] = await db.select().from(environmentLeases).where(binding);
  if (!lease || lease.status !== "active") return;
  const runScope = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, runId));
  const [run] = await db.select().from(heartbeatRuns).where(runScope);
  if (!run || run.status !== "cancelled" || !run.nativeIssueId || run.resultJson?.cancelledByActorType !== "user"
    || !hasAcknowledgedNativeRunStopRequest(run)) return;
  const issueId = run.nativeIssueId;
  const source = { run, lease, issueId, workspaceId, epoch, remoteCwd };
  const saved = remoteWorkspaceRunReferenceSchema.safeParse(run.runnerProfileJson?.remoteWorkspace);
  if (saved.success && saved.data.state === "saved") return;
  if ((await db.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(repairWhere(source)).limit(1)).length) return;
  const [coordinator] = await db.select().from(nativeRunFinalizations).where(and(eq(nativeRunFinalizations.companyId, companyId),
    eq(nativeRunFinalizations.runId, runId), eq(nativeRunFinalizations.issueId, issueId)));
  if (coordinator?.resultId) return; // An accepted result has its own finalization and repair policy.
  if (coordinator?.leaseOwner) throw new NativeWorkspaceFinalizationBusyError();
  // A session checkpoint is not a sealed history receipt. Never infer a
  // non-Pi execution from an absent or stale driver field.
  const execution = run.runnerProfileJson?.nativeExecutionInput as { provider?: { kind?: string } } | undefined;
  const provider = execution?.provider?.kind;
  if (run.driverKind === "pi_rpc" || provider === "pi_rpc") return recordRepair(db, source, "history_unverified");
  const { nativeSessionId, runnerInstanceId, driverKind } = run;
  if (!coordinator || !driverKind || !provider || !nativeSessionId || !runnerInstanceId || !lease.environmentId || !isAcknowledgedNativeStop(run)) {
    return recordRepair(db, source, "stop_unverified");
  }
  if (await handOffInterruptedSshStop(db, run)) return;
  const result = await withNativeWorkspaceFinalizationOwnership({ db, companyId, runId, liveHeartbeat,
    stoppedSsh: { issueId, reference: ref.data } }, async ownership => {
    const service = environmentService(db);
    const environment = await service.getById(lease.environmentId!);
    const original = await service.getLeaseById(leaseId);
    if (environment?.driver !== "ssh" || original?.provider !== "ssh" || original.companyId !== companyId
      || original.heartbeatRunId !== runId || original.executionWorkspaceId !== workspaceId || original.status !== "active") {
      return recordRepair(db, source, "binding_changed");
    }
    const assertBinding = async (tx: Db) => {
      const [held] = await tx.select({ config: environments.config, metadata: environmentLeases.metadata,
        reference: sql<unknown>`${heartbeatRuns.runnerProfileJson}->'remoteWorkspace'` }).from(heartbeatRuns)
        .innerJoin(nativeRunFinalizations, and(eq(nativeRunFinalizations.runId, heartbeatRuns.id),
          eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId)))
        .innerJoin(environmentLeases, binding)
        .innerJoin(environments, eq(environments.id, environmentLeases.environmentId))
        .innerJoin(issues, and(eq(issues.id, issueId), eq(issues.companyId, companyId)))
        .where(and(runScope, eq(heartbeatRuns.status, "cancelled"), eq(heartbeatRuns.nativeIssueId, issueId),
          eq(heartbeatRuns.runnerInstanceId, runnerInstanceId), eq(heartbeatRuns.nativeSessionId, nativeSessionId),
          eq(heartbeatRuns.driverKind, driverKind), eq(heartbeatRuns.agentId, run.agentId),
          sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeExecutionInput,provider,kind}' = ${provider}`,
          eq(nativeRunFinalizations.controllerGeneration, coordinator.controllerGeneration),
          eq(nativeRunFinalizations.attempt, coordinator.attempt),
          eq(issues.executionWorkspaceId, workspaceId), eq(environmentLeases.executionWorkspaceId, workspaceId),
          eq(environmentLeases.status, "active"),
          eq(environments.id, environment.id), eq(environments.driver, "ssh"),
          sql`${heartbeatRuns.runnerProfileJson}#>>'{nativeWorkspaceFinalizationOwner,token}' = ${ownership.token}`,
          sql`${nativeRunFinalizations.resultId} is null and ${nativeRunFinalizations.leaseOwner} is null`,
          sql`${environmentLeases.releasedAt} is null and (${environmentLeases.expiresAt} is null or ${environmentLeases.expiresAt} > clock_timestamp())`))
        .for("update");
      if (!held || !isDeepStrictEqual(held.config, environment.config) || !isDeepStrictEqual(held.reference, ref.data)
        || (["host", "port", "username", "remoteWorkspacePath", "remoteCwd", "driver"] as const).some(key => held.metadata?.[key] !== lease.metadata?.[key])
        || !await preparedRemoteWorkspaceSource(tx, lease)
        || (await tx.select({ id: issueRecoveryActions.id }).from(issueRecoveryActions).where(repairWhere(source)).limit(1)).length) {
        throw new Error("ssh_workspace_binding_changed");
      }
    };
    try {
      const [workspace] = await db.select().from(executionWorkspaces).where(and(
        eq(executionWorkspaces.id, workspaceId), eq(executionWorkspaces.companyId, companyId)));
      if (!workspace || !await preparedRemoteWorkspaceSource(db, lease)) throw new Error("ssh_workspace_binding_changed");
      const target = await resolveEnvironmentExecutionTarget({ db, companyId, adapterType: "paperclip_runner", environment,
        leaseId, leaseMetadata: original.metadata, lease: original });
      if (target?.kind !== "remote" || target.transport !== "ssh" || target.remoteCwd !== remoteCwd
        || !target.sshLeaseBinding || target.sshLeaseBinding.providerLeaseId !== ref.data.providerLeaseId
        || (["host", "port", "username", "remoteWorkspacePath"] as const).some(k => target.sshLeaseBinding![k] !== target.spec[k])) {
        throw new Error("ssh_workspace_binding_changed");
      }
      const runner = createNativeSshCommandRunner({ spec: target.spec, defaultCwd: "/" });
      const stateDirectory = posix.join(remoteCwd, ".paperclip-runtime", "paperclip-runner", "sessions",
        createHash("sha256").update(nativeSessionId).digest("hex"), "runner");
      // The second check must see the same files as the first: nothing changed them around the capture.
      let firstFiles: string | undefined;
      const assertQuiet = async () => {
        const witness = await inspectSandboxSessionRunner({ runner, stateDirectory });
        if (!witness?.procfs || witness.unreadableProcesses !== 0 || !witness.markerPid || !witness.markerRunnerIdMatchesState
          || witness.state?.runnerInstanceId !== runnerInstanceId || witness.state.runId !== runId
          || witness.state.normalizedSessionId !== nativeSessionId || witness.state.lifecycle !== "suspended"
          || !witness.state.settled || witness.processes.some(p => p.carriesRunnerId)) throw new Error("ssh_runner_not_stopped");
        const inspect = () => runner.execute({ command: "node", args: ["-e", CHECK_DIRECTORY, remoteCwd], cwd: "/", timeoutMs: 60_000 });
        let check = await inspect();
        // Runner's detached stderr trimmer sleeps 15 s between checks of Runner. Before the capture,
        // wait a bounded time for such processes to end; after the upload, any process is a writer.
        for (const deadline = Date.now() + 20_000; firstFiles === undefined && !check.timedOut && check.exitCode === 1
          && Date.now() < deadline;) {
          await new Promise(resolve => setTimeout(resolve, 1_000));
          check = await inspect();
        }
        const quiet = /^quiet ([0-9a-f]{64})$/.exec(check.stdout);
        if (check.timedOut || check.exitCode !== 0 || !quiet || (firstFiles ??= quiet[1]) !== quiet[1]) throw new Error("ssh_writer_not_stopped");
      };
      await ownership.assertHeld();
      await assertQuiet();
      await saveRemoteWorkspace({ db, workspace, lease: original, runId, target, assertOwned: ownership.assertHeld,
        stoppedWriter: { assertQuiet, assertBinding } });
    } catch (error) {
      // Never copy command output, connection parameters or host errors into the task.
      const known: Record<string, string> = { ssh_runner_not_stopped: "ssh_runner_not_stopped",
        ssh_writer_not_stopped: "ssh_writer_not_stopped", ssh_workspace_binding_changed: "ssh_workspace_binding_changed",
        remote_workspace_stopped_save_unpublished: "earlier_save_unpublished" };
      const reason = error instanceof Error && Object.hasOwn(known, error.message) ? known[error.message]! : "capture_unverified";
      await recordRepair(db, source, reason);
    }
  });
  if (!result.acquired) throw new NativeWorkspaceFinalizationBusyError();
}
