import { createHash } from "node:crypto";
import { join, posix } from "node:path";
import { isDeepStrictEqual } from "node:util";
import { heartbeatRuns, nativeRunFinalizations, type Db } from "@paperclipai/db";
import { and, eq, gt, isNull, sql } from "drizzle-orm";
import { nativeSha256 } from "./canonical.js";
import { loadNativeRunnerCheckpoint } from "./native-runner-checkpoint.js";
import { piPackSlot, provePiPackCheckpoint, type PiPackDecision, type PiPackOwner } from "./pi-pack-readmission.js";
import { providerPackWorkspaceId, resolveRemoteProviderPackAuthority } from "./remote-provider-pack-authority.js";
import { type ProviderPackIdentity, verifyRemoteProviderPack } from "./remote-provider-pack-verification.js";
import {
  type executePaperclipNativeSession, idleReadyHarnessStateIsSettled, piPackState,
  readRemoteRunnerProviderState, readRemoteRunnerState, verifyNativeHarnessBackupStreamed, verifyRemoteProviderPackManifest,
} from "./native-session-executor.js";

type Execution = Parameters<typeof executePaperclipNativeSession>[0];
const held = (): never => { throw Error("pi_pack_readmission_held:restart_evidence"); };

/** A new controller can finish bookkeeping for its own interrupted attach.
 * Never issue the in-flight command again or authorize a turn on this run.
 * The remote observation is NOT a completed controller handover or suspension. */
export async function reconcilePiPackRestart(db: Db, execution: Execution["execution"], owner: PiPackOwner,
  target: Extract<Execution["runnerExecutionTarget"], { kind: "remote" }>, configured: string) {
  const binding = execution.binding;
  const { companyId, agentId, issueId, runId } = binding;
  const run = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.id, runId));
  const [row] = await db.select({ profile: heartbeatRuns.runnerProfileJson, session: heartbeatRuns.nativeSessionId,
    runner: heartbeatRuns.runnerInstanceId }).from(heartbeatRuns).where(run);
  const d = row?.profile?.nativePiPackReadmission as (PiPackDecision & { state: string }) | undefined;
  if (d === undefined || d.state === "verified") return;
  const { source, grant } = d;
  const runner = target.transport === "sandbox" && target.runner;
  if (!runner || d.state !== "pending" || d.schema !== "paperclip.pi-pack-successor.v1" || d.targetRun !== runId
      || source.runId === runId || source.normalizedSessionId !== row.session || source.runnerInstanceId !== row.runner
      || !source.runId || !source.runnerInstanceId || !source.environmentLeaseId || !source.normalizedSessionId
      || source.normalizedSessionId !== execution.session.normalizedSessionId || !Number.isSafeInteger(d.owner?.generation)
      || d.owner.generation < 1 || owner.generation <= d.owner.generation || !d.owner.leaseOwner || !d.owner.bootId
      || execution.provider.kind !== "pi_rpc" || !execution.provider.model) return held();
  const { root, stateDirectory } = piPackState(execution, target.remoteCwd);
  const backup = await verifyNativeHarnessBackupStreamed({ db, root, execution, runnerInstanceId: source.runnerInstanceId });
  if (!backup || backup.root !== join(root, "failover-backups/current") || !grant.threadId ||
      (backup.manifest.providerSessionIdentity as { providerSessionId?: string })?.providerSessionId !== grant.threadId) return held();
  const saved = { stateDirectory: root, binding: { companyId, agentId, remoteCwd: target.remoteCwd,
    workspaceId: providerPackWorkspaceId(binding.executionWorkspaceId, runId, source.environmentLeaseId),
    sessionId: source.normalizedSessionId, runnerInstanceId: source.runnerInstanceId,
    environmentLeaseId: source.environmentLeaseId, providerDigest: nativeSha256(execution.provider) },
    requireSaved: true, current: held, runnerArtifact: held };
  const receipt = resolveRemoteProviderPackAuthority<ProviderPackIdentity>({ ...saved, reattach: true });
  const remote = await readRemoteRunnerState({ runner, stateDirectory });
  const journal = await loadNativeRunnerCheckpoint(db, binding);
  let publish: (() => void) | undefined;
  if (remote.runId === source.runId) {
    // No handover. Only the original, still suspended save can decide this cut.
    if (journal || receipt.manifest.digest !== grant.previousDigest) return held();
    const checkpoint = await provePiPackCheckpoint({ savedRunner: join(backup.root, "runner"),
      remoteRunner: stateDirectory, runner, source, threadId: grant.threadId, model: execution.provider.model,
      cwd: target.remoteCwd, previousDigest: grant.previousDigest, settled: (r, p) => idleReadyHarnessStateIsSettled(r, p, "suspended") });
    if (typeof checkpoint === "string" || checkpoint.previousCommand !== grant.previousCommand ||
        checkpoint.bytes !== d.bytes || checkpoint.sha256 !== d.sha256) return held();
  } else {
    // Match the *issued* grant to the Runner's durable receipt, never merely
    // to today's configured path. No terminal, provider or turn work follows it.
    if (!journal || journal.workCommandIds.length !== 1 || journal.predecessor !== null ||
        journal.recoveryEvidence.normalizedSessionId !== source.normalizedSessionId ||
        journal.recoveryEvidence.runnerInstanceId !== source.runnerInstanceId || remote.compactedThroughControllerSeq !== 0 ||
        remote.lifecycle !== "ready" || remote.runId !== runId ||
        remote.normalizedSessionId !== source.normalizedSessionId || remote.runnerInstanceId !== source.runnerInstanceId ||
        remote.environmentLeaseId !== source.environmentLeaseId || remote.turnId !== `turn-${runId}` || remote.itemId !== `item-${runId}`) return held();
    const header = JSON.parse(journal.records.get("header") ?? "null")?.state;
    const commands = [...journal.records].filter(([part]) => part.startsWith("command:")).map(([, value]) => JSON.parse(value));
    const processed = remote.processedCommands as Record<string, Record<string, unknown>>;
    if (header?.identity?.runId !== runId || header.compactedThroughControllerSeq != null ||
        !commands.some(command => command.controllerSeq === 1) ||
        commands.length !== remote.lastControllerCommandSeq || Object.keys(processed).length !== commands.length) return held();
    for (const command of commands) {
      const result = processed[command.commandId];
      if (result?.commandType !== command.type || result.status !== "completed" || result.controllerSeq !== command.controllerSeq) return held();
      if (command.controllerSeq === 1) {
        if (command.type !== "run.attach" || command.commandId !== journal.workCommandIds[0] ||
            !isDeepStrictEqual(command.payload?.piPackReadmission, { ...grant, source, targetRun: runId })) return held();
      } else if (command.type !== "session.snapshot") return held();
    }
    if (!Number.isSafeInteger(d.bytes) || d.bytes <= 0 || !/^[0-9a-f]{64}$/.test(d.sha256)) return held();
    const session = createHash("sha256").update(source.normalizedSessionId).digest("hex");
    const history = posix.join(stateDirectory, "pi-sessions", session, "session.jsonl");
    const prefix = await runner.execute({ command: "sh", args: ["-ec",
      'test -f "$1" && test ! -L "$1" && head -c "$2" < "$1" | sha256sum', "pi-pack-prefix", history, String(d.bytes)],
      cwd: target.remoteCwd, bypassSession: true, timeoutMs: 30_000 });
    if (prefix.exitCode !== 0 || prefix.timedOut || prefix.stdout.trim() !== `${d.sha256}  -`) return held();
    const provider = await readRemoteRunnerProviderState({ runner, stateDirectory, execution });
    const slot = posix.join(target.remoteCwd, ".paperclip-runtime/paperclip-runner", piPackSlot(grant.digest));
    const manifest: ProviderPackIdentity = await verifyRemoteProviderPackManifest(configured);
    const launcher = manifest.payload.artifacts.piRpcCommand;
    if (manifest.digest !== grant.digest || launcher?.path !== "dist/cli/pi-rpc-command.sh" ||
        launcher.sha256 !== grant.launcherSha256 || provider.threadId !== grant.threadId ||
        provider.providerSessionId !== grant.threadId || (provider.config as { command?: string })?.command !== posix.join(slot, launcher.path)) return held();
    await verifyRemoteProviderPack({ runner, cwd: target.remoteCwd, packRoot: slot, manifest, provider: { kind: "pi_rpc" }, requireExactIdentity: true });
    if (receipt.manifest.digest === grant.previousDigest) {
      const prior = resolveRemoteProviderPackAuthority<typeof manifest>({ ...saved, reattach: false, retainProviderPack: true,
        runnerArtifact: () => receipt.runnerArtifact });
      if (prior.manifest.digest !== grant.previousDigest) return held();
      publish = prior.piSuccessor(manifest).verified;
    } else if (!receipt.piDigestSlot || receipt.manifest.digest !== grant.digest) return held();
  }
  // Serialize only local publication and the decision. No sandbox I/O under a lock.
  await db.transaction(async tx => {
    await tx.execute(sql`select set_config('lock_timeout','1000ms',true)`);
    const [claim] = await tx.select({ run: nativeRunFinalizations.runId }).from(nativeRunFinalizations).where(and(
      eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.issueId, issueId), eq(nativeRunFinalizations.runId, runId),
      eq(nativeRunFinalizations.controllerBootId, owner.bootId), eq(nativeRunFinalizations.controllerGeneration, owner.generation),
      eq(nativeRunFinalizations.attempt, owner.attempt), eq(nativeRunFinalizations.leaseOwner, owner.leaseOwner),
      eq(nativeRunFinalizations.phase, "observed"), isNull(nativeRunFinalizations.resultId),
      gt(nativeRunFinalizations.leaseExpiresAt, sql`clock_timestamp()`))).for("update", { noWait: true });
    if (!claim) return held();
    const [written] = await tx.update(heartbeatRuns).set({ updatedAt: new Date(),
      runnerProfileJson: sql`jsonb_set(${heartbeatRuns.runnerProfileJson}, '{nativePiPackReadmission,state}', '"interrupted"')` })
      .where(and(run, eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.nativeSessionId, source.normalizedSessionId),
        eq(heartbeatRuns.runnerInstanceId, source.runnerInstanceId),
        sql`${heartbeatRuns.runnerProfileJson}->'nativePiPackReadmission' = ${JSON.stringify(d)}::jsonb`,
        sql`not (coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) ? 'firstTurnDispatchCommitted')`)).returning({ id: heartbeatRuns.id });
    if (!written) return held();
    publish?.();
  });
  throw Error("pi_pack_readmission_held:interrupted");
}
