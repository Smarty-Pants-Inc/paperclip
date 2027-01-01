// Fork: a deleted conversation also lies in the agent's own computer (whole-conversations.fork.ts). Only its own folder goes there. The work folder stays:
// with local storage that computer can hold the only whole copy of the work, so no computer is ever thrown away for a deletion.
// A stopped computer is woken for this one job and stopped again, as for saving its files. No run is named, so nothing of a run is laid into it; the
// provider's add-on wakes it without its owner's logins.
import { createHash, randomUUID } from "node:crypto";
import { and, desc, eq, inArray, isNotNull, sql } from "drizzle-orm";
import { environmentLeases, environments, type Db } from "@paperclipai/db";
import type { Environment, EnvironmentLease } from "@paperclipai/shared";
import type { EnvironmentRuntimeService } from "../environment-runtime.js";
import { hasRemoteTerminationReceipt } from "../remote-execution-termination.js";
import { confirmSandboxRecoveryRestart, prepareStoppedSandboxForRecovery, restoreSandboxStopAfterFailedRestart, settleStopOnlyCleanup } from "../sandbox-stop-and-retain.js";

export type AgentComputers = Pick<EnvironmentRuntimeService, "resumeRunLease" | "execute" | "retryPendingSandboxTeardown" | "inspectRunLeaseAllocation">;
const HELD_FOR = 15 * 60_000;

// Names are hashes that this server made. A link in the place of a folder is refused, not followed. "gone" is said after looking again.
const remove = String.raw`
const fs = require('node:fs'), path = require('node:path'), os = require('node:os');
const [cwd, ...names] = process.argv.slice(1);
// The agent's skills lie there in folders that refuse a change. Only real folders are opened, a link is never followed.
const open = dir => {
  if (!fs.lstatSync(dir,{throwIfNoEntry:false})?.isDirectory()) return;
  fs.chmodSync(dir,0o700);
  for (const name of fs.readdirSync(dir)) open(path.join(dir,name));
};
const real = dir => { try { return fs.realpathSync(dir) === dir && fs.lstatSync(dir).isDirectory() } catch (e) { if (e.code === 'ENOENT') return false; throw e } };
for (const base of [path.join(cwd,'.paperclip-runtime','paperclip-runner','sessions'), path.join(os.homedir(),'.paperclip-pi-spool')]) {
  if (!real(base)) { if (fs.lstatSync(base,{throwIfNoEntry:false})) throw Error('not a folder of ours'); continue }
  for (const name of names) {
    if (!/^[a-f0-9]{64}$/.test(name)) throw Error('name');
    const dir = path.join(base,name);
    open(dir);
    fs.rmSync(dir,{recursive:true,force:true});
    if (fs.lstatSync(dir,{throwIfNoEntry:false})) throw Error('still there');
  }
}
process.stdout.write('gone');`;

/** Throws while a computer is in use or can't be reached: the deletion stays open until each one has said that the folders are gone. */
export async function clearAgentComputers(db: Db, computers: AgentComputers | undefined, companyId: string, runIds: string[], sessions: string[], signal: AbortSignal): Promise<void> {
  const used = await db.selectDistinct({ id: environmentLeases.providerLeaseId }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    inArray(environmentLeases.heartbeatRunId, runIds), isNotNull(environmentLeases.providerLeaseId), sql`${environmentLeases.metadata}->>'sandboxProviderPlugin' = 'true'`));
  const names = sessions.map(session => createHash("sha256").update(session).digest("hex"));
  for (const { id } of used) {
    signal.throwIfAborted();
    if (!computers) throw new Error("agent_computer_unreachable");
    const rows = await db.select({ lease: environmentLeases, environment: environments }).from(environmentLeases).innerJoin(environments, eq(environments.id, environmentLeases.environmentId))
      .where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.providerLeaseId, id!))).orderBy(desc(environmentLeases.createdAt));
    const stopped = rows[0]!, environment = stopped.environment as unknown as Environment;
    const termination = stopped.lease.metadata?.remoteExecutionTermination as { state?: string } | undefined;
    if (hasRemoteTerminationReceipt(stopped.lease) && termination?.state === "destroyed") continue;
    if ((await computers.inspectRunLeaseAllocation({ environment, lease: stopped.lease as EnvironmentLease }).catch(() => undefined))?.state === "destroyed") continue;
    const cwd = stopped.lease.metadata?.remoteCwd;
    if (typeof cwd !== "string" || !cwd.startsWith("/")) throw new Error("agent_computer_folder_unknown");
    const attemptId = randomUUID();
    const claimed = await db.transaction(async tx => {
      const [fresh] = await tx.select().from(environmentLeases).where(eq(environmentLeases.id, stopped.lease.id)).for("update");
      const [other] = await tx.select({ id: environmentLeases.id }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId), eq(environmentLeases.providerLeaseId, id!),
        eq(environmentLeases.status, "active"))).limit(1);
      const pending = fresh && !other ? await prepareStoppedSandboxForRecovery(tx as unknown as Db, fresh) : null;
      if (!pending) return null;
      const [held] = await tx.update(environmentLeases).set({ metadata: sql`(${environmentLeases.metadata} - 'pendingCleanupController') || ${JSON.stringify({
        pendingCleanupAttemptId: attemptId, pendingCleanupInFlight: true, pendingCleanupLeaseExpiresAtMs: Date.now() + HELD_FOR })}::jsonb` })
        .where(eq(environmentLeases.id, fresh!.id)).returning();
      return held ?? null;
    });
    if (!claimed) throw new Error("agent_computer_in_use");
    let lease = claimed, woken = false;
    try {
      const opened = await computers.resumeRunLease({ environment, lease: lease as EnvironmentLease, requestedCwd: cwd });
      const confirmed = await confirmSandboxRecoveryRestart(db, lease, { attemptId });
      if (!confirmed || opened?.providerLeaseId !== id) throw new Error("agent_computer_not_woken");
      lease = confirmed; woken = true;
      const said = await computers.execute({ environment, lease: lease as EnvironmentLease, command: "node", args: ["-e", remove, cwd, ...names], cwd, bypassSession: true, timeoutMs: 60_000 });
      if (said.timedOut || said.exitCode !== 0 || said.stdout.trim() !== "gone") throw new Error("agent_computer_still_has_it");
    } finally {
      const settled = await computers.retryPendingSandboxTeardown({ environment, lease: lease as EnvironmentLease }).then(receipt => settleStopOnlyCleanup(db, lease, { attemptId, receipt }), () => null);
      if (!settled || !hasRemoteTerminationReceipt(settled)) await (woken ? Promise.resolve(null) : restoreSandboxStopAfterFailedRestart(db, lease, { attemptId }))
        .then(restored => restored ?? settleStopOnlyCleanup(db, lease, { attemptId })).catch(() => null); // The sweep stops it.
    }
  }
}
