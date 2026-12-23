import type { AdapterExecutionTarget } from "@paperclipai/adapter-utils/execution-target";
import { and, desc, eq, ne } from "drizzle-orm";
import { environmentLeases, heartbeatRuns, type Db } from "@paperclipai/db";
import { inspectDurablePrpCheckpointHeader } from "../../vendor/paperclip-runner/index.js";
import { loadNativeRunnerCheckpoint, loadNativeRunnerCheckpointHeader } from "./native-runner-checkpoint.js";
import { remoteRunnerStateDirectory } from "./native-session-executor.js";
import { stateBeforeStoppedStart } from "./runner-authority-collision.fork.js";
import { personStoppedStart } from "./stopped-start.fork.js";
import { runBeforeStoppedStarts } from "./stopped-start-proof.fork.js";

/**
 * Fork: the run before this one is a start that a person's Stop ended, in this very sandbox. The conversation goes on only when it is on
 * record that this start did nothing, and the sandbox says so too: the Runner's state there is that start's own, settled, and the
 * conversation's lies put aside; or it is still the conversation's. Asked before the start chooses, so that a start that can't go on begins
 * a new conversation at once and doesn't fail first. Null: no such start, or the sandbox gave no answer, and the start itself asks again.
 */
export async function sandboxKeptConversation(db: Db, input: { companyId: string; agentId: string; issueId: string; runId: string; sessionId: string;
  createdAt: Date; target: AdapterExecutionTarget | null | undefined }): Promise<boolean | null> {
  const { target, sessionId, createdAt, ...binding } = input, { companyId, issueId, runId } = binding;
  if (target?.kind !== "remote" || target.transport !== "sandbox" || target.runnerTask || !target.runner || target.sandboxLeaseAcquisition?.outcome !== "resumed"
    || !target.sandboxLeaseAcquisition.providerLeaseId) return null;
  const [before] = await db.select({ id: heartbeatRuns.id, companyId: heartbeatRuns.companyId, nativeIssueId: heartbeatRuns.nativeIssueId, status: heartbeatRuns.status,
    resultJson: heartbeatRuns.resultJson, driverKind: heartbeatRuns.driverKind, sessionId: heartbeatRuns.nativeSessionId }).from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId),
    eq(heartbeatRuns.agentId, binding.agentId), eq(heartbeatRuns.nativeIssueId, issueId), ne(heartbeatRuns.id, runId)))
    .orderBy(desc(heartbeatRuns.createdAt), desc(heartbeatRuns.id)).limit(1);
  if (before?.status !== "cancelled") return null;
  const { run, stopped } = await runBeforeStoppedStarts(db, { companyId, agentId: binding.agentId, issueId, normalizedSessionId: sessionId,
    currentRunId: runId, beforeCreatedAt: createdAt });
  if (!run || !stopped[0]) {
    // Nothing says that this start did nothing. When its Runner was asked to open the conversation, nobody opens it from what is left there.
    if (before.driverKind !== "pi_rpc" || before.sessionId !== sessionId || !personStoppedStart(before)) return null;
    return (await loadNativeRunnerCheckpoint(db, { companyId, issueId, runId: before.id }))?.workCommandIds.length ? false : null;
  }
  const [lease] = await db.select({ metadata: environmentLeases.metadata }).from(environmentLeases).where(and(eq(environmentLeases.companyId, companyId),
    eq(environmentLeases.heartbeatRunId, stopped[0]), eq(environmentLeases.providerLeaseId, target.sandboxLeaseAcquisition.providerLeaseId)));
  const header = await loadNativeRunnerCheckpointHeader(db, { companyId, issueId, runId: run.id });
  const prior = header ? inspectDurablePrpCheckpointHeader(header) : null;
  if (typeof lease?.metadata?.remoteCwd !== "string" || !prior) return null;
  const stateDirectory = remoteRunnerStateDirectory(lease.metadata.remoteCwd, sessionId);
  const read = await target.runner.execute({ command: "node", args: ["-e", `
const fs = require('node:fs');
try { const stat = fs.lstatSync(process.argv[1]); process.stdout.write(stat.isFile() && stat.size <= 16777216 ? fs.readFileSync(process.argv[1]).toString('base64') : 'none'); }
catch (error) { if (error.code !== 'ENOENT') throw error; process.stdout.write('none'); }
`, `${stateDirectory}/runner-state.json`], bypassSession: true, timeoutMs: 10_000 }).catch(() => null);
  if (!read || read.exitCode !== 0 || read.timedOut) return null;
  let live: Record<string, unknown>;
  try { live = JSON.parse(Buffer.from(read.stdout, "base64").toString("utf8")) as Record<string, unknown>; } catch { return false; }
  if (live?.runId === prior.runId) return true;
  return await stateBeforeStoppedStart({ runner: target.runner, stateDirectory, prior, live: live ?? {},
    current: { db, execution: { binding, provider: { kind: "pi_rpc" }, session: { normalizedSessionId: sessionId } } } }) !== null;
}
