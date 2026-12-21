import { createHash } from "node:crypto";
import { posix } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { heartbeatRuns, type Db } from "@paperclipai/db";
import type { CommandManagedRuntimeRunner } from "@paperclipai/adapter-utils/command-managed-runtime";
import type { PersistedNativeSession } from "../../vendor/paperclip-runner/index.js";
import { appendHeartbeatRunEvent } from "../heartbeat-run-events.js";
import { NativeCheckpointResumeRefusedError } from "./native-checkpoint-resume-stop.js";

const uuid = /^[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}$/;
type Box = { providerLeaseId: string; stateDirectory: string; runner: Pick<CommandManagedRuntimeRunner, "execute"> };

/** Called only after normal recovery declined and replacement is already allowed. The saved
 * selection, not a display id or wake payload, names the exact source. No old lease is revived. */
export async function selectPiRestore(db: Db, box: Box, previous: PersistedNativeSession) {
  const { companyId, agentId, issueId, runId, sessionId: normalizedSessionId } = previous.identity;
  const sessionId = previous.sessionId;
  if (!uuid.test(sessionId) || sessionId !== previous.providerSessionId || !uuid.test(normalizedSessionId) ||
      previous.activeTurnId !== null || !Array.isArray(previous.pendingRuntimeRequests) || previous.pendingRuntimeRequests.length ||
      previous.awaitingProviderTurn || previous.goal || previous.semanticResult || previous.dispositionOnlyRecoveryConsumed ||
      (previous.cursor != null && previous.cursor !== "0") || previous.terminal || previous.terminalTurns?.length || previous.governedWait) return null;
  const bound = and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.agentId, agentId),
    eq(heartbeatRuns.nativeIssueId, issueId), eq(heartbeatRuns.nativeSessionId, normalizedSessionId),
    eq(heartbeatRuns.id, runId), eq(heartbeatRuns.status, "running"), eq(heartbeatRuns.driverKind, "pi_rpc"));
  const authority = sql`select predecessor_run_id, session_id from public.pi_history_selected_restore_binding(
    ${companyId}::uuid, ${runId}::uuid, ${box.providerLeaseId}::text)`;
  const intent = await db.transaction(async tx => {
    const [run] = await tx.select({ source: sql<string>`${heartbeatRuns.runnerProfileJson}->>'piResumeSourceRunId'` })
      .from(heartbeatRuns).where(bound).for("update");
    if (!run?.source || !uuid.test(run.source) || run.source === runId) return null;
    const request = { v: 1, sourceRunId: run.source, runId, normalizedSessionId, sessionId };
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} ||
      jsonb_build_object('piHistoryRestore', ${JSON.stringify(request)}::jsonb)` }).where(bound);
    const [row] = await tx.execute(authority);
    if (row?.predecessor_run_id === run.source && row.session_id === sessionId) return request;
    // An opted-in replacement with a selected checkpoint must not open a new conversation
    // when the writer's allocation or the current authority cannot be proved.
    const enabled = await tx.execute(sql`select 1 from environment_leases l
      join pi_history_restore_allowlist a on a.company_id = l.company_id and a.environment_id = l.environment_id
      where l.company_id = ${companyId} and l.heartbeat_run_id = ${runId} and l.provider = 'boat'
        and l.provider_lease_id = ${box.providerLeaseId} and a.agent_id = ${agentId}
        and not exists (select 1 from heartbeat_run_events e where e.company_id = l.company_id
          and e.run_id = l.heartbeat_run_id and e.event_type = 'native.pi_history_restored') limit 1`);
    if (enabled.length) throw new NativeCheckpointResumeRefusedError("pi_restore_authority_unverified",
      "Paperclip could not verify the saved conversation's previous Runner and current task. No new conversation was started.");
    await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'piHistoryRestore'` }).where(bound);
    return null;
  });
  if (!intent) return null;
  const directory = box.stateDirectory;
  const hash = createHash("sha256").update(normalizedSessionId).digest("hex");
  return {
    // The replacement archives the old runner directory first. Only write a new, private request;
    // the authenticated store still selects the source independently on both sides of the read.
    async stage() {
      const result = await box.runner.execute({ command: "sh", args: ["-c",
        'set -euC; umask 077; mkdir -p -- "$1"; test -d "$1" && test ! -L "$1" || exit 1; cat > "$1/$2"',
        "pi-restore-request", directory, `pi-restore-${runId}.json`], stdin: JSON.stringify(intent),
        bypassSession: true, timeoutMs: 10_000 });
      if (result.exitCode !== 0 || result.timedOut) throw new Error("pi_restore_request_unavailable");
    },
    async confirm(opened: PersistedNativeSession) {
      const restored = opened.sessionId === sessionId && opened.providerSessionId === sessionId;
      if ((opened.sessionId === sessionId) !== (opened.providerSessionId === sessionId) ||
          opened.identity.sessionId !== normalizedSessionId || opened.identity.runId !== runId ||
          opened.identity.companyId !== companyId || opened.identity.agentId !== agentId || opened.identity.issueId !== issueId) {
        throw new Error("pi_restore_open_mismatch");
      }
      let receipt: Record<string, unknown> | undefined;
      if (restored) {
        // Before the first turn the driver has not yet replaced the prior stamp with this run's own.
        const path = posix.join(directory, "pi-sessions", hash, "pi-history-settle.json");
        const result = await box.runner.execute({ command: "sh", args: ["-c",
          'test -f "$1" && test ! -L "$1" && head -c 8193 -- "$1"', "pi-restore-receipt", path],
          bypassSession: true, timeoutMs: 10_000 });
        let stamp;
        if (result.exitCode === 0 && !result.timedOut && Buffer.byteLength(result.stdout) <= 8192) {
          try { stamp = JSON.parse(result.stdout); } catch { /* No guest text in the error. */ }
        }
        if (stamp?.v !== 1 || stamp.runId !== intent.sourceRunId || stamp.sessionId !== sessionId ||
            (stamp.part !== undefined && (!Number.isSafeInteger(stamp.part) || stamp.part < 2 || stamp.part > 100_000)) ||
            !Number.isSafeInteger(stamp.end) || stamp.end <= 0 || typeof stamp.throughSha256 !== "string" ||
            !/^[a-f0-9]{64}$/.test(stamp.throughSha256) || !stamp.receiptVersionId || !stamp.leafId) {
          throw new Error("pi_restore_stamp_unverified");
        }
        receipt = { sourceRunId: intent.sourceRunId, part: stamp.part ?? 1, end: stamp.end, throughSha256: stamp.throughSha256 };
      }
      return db.transaction(async tx => {
        const [row] = await tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns).where(and(bound,
          sql`${heartbeatRuns.runnerProfileJson}->'piHistoryRestore' = ${JSON.stringify(intent)}::jsonb`)).for("update");
        if (!row || (restored && !(await tx.execute(authority)).length)) throw new Error("pi_restore_authority_changed");
        await tx.update(heartbeatRuns).set({ runnerProfileJson: sql`${heartbeatRuns.runnerProfileJson} - 'piHistoryRestore'` }).where(bound);
        if (receipt) await appendHeartbeatRunEvent(tx as unknown as Db, { companyId, runId, agentId,
          eventType: "native.pi_history_restored", stream: "system", level: "info",
          message: "The new Runner opened the stored Pi conversation.", payload: receipt });
        return restored;
      });
    },
  };
}
