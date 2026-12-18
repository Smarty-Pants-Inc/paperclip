// test-budget:allow-standalone-db: two real writers and a database fault at the wake following the late result write
import { randomUUID } from "node:crypto";
import { eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, agentWakeupRequests, companies, completionContracts, createDb, heartbeatRuns, issueComments, issues,
  nativeRunFinalizations, nativeRunResults, startEmbeddedPostgresTestDatabase, type Db } from "@paperclipai/db";
import { createAgentIdentityRedactor } from "../agent-identity-redaction.js";
import { PaperclipRunnerToolAuthority } from "../native-runtime/paperclip-runner-tool-authority.js";
import { finalizeNativeRun, recoverCommittedNativeChatResponse } from "../native-runtime/native-run-finalizer.js";
import { nativeSha256 } from "../native-runtime/canonical.js";
import { createHeartbeatRunCompletion, type CompleteHeartbeatRunInput, type HeartbeatRunCompletionDependencies } from "./run-completion.js";
import { createHeartbeatLifecycle, type HeartbeatLifecycleDependencies } from "./run-lifecycle.js";
import { createHeartbeatRunOutput } from "./run-output.js";
import { getRunLogStore } from "../run-log-store.js";
import { instanceSettingsService } from "../instance-settings.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";
import { createHeartbeatRunState, getAdapterSessionCodec } from "./run-state.js";

describe("a peer publishes before the owner's late result write", () => {
  let pg: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, owner: Db, peer: Db;
  beforeAll(async () => {
    pg = await startEmbeddedPostgresTestDatabase("late-presentation-");
    owner = createDb(pg.connectionString);
    peer = createDb(pg.connectionString);
    // Stop after the late metadata commits but before live presentation could conceal a lost receipt.
    await owner.execute(sql`create function stop_at_wake() returns trigger language plpgsql as $$
      begin raise exception 'owner stopped at wake' using errcode = 'P0711'; end $$`);
    await owner.execute(sql`create trigger stop_at_wake before update of status on agent_wakeup_requests
      for each row when (new.status = 'completed') execute function stop_at_wake()`);
  }, 90_000);
  afterAll(async () => { await pg?.cleanup(); });

  async function monitor(unresolved: boolean) {
    const companyId = randomUUID(), issueId = randomUUID(), agentId = randomUUID(), runId = randomUUID();
    const contractId = randomUUID(), resultId = randomUUID(), wakeId = randomUUID();
    const scope = { companyId, issueId, runId };
    await owner.insert(companies).values({ id: companyId, name: "Monitor", issuePrefix: `M${companyId.slice(0, 7)}` });
    const [agent] = await owner.insert(agents).values({ id: agentId, companyId, name: "Owner", adapterType: "paperclip_runner", status: "active" }).returning();
    const [issue] = await owner.insert(issues).values({ id: issueId, companyId, title: "Bookmark", status: "in_progress", assigneeAgentId: agentId }).returning();
    await owner.insert(agentWakeupRequests).values({ id: wakeId, agentId, companyId, source: "issue", status: "claimed", payload: { issueId } });
    await owner.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", wakeupRequestId: wakeId, contextSnapshot: { issueId } });
    await owner.update(issues).set({ executionRunId: runId, checkoutRunId: runId }).where(eq(issues.id, issueId));
    await new PaperclipRunnerToolAuthority(owner, { ...scope, agentId }).execute({ tool: "set_task_monitor", callId: randomUUID(),
      arguments: { idempotencyKey: "schedule", monitor: { nextCheckAt: new Date(Date.now() + 480_000).toISOString(), notes: "Check again." } } });
    await owner.insert(completionContracts).values({ id: contractId, companyId, issueId, revision: 1,
      schemaVersion: "paperclip.completion-contract.v1", policyVersion: "test", risk: "standard", completionAuthority: "server_arbiter",
      incompleteCriteriaPolicy: "preserve_non_terminal", contractJson: { revision: "test", criteria: [] }, canonicalSha256: randomUUID(),
      createdByActorType: "system", createdByActorId: "test" });
    const result = { schema: "paperclip.run_result.v1", reportedWorkDisposition: "yielded", summary: "I saved the next check.",
      completionClaim: { contractRevision: "test", objectiveSatisfied: false, criteria: [], remainingWork: [{ description: "Check again", blocksCompletion: true }] },
      continuation: { kind: "monitor", summary: "Wait for the check", idempotencyKey: "wait" },
      evidence: [], verification: [], attentionRequests: [], artifacts: [] };
    const terminal = { schema: "paperclip.prp.terminal.v1", runTerminalState: "succeeded", turnTerminalState: "completed", reportedWorkDisposition: "yielded" };
    const canonicalSha256 = `sha256:${nativeSha256({ result, terminal, turnId: null })}`;
    const serverFingerprint = `sha256:${nativeSha256({ runId, completionContractSha256: null, canonicalSha256 })}`;
    const finishedAt = new Date();
    await owner.update(heartbeatRuns).set({ status: "succeeded", finishedAt, completionContractId: contractId }).where(eq(heartbeatRuns.id, runId));
    await owner.insert(nativeRunResults).values({ id: resultId, ...scope, completionContractId: contractId,
      serverFingerprint, canonicalSha256, schemaStatus: "accepted", resultJson: { result, terminal } });
    await owner.insert(nativeRunFinalizations).values({ ...scope, phase: "observed", resultId });
    await finalizeNativeRun({ db: owner, runId, workspaceFinalizeStatus: "succeeded" });
    if (unresolved) await owner.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb)
      || '{"presentationDecision":{"commentAction":"create"}}'::jsonb` }).where(eq(heartbeatRuns.id, runId));
    const [run] = await owner.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    // All ports exercised before the database fault use the actual services.
    const state = createHeartbeatRunState(owner);
    const lifecycle = createHeartbeatLifecycle(owner, { budgetHooks: {} } as HeartbeatLifecycleDependencies);
    const getCurrentUserRedactionOptions = async () => ({ enabled: (await instanceSettingsService(owner).getGeneral()).censorUsernameInLogs });
    const deps: Partial<HeartbeatRunCompletionDependencies> = { ...state, ...lifecycle, budgetHooks: {}, getCurrentUserRedactionOptions,
      processRunCancellationSettlements: new Map(), failedProcessRunCancellations: new Map(), runLogStore: getRunLogStore() };
    const completion = createHeartbeatRunCompletion(owner, deps as HeartbeatRunCompletionDependencies);
    const output = createHeartbeatRunOutput(owner, { run, runId, issueId, identityRedactor: createAgentIdentityRedactor(),
      runLogStore: getRunLogStore(), secretKeys: new Set(), appendRunEvent: lifecycle.appendRunEvent, getCurrentUserRedactionOptions });
    const sessionConfigMetadata = await buildEffectiveRunSessionConfigMetadata({ adapterType: agent.adapterType,
      effectiveAdapterConfig: {}, agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: null, environment: null,
      environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [] });
    const complete = () => completion.completeRun({ run, agent, issueId, issueRef: issue, signal: new AbortController().signal, output,
      session: { runtimeForAdapter: { sessionId: null, sessionDisplayId: null }, previousSessionParams: null, taskKey: null, configuredModel: null, sessionConfigMetadata },
      sessionCodec: getAdapterSessionCodec(agent.adapterType), taskSessionForRun: null, sessionCompaction: { rotate: false, reason: null },
      configFreshnessResultMetadata: {}, issueContext: null, providerTraceCapture: false,
      onProviderTraceFinalized: () => expect.unreachable("No provider trace in this run"),
      onLog: async () => expect.unreachable("No live log in this run"),
      currentUserRedactionOptions: { enabled: false }, runLedgerScope: { issueId }, readFailureReportSecrets: () => [],
      adapterResult: { exitCode: 0, signal: null, timedOut: false, resultJson: { nativeResult: result, lateMetadata: "arrived" },
        nativeFinalization: { schema: "paperclip.native-finalization.v1", runtimeMode: "native", ...scope, result, terminal,
          turnId: null, sourceInstanceId: "owner", normalizedSessionId: randomUUID(), providerSessionId: randomUUID(),
          driverKind: "test", driverVersion: "1", nativeEventCount: 1, highestContiguousSourceSeq: 1, workspaceFinalizeStatus: "succeeded" } },
    } as CompleteHeartbeatRunInput);
    return { scope, complete, finishedAt };
  }

  it.each(["before read", "during write", "over a pending decision"])("retains a reply committed %s and prevents another presentation", async order => {
    const f = await monitor(order === "over a pending decision");
    let completion: Promise<void> | undefined;
    const [first] = await peer.transaction(async tx => {
      expect(await recoverCommittedNativeChatResponse(tx as unknown as Db, f.scope)).toBe(true);
      const published = await tx.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.scope.runId));
      if (order !== "before read") {
        // Let the owner read the old version, then release the presenter only when the late UPDATE waits on it.
        const [gate] = await tx.execute<{ pid: number }>(sql`select pg_backend_pid() as pid`);
        completion = f.complete();
        await expect.poll(async () => (await peer.execute(sql`select 1 from pg_stat_activity
          where ${gate!.pid}::int = any(pg_blocking_pids(pid)) and query like 'update "heartbeat_runs"%'
            and query like '%cost_accounting_pending%'`)).length).toBe(1);
      }
      return published;
    });
    await expect(completion ?? f.complete()).rejects.toMatchObject({ cause: { code: "P0711" } });
    const [stored] = await peer.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, f.scope.runId));
    expect(stored).toMatchObject({ status: "succeeded", finishedAt: f.finishedAt, resultJson: { lateMetadata: "arrived" } });
    expect.soft(stored.resultJson?.presentationDecision).toEqual(first.resultJson?.presentationDecision);
    expect.soft(await recoverCommittedNativeChatResponse(peer, f.scope)).toBe(false);
    const comments = await peer.select().from(issueComments).where(eq(issueComments.createdByRunId, f.scope.runId));
    expect(comments).toHaveLength(1);
    expect(first.resultJson?.presentationDecision).toMatchObject({ commentId: comments[0].id });
  });
});
