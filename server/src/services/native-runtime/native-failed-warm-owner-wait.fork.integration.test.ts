// Fork-only: a run of a warm session that meets its predecessor's controller on another controller waits while that
// controller still holds the session warm, and goes once that controller says it does not: it closed the session,
// or it ended the predecessor without keeping one (a failed turn, or a finished turn whose session was not kept).
// The waiting run must not wait out the idle bound on the controller's liveness alone.
// The harness is the one of warm-close-admission: the real Runner, the deterministic provider, the real executor and
// the real owner wait. The owner's Runner path is the real runnerd binary, so the cases run only where it is built.
import { randomUUID } from "node:crypto";
import { mkdir, writeFile } from "node:fs/promises";
import { join } from "node:path";
import { and, eq, sql } from "drizzle-orm";
import { expect, it } from "vitest";
import { completionContracts, environments, heartbeatRuns, issues, nativeRunFinalizations, type Db } from "@paperclipai/db";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import { createNativeSessionBackend, createRunnerdCodexTransport } from "../../vendor/paperclip-runner/index.js";
import { describeEmbeddedPostgres, fakeCodexAppServer, nativeRestartFixture, realProcessIt } from "../../__tests__/helpers/native-restart.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { closeIdleWarmNativeSessionsForRestart, executePaperclipNativeSession, idleWarmNativeSessionOwners,
  readNativeSessionIdleWork } from "./native-session-executor.js";
import { deferNativeControllerRecovery, NativeControllerRecoveryWaitingError } from "./native-controller-recovery.js";
import { waitForLiveWarmSessionOwner } from "./remote-warm-session-recovery.js";

const IDLE_TIMEOUT_MS = 60_000;

describeEmbeddedPostgres("a run waiting on its predecessor's warm owner after the predecessor failed", () => {
  const fixture = nativeRestartFixture();
  // The native CI lane promises the binaries. Missing binaries there are a failure, not a skip.
  const runCase = process.env.PAPERCLIP_CI_NATIVE_RUNNER_LANE === "1" ? it : realProcessIt;

  /** Run one warm turn on the real Runner. A failed turn is a result accepted, then refused after acceptance because
   * the run's wake changed (the post-result failure road of warm-close-admission's "failed turn"). */
  async function runWarmTurn(label: string, turn: "succeeds" | "fails" | "succeeds without keeping the session") {
    const first = await fixture.seedRun(`${label}-${randomUUID().slice(0, 8)}`);
    const { db, issueId, runId, native } = first;
    const { companyId, agentId, runtimeRoot } = fixture.current;
    const root = join(runtimeRoot, runId), proxy = join(root, "pi-proxy"), report = join(root, "result.json");
    await mkdir(root);
    await writeFile(proxy, `#!/bin/sh\nexec '${fakeCodexAppServer}' --state-file '${root}/state.json' --durable-turn-ids --terminal-result-file '${report}'\n`, { mode: 0o700 });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const execution: NativeExecutionInputV1 = {
      schema: "paperclip.native-execution-input.v1",
      binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
      provider: { kind: "pi_rpc", model: "example/model" },
      task: { identifier: issueId, title: "Warm owner wait", description: null, prompt: "Finish the task.", workMode: "standard" },
      workspace: { cwd: root, repoUrl: null, repoRef: null, branchName: null },
      session: { normalizedSessionId: native.normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1,
        lifecyclePolicy: { mode: "warm", idleTimeoutMs: IDLE_TIMEOUT_MS } },
      completionContract: { id: contract!.id, sha256: contract!.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...contract!.contractJson, revision: String(contract!.revision) } } as NativeExecutionInputV1["completionContract"],
      interactionResponses: [], credentialBindings: [],
    };
    await writeFile(report, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "Completed.",
      completionClaim: { contractRevision: execution.completionContract.contract.revision, objectiveSatisfied: true,
        criteria: execution.completionContract.contract.criteria.map(c => ({ criterionId: c.id, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
      evidence: [], verification: [], artifacts: [], attentionRequests: [] }));
    await db.update(heartbeatRuns).set({ runnerProfileJson: { ...first.preparedProfile, nativeExecutionInput: execution } })
      .where(eq(heartbeatRuns.id, runId));
    const trigger = `owner_wait_wake_${runId.replaceAll("-", "")}`;
    if (turn === "fails") await db.execute(sql.raw(`create or replace function ${trigger}() returns trigger language plpgsql as $$
      begin update heartbeat_runs set context_snapshot = context_snapshot || jsonb_build_object('paperclipWake',
        jsonb_build_object('externalChatProvider','slack','fallbackFetchNeeded',true,'checkedOutByHarness',true,
        'commentIds',jsonb_build_array(new.id),'latestCommentId',new.id,'commentWindow',jsonb_build_object('requestedCount',1)))
        where id=new.run_id; return new; end $$;
      create or replace trigger ${trigger} after insert on native_run_results for each row
      when (new.run_id = '${runId}'::uuid) execute function ${trigger}()`));
    const runner = createRunnerdCodexTransport({ ...fixture.transportOptions(first, join(root, "session")),
      provider: "pi_rpc", piProxyPath: proxy, piRpcModel: "example/model", lifecyclePolicy: execution.session.lifecyclePolicy });
    const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId, codexTransportFactory: () => runner.transport });
    const environmentId = randomUUID(), providerLeaseId = randomUUID();
    await db.insert(environments).values({ id: environmentId, name: environmentId, driver: "sandbox" });
    let outcome: string;
    try {
      outcome = await executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        postResultWarmReleaseTimeoutMs: 30_000,
        runnerExecutionTarget: { kind: "remote", transport: "sandbox", environmentId, remoteCwd: root,
          sandboxLeaseAcquisition: { outcome: "created", providerLeaseId } },
        // Registered instruction edits need a stopped-provider collection, so the finished turn's session is closed at
        // its release instead of kept warm.
        ...(turn === "succeeds without keeping the session"
          ? { instructionWorkingCopy: { hasChanges: async () => true, collectStopped: async () => {} } } : {}),
      }).then(() => "succeeded", (error: Error) => error.message);
    } finally {
      if (turn === "fails") await db.execute(sql.raw(`drop trigger if exists ${trigger} on native_run_results; drop function if exists ${trigger}()`));
    }
    // What heartbeat writes when it ends the run: the run is over; the controller row is the executor's own.
    await db.update(heartbeatRuns).set({ status: turn === "fails" ? "failed" : "succeeded", finishedAt: new Date() })
      .where(eq(heartbeatRuns.id, runId));
    return { db, companyId, agentId, issueId, runId, execution, runner, outcome };
  }

  /** A later run of the session waits on the predecessor's controller through the real wait, which asks that
   * controller to hand the session over (a database work hint naming it and the predecessor run). Returns the first
   * close record the predecessor's row carries within the bound, or null. */
  async function askAsWaitingRun(input: { db: Db; companyId: string; agentId: string; issueId: string; runId: string;
    execution: NativeExecutionInputV1 }) {
    const { db, companyId, agentId, issueId } = input;
    const id = randomUUID();
    await db.insert(heartbeatRuns).values({ id, companyId, agentId, issueId, nativeIssueId: issueId, runtimeMode: "native",
      status: "running", invocationSource: "assignment", nativeSessionId: input.execution.session.normalizedSessionId,
      runnerProfileJson: { nativeExecutionInput: { ...input.execution, binding: { ...input.execution.binding, runId: id } } } });
    await db.update(issues).set({ executionRunId: id }).where(and(eq(issues.companyId, companyId), eq(issues.id, issueId)));
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId: id, phase: "observed" });
    await deferNativeControllerRecovery(db, { companyId, agentId, issueId, runId: id, retryAt: new Date(Date.now() + 5_000),
      waitingForOwner: { runId: input.runId, controllerBootId: currentControllerBootId() } });
    const deadline = Date.now() + 10_000;
    for (;;) {
      const [row] = await db.select({ detail: nativeRunFinalizations.failureDetail }).from(nativeRunFinalizations)
        .where(eq(nativeRunFinalizations.runId, input.runId));
      const closed = (row?.detail as Record<string, unknown> | null)?.warmSessionClosed;
      if (closed || Date.now() > deadline) return (closed ?? null) as Record<string, unknown> | null;
      await new Promise(resolve => setTimeout(resolve, 50));
    }
  }

  /** The waiting run's own first check, as the controller of a later run of the session makes it. In one test process
   * the owner is told apart by its boot id alone: the row (and its close record, when there is one) are renamed to a
   * boot id this process does not hold, keeping this live process's pid, start time and host, so the real wait reads
   * a live owner on another controller. */
  async function waitOnOwnerFromAnotherController(db: Db, companyId: string, runId: string, execution: NativeExecutionInputV1) {
    const foreign = randomUUID();
    await db.execute(sql`update native_run_finalizations set controller_boot_id = ${foreign},
      failure_detail = case when failure_detail ? 'warmSessionClosed'
        then jsonb_set(failure_detail, '{warmSessionClosed,controllerBootId}', to_jsonb(${foreign}::text)) else failure_detail end
      where company_id = ${companyId} and run_id = ${runId}`);
    const successor = { ...execution, binding: { ...execution.binding, runId: randomUUID() } };
    const [prior] = await db.select({ finishedAt: heartbeatRuns.finishedAt }).from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const at = async (now: Date) => waitForLiveWarmSessionOwner({ db, execution: successor, priorRunId: runId,
      checkpointedAt: async () => null, now }).then(() => null, (error: unknown) => error);
    return {
      finishedAt: prior!.finishedAt!,
      at,
      restore: () => db.update(nativeRunFinalizations).set({ controllerBootId: currentControllerBootId() })
        .where(and(eq(nativeRunFinalizations.companyId, companyId), eq(nativeRunFinalizations.runId, runId))),
    };
  }

  const describeWait = (wait: unknown) => wait instanceof NativeControllerRecoveryWaitingError
    ? { waiting: true, retryAt: wait.retryAt.toISOString(), owner: wait.owner ?? null } : { waiting: false, error: wait ? String(wait) : null };

  for (const turn of ["fails", "succeeds without keeping the session"] as const) {
    runCase(`goes once the predecessor's live controller says it holds no warm session: the turn ${turn}`, async () => {
      const { db, companyId, agentId, issueId, runId, execution, runner, outcome } = await runWarmTurn(turn === "fails" ? "FAILED" : "NOTKEPT", turn);
      try {
        expect(outcome).toBe(turn === "fails" ? "native_session_lease_lost" : "succeeded");
        // The run's end closed the session: this controller holds nothing for it, and is still alive.
        await expect.poll(() => readNativeSessionIdleWork(), { timeout: 30_000 }).toBe("none");
        expect(idleWarmNativeSessionOwners().filter(owner => owner.runId === runId)).toEqual([]);
        const [row] = await db.select().from(nativeRunFinalizations).where(eq(nativeRunFinalizations.runId, runId));
        expect(row!.controllerBootId).toBe(currentControllerBootId());
        const recordedAtEnd = (row!.failureDetail as Record<string, unknown> | null)?.warmSessionClosed ?? null;
        const answer = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution });
        const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution);
        const first = describeWait(await view.at(new Date()));
        const nearIdleBound = describeWait(await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS - 1_000)));
        console.log(`OBSERVED ${turn}: ${JSON.stringify({ outcome, failureCode: row!.failureCode, recordedAtEnd,
          answerToTheWait: answer, waiterCheck: first, waiterCheckOneSecondBeforeIdleTimeout: nearIdleBound })}`);
        expect(answer).toMatchObject({ controllerBootId: currentControllerBootId(), notHeld: true });
        expect(first).toEqual({ waiting: false, error: null });
        expect(nearIdleBound).toEqual({ waiting: false, error: null });
        await view.restore();
      } finally {
        await closeIdleWarmNativeSessionsForRestart();
        await runner.transport.close();
      }
    }, 120_000);
  }

  runCase("keeps waiting while the predecessor's controller still holds the session warm", async () => {
    const { db, companyId, agentId, issueId, runId, execution, runner, outcome } = await runWarmTurn("HELD", "succeeds");
    try {
      expect(outcome).toBe("succeeded");
      expect(idleWarmNativeSessionOwners().filter(owner => owner.runId === runId)).toHaveLength(1);
      const view = await waitOnOwnerFromAnotherController(db, companyId, runId, execution);
      try {
        const now = new Date();
        const first = await view.at(now);
        const nearIdleBound = await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS - 1_000));
        const pastBound = await view.at(new Date(view.finishedAt.getTime() + IDLE_TIMEOUT_MS + 2 * 60_000 + 1_000));
        console.log(`OBSERVED held predecessor: ${JSON.stringify({ outcome, firstCheck: describeWait(first),
          checkOneSecondBeforeIdleTimeout: describeWait(nearIdleBound), checkPastBound: describeWait(pastBound) })}`);
        expect(first).toBeInstanceOf(NativeControllerRecoveryWaitingError);
        expect((first as NativeControllerRecoveryWaitingError).retryAt.getTime()).toBeLessThanOrEqual(now.getTime() + 5_000);
        expect((first as NativeControllerRecoveryWaitingError).owner).toMatchObject({ runId });
        expect(nearIdleBound).toBeInstanceOf(NativeControllerRecoveryWaitingError);
        expect(pastBound).toBeNull();
      } finally {
        await view.restore();
      }
      // Asked, the controller hands the held session over through its real close: the first record is that close,
      // never an answer that it holds nothing.
      const answer = await askAsWaitingRun({ db, companyId, agentId, issueId, runId, execution });
      console.log(`OBSERVED held predecessor, asked: ${JSON.stringify({ firstRecord: answer })}`);
      expect(answer).toMatchObject({ controllerBootId: currentControllerBootId() });
      expect(answer).not.toHaveProperty("notHeld");
    } finally {
      await closeIdleWarmNativeSessionsForRestart();
      await runner.transport.close();
    }
  }, 120_000);
});
