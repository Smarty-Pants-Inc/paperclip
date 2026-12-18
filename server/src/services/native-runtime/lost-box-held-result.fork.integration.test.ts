import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { mkdtemp, readFile, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";
import { spawnSync } from "node:child_process";
import { and, eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import type { NativeExecutionInputV1 } from "@paperclipai/paperclip-runner";
import {
  completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunResults, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { createRunOutputSecretStore } from "../run-secret-redaction.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { createRunnerdBackend, executePaperclipNativeSession, nativeControllerMigrationDescriptor, scopedRunnerdStateRoot } from "./native-session-executor.js";
import { nativeToolContractFingerprintForTarget } from "./native-session-resume.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { LOST_BOX_CUSTODY_ENTRY, verifyLostBoxCustody } from "./lost-box-custody.js";
import { lostBoxSettleIncomplete, readLostBoxClaim } from "./lost-box-owner.js";
import { createLocalSandboxPiBox, localSandboxPiBoxUnavailable, LOCAL_BOX_RUNNERD } from "../../__tests__/helpers/local-sandbox-pi-box.js";

// The options every runnerd transport is built with (a pass-through spy: the real transport is still built), so the executor's call sites can be read.
const transportOptions = vi.hoisted(() => ({ built: [] as Array<Record<string, unknown>> }));
vi.mock("../../vendor/paperclip-runner/index.js", async importOriginal => {
  const original = await importOriginal<typeof import("../../vendor/paperclip-runner/index.js")>();
  return { ...original, createRunnerdCodexTransport: (options: Record<string, unknown>) => {
    transportOptions.built.push(options);
    return (original.createRunnerdCodexTransport as (options: Record<string, unknown>) => unknown)(options);
  } };
});

/**
 * A Pi turn cut with its box AFTER it had filed its result: B's real Runner and real Pi proxy (the fake app server) on a local box, B's controller journal and its run events
 * holding the one filed proposal, and the Pi session file holding the final reply the cut turn had written and never delivered. H is the continuation on a new lease of the
 * same box. ONE executePaperclipNativeSession(H) then keeps the original, proves the filed result, settles B's Runner (its own relaunch, settle only) which finishes the run on
 * that result, completes it under H without a turn, and suspends. Synthetic ids only.
 */
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");
// The reply holds a plain secret no pattern would catch: only the run's own values (outputSecrets) know it.
const SECRET = "plainsecret-9f3a-not-a-key-shape";
// A value registered on the CUT run only (a tool value: it travels by that run's id and the continuation's masks do not know it).
const SECRET_B = "tool-value-only-the-cut-run-knew-7c1e";
const REPLY = `The output is ready: the long command finished. The password I used was ${SECRET} and the tool returned ${SECRET_B}.`;


const runnerdBinary = LOCAL_BOX_RUNNERD;
const headRunnerTree = (() => {
  try { return spawnSync("git", ["rev-parse", "HEAD:packages/paperclip-runner/runner"], { cwd: dirname(fileURLToPath(import.meta.url)), encoding: "utf8" }).stdout.trim(); } catch { return ""; }
})();
const requireRunnerd = process.env.PAPERCLIP_REQUIRE_RUNNERD === "1";
const runnerdProblem = !existsSync(runnerdBinary) ? `runnerd binary missing at ${runnerdBinary}`
  : requireRunnerd && process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE !== headRunnerTree
    ? `runnerd built from runner tree ${process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE ?? "(not stated)"}, this head's is ${headRunnerTree || "(unreadable)"}` : null;
if (existsSync(runnerdBinary)) {
  process.stdout.write(`RUNNERD_UNDER_TEST sha256=${hash(readFileSync(runnerdBinary))} path=${runnerdBinary} build_runner_tree=${process.env.PAPERCLIP_RUNNERD_BUILD_RUNNER_TREE ?? "unstated"} head_runner_tree=${headRunnerTree} required=${requireRunnerd}\n`);
}
if (requireRunnerd && runnerdProblem) describe("the runnerd under test", () => { it("is built from this head", () => { throw new Error(runnerdProblem); }); });
const suite = process.platform === "linux" && !runnerdProblem && !localSandboxPiBoxUnavailable ? describeEmbeddedPostgres : describe.skip;

suite("a Pi turn cut after it filed its result: the next run delivers the filed result without a redo", () => {
  const environment = nativeRestartFixture();

  const scenario = async (fault?: "other_path" | "query" | "extensions" | "newer_message" | "stop_pending") => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: ownerId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId } = native;
    const scratch = await mkdtemp(join(tmpdir(), "held-result-"));
    const resultFile = join(scratch, "report.json");
    // The first provider process (B's) holds its turn open after filing the result; any later one (the settle, the next runs) completes its turns.
    const box = await createLocalSandboxPiBox({ remoteCwd: join(runtimeRoot, ownerId), providerFlags: ["--proxy-run-result-file", resultFile, "--finish-turn-after-proxy-result", "--linger-first-process-only"],
      finalAssistantReply: REPLY });
    process.stdout.write(`RUNNERD_UNDER_TEST sha256=${box.runnerdSha256} path=${box.runnerBinary}\n`);
    const logs: string[] = [];
    // Every runner line carries the time since this case began, so a failure dump shows which step ran for how long (a close that ran its whole budget, or one that began with none).
    const logsT0 = Date.now();
    try {
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const criterionIds = (contract.contractJson as { criteria: Array<{ id: string }> }).criteria.map(criterion => criterion.id);
      await writeFile(resultFile, JSON.stringify({ schema: "paperclip.run_result.v1", reportedWorkDisposition: "done", summary: "The long command finished.",
        completionClaim: { contractRevision: String(contract.revision), objectiveSatisfied: true,
          criteria: criterionIds.map(criterionId => ({ criterionId, status: "satisfied", evidenceRefs: [] })), remainingWork: [] },
        evidence: [], verification: [], attentionRequests: [], artifacts: [] }));
      const prior: NativeExecutionInputV1 = {
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId: ownerId, executionWorkspaceId: ownerId },
        provider: { kind: "pi_rpc", model: "example/model" },
        workspace: { cwd: box.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId, driverKind: "pi_rpc", protocolVersion: 1, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 } },
        task: { identifier: issueId, title: "Cut turn", prompt: "First", description: null, workMode: "standard" },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: { ...contract.contractJson, revision: String(contract.revision) } } as NativeExecutionInputV1["completionContract"],
        interactionResponses: [], credentialBindings: [],
      };
      const controller = await currentNativeControllerIdentity();
      const hostHash = (await currentControllerProcess()).hostHash;
      const environmentId = randomUUID(), ownerLeaseId = randomUUID(), providerLeaseId = randomUUID();
      await db.update(heartbeatRuns).set({ driverKind: "pi_rpc", runnerProfileJson: { nativeExecutionInput: prior,
        nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, ownerId));
      await db.update(nativeRunFinalizations).set({ leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 600_000), controllerBootId: controller.bootId,
        controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash }).where(eq(nativeRunFinalizations.runId, ownerId));
      await db.insert(environments).values({ id: environmentId, name: `Local box ${environmentId}`, driver: "sandbox" });
      await db.insert(environmentLeases).values({ id: ownerLeaseId, companyId, issueId, environmentId, heartbeatRunId: ownerId, status: "active",
        provider: "boat", providerLeaseId, leasePolicy: "reuse_by_environment", metadata: { remoteCwd: box.remoteCwd } });

      // B's real turn: open the thread, start the turn; the Pi proxy files the result and keeps the turn open; the box is cut under it.
      const identity = { companyId, issueId, agentId, runId: ownerId, sessionId: normalizedSessionId };
      const bBackend = await createRunnerdBackend({ db, execution: prior, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId: ownerLeaseId, providerLeaseId, outcome: "created" }),
        controllerPersistence: { bootId: controller.bootId, onOwnerLost: async () => undefined },
        onLog: async (_stream: string, line: string) => { logs.push(`+${Date.now() - logsT0}ms ${line}`); } } as never);
      await box.phase("B-turn");
      const bSession = await bBackend.openSession({ identity, workingDirectory: box.remoteCwd });
      await bSession.startTurn({ message: { role: "user", text: "First" } });
      // B's executor consumes the session's events as they come (each is committed to B's controller journal and persisted before its ACK).
      const bEvents: Array<{ eventType: string; payload?: Record<string, unknown> }> = [];
      void (async () => { for await (const event of bSession.events()) bEvents.push(event); })().catch(() => undefined);
      await vi.waitFor(async () => expect(await box.callLog()).toContain("proxy-run-result:sent"), { timeout: 20_000, interval: 100 });
      // B's events as its controller committed them, and the saved checkpoint rows (what the executor reads B's journal from).
      await vi.waitFor(() => expect(bEvents.map(event => event.eventType)).toContain("run.result.proposed"), { timeout: 20_000, interval: 100 }).catch(error => {
        process.stdout.write(`CASE5 B events consumed so far: ${bEvents.map(event => event.eventType).join(",")}\n`);
        throw error;
      });
      const proposal = bEvents.find(event => event.eventType === "run.result.proposed")!.payload!;
      const rowsNow = await db.select().from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, ownerId));
      process.stdout.write(`CASE5 B checkpoint rows: ${rowsNow.map(row => `${row.part}:${JSON.stringify(row.material).length}`).join(",")}\n`);
      process.stdout.write(`CASE5 B events consumed: ${bEvents.map(event => event.eventType).join(",")}\n`);
      const snapshot = await bSession.snapshot();
      // The saved checkpoint rows (encrypted) hold B's journal: one `event:N` part per committed event, the proposal being the eighth (session.started, capabilities, goal, two
      // diagnostics, turn.accepted, turn.started, run.result.proposed). The executor's proof reads the proposal back from them.
      const committedTypes = bEvents.map(event => event.eventType).filter(type => ["session.started", "session.capabilities.updated", "session.goal.snapshot", "harness.diagnostic",
        "turn.accepted", "turn.started", "run.result.proposed"].includes(type));
      await vi.waitFor(async () => {
        const rows = await db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, ownerId));
        expect(rows.filter(row => row.part.startsWith("event:")).length).toBe(committedTypes.length);
      }, { timeout: 20_000, interval: 200 });
      process.stdout.write(`CASE5 B committed ${committedTypes.join(",")}; snapshot activeTurnId=${String(snapshot.activeTurnId)} providerSessionId=${String(snapshot.providerSessionId)} sessionId=${String(snapshot.sessionId)}\n`);
      await box.cut();

      // The product's rows over B: failed with no result, its box stopped (stop receipt, lease expired), its persisted recovery; B's run events hold the filed proposal as the
      // executor's event sink writes it. H is the continuation on a new lease of the same box.
      const { configDigest } = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc"));
      const nativeControllerRecovery = createNativeControllerRecovery(snapshot, { configDigest, processConfigDigest: null }, { runId: ownerId, runnerInstanceId, normalizedSessionId });
      const keptId = randomUUID(), keptLeaseId = randomUUID(), leaseOwner = randomUUID(), now = Date.now(), at = (ago: number) => new Date(now - ago * 60_000);
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_terminal_failed", createdAt: at(180), startedAt: at(180), finishedAt: at(120),
        nativeSessionId: normalizedSessionId, runnerInstanceId, responsibleUserId: "person-a", contextSnapshot: { issueId },
        runnerProfileJson: { nativeExecutionInput: prior, sessionCheckpoint: snapshot, nativeControllerRecovery } }).where(eq(heartbeatRuns.id, ownerId));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "run.result.proposed", seq: 2, payload: { prpEvent: { payload: proposal } } });
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
        payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed",
        failureDetail: { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false }, recoveryState: "blocked",
        leaseOwner: null, leaseExpiresAt: at(120) }).where(eq(nativeRunFinalizations.runId, ownerId));
      const ownerLease = { companyId, id: ownerLeaseId, issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId };
      const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId, state: "stopped" })!, confirmedAt: at(100).toISOString() };
      await db.update(environmentLeases).set({ status: "expired", createdAt: at(180), updatedAt: at(1), releasedAt: at(1), metadata: { remoteCwd: box.remoteCwd, remoteExecutionTermination: receipt } })
        .where(eq(environmentLeases.id, ownerLeaseId));
      const continuation = (runId: string, leaseId: string, prompt: string, retryOf: string | null, extraContext: Record<string, unknown> = {}, resultJson: Record<string, unknown> | null = null) => ({ execution: { ...prior, binding: { ...prior.binding, runId, executionWorkspaceId: runId }, task: { ...prior.task, prompt } },
        async seed(checkpoint: unknown) {
          await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native", nativeSessionId: normalizedSessionId,
            runnerInstanceId, driverKind: "pi_rpc", createdAt: at(1), responsibleUserId: null, ...(resultJson ? { resultJson } : {}), contextSnapshot: retryOf ? { issueId, retryOfRunId: retryOf, keptSessionContinuation: true, ...extraContext } : { issueId },
            completionContractId: contract.id, completionContractSha256: contract.canonicalSha256,
            runnerProfileJson: { nativeExecutionInput: { ...prior, binding: { ...prior.binding, runId, executionWorkspaceId: runId }, task: { ...prior.task, prompt } }, sessionCheckpoint: checkpoint,
              nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } });
          await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
          await db.insert(environmentLeases).values({ id: leaseId, companyId, issueId, environmentId, heartbeatRunId: runId, status: "active", provider: "boat", providerLeaseId,
            leasePolicy: "reuse_by_environment", createdAt: at(1), metadata: { remoteCwd: box.remoteCwd } });
          await db.insert(nativeRunFinalizations).values({ runId, companyId, issueId, phase: "observed", leaseOwner, leaseExpiresAt: new Date(now + 600_000),
            controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash });
        } });
      // A NEWER message: a comment the cut turn never received, queued for this continuation. The filed reply was written for the inputs the cut turn had, not this one.
      const newerCommentId = randomUUID();
      const h = continuation(keptId, keptLeaseId, "Second", ownerId, fault === "newer_message" ? { wakeCommentIds: [newerCommentId] } : {},
        // A Stop pressed before any turn: it already returned this run's prompt and recorded the person's stop before the first-turn admission ever ran.
        fault === "stop_pending" ? { personStop: { requestedAt: new Date(now - 30_000).toISOString(), userId: "person-a" } } : null);
      await h.seed(snapshot);

      await createRunOutputSecretStore(db).registerAll(companyId, ownerId, [SECRET_B]);
      // H's executor: ONE call on the restored box.
      box.restore();
      if (fault && fault !== "newer_message" && fault !== "stop_pending") box.setIngressFault(fault);
      await box.phase("H");
      const hTarget = box.target({ environmentId, leaseId: keptLeaseId, providerLeaseId, outcome: "resumed" });
      const events: string[] = [];
      let ended: { error?: Error; result?: { exitCode?: number } } | undefined;
      transportOptions.built.length = 0;
      logs.push(`+${Date.now() - logsT0}ms H executor call starts\n`);
      void executePaperclipNativeSession({ db, execution: h.execution, runnerInstanceId, useRunnerd: true, runnerIngressAuthorized: true, leaseOwner, outputSecrets: [SECRET],
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath, runnerExecutionTarget: hTarget,
        runnerEnvironment: { PATH: "/usr/local/bin:/usr/bin:/bin" },
        onEvent: async (event: { eventType?: string }) => { events.push(String(event.eventType)); },
        onLog: async (_stream: string, line: string) => { logs.push(`+${Date.now() - logsT0}ms ${line}`); } } as never)
        .then(result => { ended = { result: result as { exitCode?: number } }; }, (error: Error) => { ended = { error }; });
      for (let i = 0; i < 1_800 && !ended; i++) await new Promise(done => setTimeout(done, 100));
      process.stdout.write(`CASE5 H ended=${ended ? (ended.error ? `ERROR ${ended.error.message.slice(0, 400)}` : `returned ${JSON.stringify(ended.result).slice(0, 200)}`) : "STILL RUNNING after 180 s"}\n`);
      process.stdout.write(`CASE5 H events=${events.filter(type => type !== "run.performance.span").join(",").slice(0, 500)}\n`);
      process.stdout.write(`CASE5 per phase: thread/start=${JSON.stringify(await box.calls("thread/start"))} thread/resume=${JSON.stringify(await box.calls("thread/resume"))} turn/start=${JSON.stringify(await box.calls("turn/start"))}\n`);
      const settleTransport = transportOptions.built.find(options => options.recoveryPurpose === "settle_only");
      process.stdout.write(`CASE5 settle transport lostBoxHeldResult=${JSON.stringify(settleTransport?.lostBoxHeldResult)} vanished=${String(settleTransport?.lostBoxVanishedTurnId)}\n`);
      process.stdout.write(`CASE5 H result keys=${Object.keys(ended?.result ?? {}).join(",")} sessionParams=${JSON.stringify((ended?.result as Record<string, unknown> | undefined)?.sessionParams)?.slice(0, 600)} sessionDisplayId=${String((ended?.result as Record<string, unknown> | undefined)?.sessionDisplayId)}\n`);
      expect(ended, "H's executor call ended").toBeDefined();
      if (fault === "stop_pending") {
        // The held path refused before it attached or completed anything: no result, no recovered event, no reply for the filed result; the Stop is honoured as for any run before its first turn.
        expect(logs.join("\n")).toContain("the ordinary recovery runs: run_stop_in_progress");
        expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.callerDedupeKey, `lost-box-recovered:${ownerId}`))).toEqual([]);
        expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, keptId), eq(heartbeatRunEvents.eventType, "lost_box.result_recovered")))).toEqual([]);
        expect(await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, `lost-box-recovered:${ownerId}`)))).toEqual([]);
        return;
      }
      if (fault === "newer_message") {
        // The held path refused BEFORE attaching (the inputs differ): the ordinary recovery ran, nothing of the filed result was completed under H, and no reply was posted for it.
        expect(logs.join("\n")).toContain("the ordinary recovery runs: held_result_inputs_differ");
        expect(await db.select().from(nativeRunResults).where(eq(nativeRunResults.callerDedupeKey, `lost-box-recovered:${ownerId}`))).toEqual([]);
        expect(await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, keptId), eq(heartbeatRunEvents.eventType, "lost_box.result_recovered")))).toEqual([]);
        expect(await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.clientRequestId, `lost-box-recovered:${ownerId}`)))).toEqual([]);
        return;
      }
      if (fault) {
        // The relaunched Runner's listener refused the controller's upgrade (400): it never authenticated, the settle never saved, and H's start fails as the product's did.
        const refusedRunnerState = JSON.parse(await readFile(join(box.runtime, "sessions", hash(normalizedSessionId), "runner", "runner-state.json"), "utf8")) as { diagnostics?: unknown[] };
        process.stdout.write(`CASE5 FAULT ${fault}: H error=${ended?.error?.message.slice(0, 300)} runner diagnostics=${JSON.stringify((refusedRunnerState.diagnostics ?? []).slice(-6))}\n`);
        expect(ended?.error?.message, "H's start fails").toContain("remote_warm_session_unproven");
        expect(JSON.stringify(refusedRunnerState.diagnostics ?? []), "the Runner's listener refused the upgrade").toContain("runner ingress WebSocket upgrade failed: HTTP error: 400 Bad Request");
        // It says which test refused it, so one read of the box decides an incident.
        const cause = { other_path: "path_mismatch", query: "query", extensions: "extensions" }[fault];
        expect(JSON.stringify(refusedRunnerState.diagnostics ?? [])).toContain(`(refused: ${cause})`);
        const refusedEvents = resolve(scopedRunnerdStateRoot(h.execution), LOST_BOX_CUSTODY_ENTRY, `events-${ownerId}.jsonl`);
        expect(existsSync(refusedEvents), "no owner event ever reached the custody log").toBe(false);
        expect((await box.calls("turn/start"))["B-turn"]).toBe(1);
        // The attempt dispatched the relaunch and never saved: the box may be half settled, so every later start of this conversation is held (lost_box_settle_incomplete)
        // until a person releases it. No turn was submitted anywhere.
        expect(await readLostBoxClaim(db, { companyId, leaseId: ownerLeaseId })).toMatchObject({ claimedBy: keptId, state: "dispatch_consumed" });
        expect(await lostBoxSettleIncomplete(db, { companyId, ownerRunId: ownerId })).toBe(true);
        return;
      }
      expect(ended?.error?.message, "H's executor call did not fail").toBeUndefined();
      expect(ended!.result?.exitCode, "H's executor call succeeded").toBe(0);

      // The original is kept, the settle held the filed result, and the owner's whole tail is in the custody log.
      expect(settleTransport?.lostBoxHeldResult).toEqual({ proposalDisposition: "done" });
      const [ownerLeaseRow] = await db.select().from(environmentLeases).where(eq(environmentLeases.id, ownerLeaseId));
      expect((ownerLeaseRow!.metadata as Record<string, unknown>).lostBoxCustody).toMatchObject({ objectStore: false });
      const custodyDirectory = resolve(scopedRunnerdStateRoot(h.execution), LOST_BOX_CUSTODY_ENTRY, String(((ownerLeaseRow!.metadata as Record<string, Record<string, unknown>>).lostBoxCustody).directory));
      expect(verifyLostBoxCustody(custodyDirectory)).toMatchObject({ ok: true });
      const eventsFile = resolve(scopedRunnerdStateRoot(h.execution), LOST_BOX_CUSTODY_ENTRY, `events-${ownerId}.jsonl`);
      const kept = (await readFile(eventsFile, "utf8")).split("\n").filter(Boolean).map(line => JSON.parse(line) as { envelope: { runId: string; payload: { eventType: string } } });
      expect(kept.map(row => row.envelope.payload.eventType)).toEqual(["runner.reconciled", "harness.diagnostic", "harness.diagnostic", "session.resumed", "session.reconciled", "run.terminal"]);
      expect(kept.every(row => row.envelope.runId === ownerId)).toBe(true);

      // H holds the result, B none; the filed reply is posted once, by the agent; H carries where the result came from.
      const results = await db.select().from(nativeRunResults).where(eq(nativeRunResults.issueId, issueId));
      expect(results.map(row => [row.runId === keptId ? "H" : row.runId === ownerId ? "B" : "other", row.callerDedupeKey])).toEqual([["H", `lost-box-recovered:${ownerId}`]]);
      const comments = await db.select().from(issueComments).where(and(eq(issueComments.issueId, issueId), eq(issueComments.authorAgentId, agentId)));
      const replies = comments.filter(comment => comment.clientRequestId === `lost-box-recovered:${ownerId}`);
      expect(replies.map(comment => comment.createdByRunId)).toEqual([keptId]);
      expect(replies[0]!.body, "the plain secret the run knows is masked in the posted reply").not.toContain(SECRET);
      expect(replies[0]!.body, "the value only the cut run's registry knew is masked in the posted reply").not.toContain(SECRET_B);
      expect(replies[0]!.body).toContain("The output is ready: the long command finished.");
      const recovered = await db.select().from(heartbeatRunEvents).where(and(eq(heartbeatRunEvents.runId, keptId), eq(heartbeatRunEvents.eventType, "lost_box.result_recovered")));
      expect(recovered).toHaveLength(1);

      // H attached and suspended with NO turn: the provider ran B's turn once and nothing since; the Runner is H's, suspended, nothing owed.
      const turns = await box.calls("turn/start");
      expect(turns["B-turn"]).toBe(1);
      expect(turns.H ?? 0, "H started no turn").toBe(0);
      const runnerStateDir = join(box.runtime, "sessions", hash(normalizedSessionId), "runner");
      const after = JSON.parse(await readFile(join(runnerStateDir, "runner-state.json"), "utf8"));
      expect(after).toMatchObject({ lifecycle: "suspended", outbox: [], runId: keptId });

      // A THIRD run (T), the next ordinary run of the session after H ended: it attaches to the SAME thread and runs its one turn, which completes.
      // What the PRODUCT recorded for H (the executor wrote it; nothing here does): H's own saved session (no turn open, H's identity, the thread the kept session holds) and its controller recovery metadata.
      const [hRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, keptId));
      const hProfile = hRow!.runnerProfileJson as Record<string, unknown>;
      expect(hProfile.sessionCheckpoint, "the executor saved H's session").toMatchObject({ activeTurnId: null, identity: { runId: keptId } });
      expect(hProfile.nativeControllerRecovery, "the executor saved H's controller recovery metadata").toBeTruthy();
      const hSnapshot = JSON.parse(JSON.stringify(hProfile.sessionCheckpoint)) as typeof snapshot;
      await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() }).where(eq(heartbeatRuns.id, keptId));
      await db.update(nativeRunFinalizations).set({ phase: "committed", leaseOwner: null, leaseExpiresAt: at(1) }).where(eq(nativeRunFinalizations.runId, keptId));
      await db.update(environmentLeases).set({ status: "released", releasedAt: new Date() }).where(eq(environmentLeases.id, keptLeaseId));
      const thirdId = randomUUID(), thirdLeaseId = randomUUID();
      const t = continuation(thirdId, thirdLeaseId, "Third", null);
      await t.seed(hSnapshot);
      await box.phase("T");
      const tEvents: string[] = [];
      let tEnded: { error?: Error; result?: { exitCode?: number } } | undefined;
      transportOptions.built.length = 0;
      void executePaperclipNativeSession({ db, execution: t.execution, runnerInstanceId, useRunnerd: true, runnerIngressAuthorized: true, leaseOwner,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId: thirdLeaseId, providerLeaseId, outcome: "resumed" }),
        runnerEnvironment: { PATH: "/usr/local/bin:/usr/bin:/bin" },
        onEvent: async (event: { eventType?: string }) => { tEvents.push(String(event.eventType)); },
        onLog: async (_stream: string, line: string) => { logs.push(`+${Date.now() - logsT0}ms ${line}`); } } as never)
        .then(result => { tEnded = { result: result as { exitCode?: number } }; }, (error: Error) => { tEnded = { error }; });
      for (let i = 0; i < 1_800 && !tEnded; i++) await new Promise(done => setTimeout(done, 100));
      process.stdout.write(`CASE5 T ended=${tEnded ? (tEnded.error ? `ERROR ${tEnded.error.message.slice(0, 400)}` : `returned exit ${tEnded.result?.exitCode}`) : "STILL RUNNING after 180 s"}\n`);
      process.stdout.write(`CASE5 T events=${tEvents.filter(type => type !== "run.performance.span").join(",").slice(0, 500)}\n`);
      process.stdout.write(`CASE5 per phase after T: thread/start=${JSON.stringify(await box.calls("thread/start"))} thread/resume=${JSON.stringify(await box.calls("thread/resume"))} turn/start=${JSON.stringify(await box.calls("turn/start"))}\n`);
      expect(tEnded, "the third run's executor call ended").toBeDefined();
      expect(tEnded?.error?.message, "the third run's executor call did not fail").toBeUndefined();
      expect(tEnded!.result?.exitCode).toBe(0);
      // Turn starts: 1 for B, 0 for H, 1 for the third run; one thread, the same one throughout.
      const turnsAfter = await box.calls("turn/start");
      expect([turnsAfter["B-turn"] ?? 0, turnsAfter.H ?? 0, turnsAfter.T ?? 0]).toEqual([1, 0, 1]);
      expect(Object.values(await box.calls("thread/start")).reduce((sum, count) => sum + count, 0), "one thread was ever started").toBe(1);
      expect(tEvents, "the third run's own turn completed").toContain("turn.completed");
      const thirdResults = await db.select().from(nativeRunResults).where(and(eq(nativeRunResults.issueId, issueId), eq(nativeRunResults.runId, thirdId)));
      expect(thirdResults).toHaveLength(1);
      const finalState = JSON.parse(await readFile(join(runnerStateDir, "runner-state.json"), "utf8"));
      expect(finalState.runId, "the Runner is now the third run's").toBe(thirdId);
    } catch (error) {
      process.stdout.write(`CASE5_FAILED ${(error as Error).message.slice(0, 1500)}\nstack=${((error as Error).stack ?? "").split("\n").slice(0, 6).join(" | ")}\nlogs=${logs.join("").slice(-9000)}\n`);
      // The Runner's own record of the commands it processed (the stop and the drain are the ones to read) and where its lifecycle stands, as the failed attach left them.
      try {
        const st = JSON.parse(await readFile(join(box.runtime, "sessions", hash(normalizedSessionId), "runner", "runner-state.json"), "utf8"));
        process.stdout.write(`CASE5_RUNNER_STATE lifecycle=${st.lifecycle} runId=${st.runId === ownerId ? "owner" : st.runId} processedCommands=${JSON.stringify(Object.fromEntries(Object.entries(st.processedCommands ?? {}).map(([id, c]) => [id.slice(0, 40), (c as { status?: string }).status])))} outbox=${JSON.stringify((st.outbox ?? []).map((item: { eventType: string }) => item.eventType))}\n`);
      } catch (stateError) { process.stdout.write(`CASE5_RUNNER_STATE unreadable: ${(stateError as Error).message}\n`); }
      try { process.stdout.write(`CASE5_CALLLOG ${(await box.callLog()).join(" | ").slice(-1500)}\n`); } catch { /* box closed */ }
      throw error;
    } finally { await box.close(); }
  };

  it("settles the cut run's Runner, completes its filed result under the continuation with no turn, and keeps the session for a third run", () => scenario(), 360_000);

  // The same cut, but H also carries a NEWER message the cut turn never received: the filed reply must not answer it, so the held path refuses and the ordinary recovery runs.
  it("a continuation that carries a newer message than the cut turn received does not take the held path", () => scenario("newer_message"), 360_000);

  // A Stop that already returned the continuation's prompt before the held path started: the filed result is neither completed nor replied under it.
  it("a continuation whose Stop was already recorded does not take the held path", () => scenario("stop_pending"), 360_000);

  // The same cut, but the box's ingress alters the settle relaunch's upgrade as a faulty provider proxy would.
  it.each(["other_path", "query", "extensions"] as const)("a settle relaunch whose upgrade request is altered by the ingress (%s) is refused by the Runner with a 400 and never authenticates", fault => scenario(fault), 360_000);
});
