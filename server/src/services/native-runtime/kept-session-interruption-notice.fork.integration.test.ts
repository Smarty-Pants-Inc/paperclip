import { createHash, randomUUID } from "node:crypto";
import { existsSync, readFileSync } from "node:fs";
import { appendFile, mkdtemp, readFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { dirname, join } from "node:path";
import { spawnSync } from "node:child_process";
import { fileURLToPath } from "node:url";
import { eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import {
  completionContracts, environmentLeases, environments, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunnerCheckpoints,
} from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "../../__tests__/helpers/native-restart.js";
import { currentControllerProcess } from "../controller-process-identity.js";
import { createNativeControllerRecovery } from "./native-controller-recovery.js";
import { currentNativeControllerIdentity } from "./native-restart-recovery.js";
import { createRunnerdBackend, executePaperclipNativeSession, nativeControllerMigrationDescriptor } from "./native-session-executor.js";
import { buildNativeExecutionWithCheckpoint, nativeToolContractFingerprintForTarget, withLostBoxEvidence } from "./native-session-resume.js";
import { buildNativeExecutionInput } from "./native-execution-input.js";
import { nativeRuntimeContextFixture } from "./runtime-context.test-fixture.js";
import { materializeAsset } from "./runtime-context.js";
import { canonicalNativeRuntimeContextDigest } from "../../vendor/paperclip-runner/index.js";
import { INTERRUPTION_NOTICE_SCHEMA, INTERRUPTION_NOTICE_TEXT } from "./interruption-notice.js";
import { logger } from "../../middleware/logger.js";
import { remoteTerminationReceipt } from "../remote-execution-termination.js";
import { createLocalSandboxPiBox, localSandboxPiBoxUnavailable, LOCAL_BOX_RUNNERD } from "../../__tests__/helpers/local-sandbox-pi-box.js";

/**
 * Fork (pi_rpc). A Pi turn cut with its box BEFORE it filed any result: B's real Runner and Pi proxy (the fake app server) on a local box took alice's
 * message and held its turn open; the box is cut. H is the kept-session continuation on a new lease of the same box: ONE executePaperclipNativeSession(H)
 * settles B's Runner (nothing held) and resumes the same provider session with H's own turn. The case reads what that turn received, as the provider
 * got it: with an interruption notice, the fixed notice and not alice's message; without one (the unchanged path), her message again. Synthetic ids only.
 */
const hash = (value: string | Buffer) => createHash("sha256").update(value).digest("hex");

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
const noticeOf = (sourceRunId: string, commentId: string) => ({ schema: INTERRUPTION_NOTICE_SCHEMA, sourceRunId, commentIds: [commentId],
  messages: [{ id: commentId, revision: "2026-12-16T00:00:00.000Z" }] });
const suite = process.platform === "linux" && !runnerdProblem && !localSandboxPiBoxUnavailable ? describeEmbeddedPostgres : describe.skip;

suite("a kept Pi session continued after its turn was cut before any result: what the resumed turn receives", () => {
  const environment = nativeRestartFixture();
  // The Runner leaves read-only directories (its context mounts) in the session root; the fixture removes the root after the last case and cannot remove them as they are.
  afterEach(() => { try { spawnSync("chmod", ["-R", "u+w", environment.current.runtimeRoot]); } catch { /* nothing to clean */ } });

  const scenario = async (withNotice: boolean, userEntry: "written" | "absent" = "written") => {
    const { companyId, agentId, runtimeRoot } = environment.current;
    const { db, issueId, runId: ownerId, native } = await environment.seedRun(randomUUID());
    const { normalizedSessionId, runnerInstanceId } = native;
    const scratch = await mkdtemp(join(tmpdir(), "interruption-notice-"));
    const turnInputs = join(scratch, "turn-inputs.jsonl");
    // The first provider process (B's) holds its turn open; any later one (the settle, H's) completes its turns. Every turn/start's input is logged.
    // Case 1's first turn also runs a real long command in the box (a shell tool's call: its item starts and never completes); the cut kills it.
    const remoteCwd = join(runtimeRoot, ownerId);
    const commandMarker = join(remoteCwd, "provider-command.log");
    const box = await createLocalSandboxPiBox({ remoteCwd, providerFlags: ["--linger-first-process-only",
      ...(withNotice ? ["--start-provider-command-on-first-turn", commandMarker] : []), "--turn-input-log", turnInputs] });
    const aliceId = randomUUID();
    const aliceMessage = `Please publish the March numbers ${aliceId.slice(0, 8)}`;
    const logs: string[] = [];
    try {
      const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
      const completionContract = { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
        contract: { ...(contract.contractJson as Record<string, unknown>), revision: String(contract.revision) } };
      const message = { id: aliceId, body: aliceMessage, authorType: "user", authorId: "alice", createdAt: "2026-12-16T00:00:00Z",
        updatedAt: "2026-12-16T00:00:00Z", deleted: false, sourceTrust: null };
      const runtimeContext = nativeRuntimeContextFixture();
      runtimeContext.instructions.bundle = await materializeAsset([{ path: "AGENTS.md", mode: 0o444, content: Buffer.from("Work on the assigned task.\n") }]);
      runtimeContext.aggregateDigest = canonicalNativeRuntimeContextDigest(runtimeContext);
      // The executions as the product builds them (one constructor, the same configuration); B's is the first turn of the session.
      const build = (runId: string, prompt: string, resumed: boolean) => buildNativeExecutionInput({
        companyId, runId, agentId, normalizedSessionId, provider: "pi_rpc", model: "example/model",
        issue: { id: issueId, identifier: null, title: "Cut turn", description: null, workMode: "standard" },
        taskPrompt: prompt,
        workspace: { id: runId, cwd: box.remoteCwd, repoUrl: null, repoRef: null, branchName: null },
        completionContract, runtimeContext, lifecyclePolicy: { mode: "warm", idleTimeoutMs: 300_000 },
        ...(resumed ? {
          resumedSession: true, previousTurn: { runId: ownerId, task: { title: "Cut turn", description: null } },
          wakePayload: { reason: "issue_commented", issue: { id: issueId }, executionContinuation: {
            version: 1, companyId, issueId, objective: "Cut turn", trigger: { reason: "issue_commented", interactionId: null, sourceRunId: ownerId },
            originCommentIds: [aliceId], messages: [message], resumeDelta: { baseRunId: ownerId, messages: [message] },
            humanResponses: [], interactionOutcomes: [], completedWork: null, unresolvedInteractionIds: [],
            coverage: { kind: "full_task_history", throughCommentId: aliceId, summaryThroughCommentId: null } } },
          ...(withNotice ? { interruptionNotice: noticeOf(ownerId, aliceId) } : {}),
        } : {}),
      } as Parameters<typeof buildNativeExecutionInput>[0]);
      // Alice's message as a row (the proof reads its text), and as the cut turn's prompt: the Pi proxy of this local box keeps the session file, and Pi appends the person's message to it
      // as a user entry once the prompt is taken in: here the case writes it (or leaves it out) before the cut, as the box would have it.
      await db.insert(issueComments).values({ id: aliceId, companyId, issueId, authorType: "user", authorUserId: "alice", body: aliceMessage,
        createdAt: new Date("2026-12-16T00:00:00Z"), updatedAt: new Date("2026-12-16T00:00:00Z") });
      const prior = build(ownerId, aliceMessage, false);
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

      // B's real turn: open the thread, send alice's message; the Pi proxy holds the turn open with no result; the box is cut under it.
      const identity = { companyId, issueId, agentId, runId: ownerId, sessionId: normalizedSessionId };
      const bBackend = await createRunnerdBackend({ db, execution: prior, runnerInstanceId, runnerIngressAuthorized: true,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId: ownerLeaseId, providerLeaseId, outcome: "created" }),
        controllerPersistence: { bootId: controller.bootId, onOwnerLost: async () => undefined },
        onLog: async (_stream: string, line: string) => { logs.push(line); } } as never);
      await box.phase("B-turn");
      const bSession = await bBackend.openSession({ identity, workingDirectory: box.remoteCwd });
      await bSession.startTurn({ message: { role: "user", text: aliceMessage } });
      const bEvents: Array<{ eventType: string; payload?: unknown }> = [];
      /** The Runner's events of the in-flight command, by type. */
      const commandEvents = () => bEvents.filter(event => JSON.stringify(event.payload ?? null).includes("command-cut-1")).map(event => event.eventType);
      void (async () => { for await (const event of bSession.events()) bEvents.push(event); })().catch(() => undefined);
      await vi.waitFor(() => expect(bEvents.map(event => event.eventType)).toContain("turn.started"), { timeout: 20_000, interval: 100 });
      // Case 1's turn is cut with a tool call in flight: the provider asked for it, and no answer reached the provider before the cut.
      if (withNotice) {
        await vi.waitFor(async () => expect(await readFile(commandMarker, "utf8").catch(() => "")).toBe("started\n"), { timeout: 20_000, interval: 100 });
        await vi.waitFor(() => expect(commandEvents()).toContain("tool.execution.started"), { timeout: 20_000, interval: 100 }).catch(error => {
          process.stdout.write(`NOTICE B events: ${JSON.stringify(bEvents.slice(9)).slice(0, 4000)}\n`); throw error; });
      }
      const committedTypes = bEvents.map(event => event.eventType).filter(type => ["session.started", "session.capabilities.updated", "session.goal.snapshot",
        "harness.diagnostic", "turn.accepted", "turn.started", "tool.execution.started"].includes(type));
      await vi.waitFor(async () => {
        const rows = await db.select({ part: nativeRunnerCheckpoints.part }).from(nativeRunnerCheckpoints).where(eq(nativeRunnerCheckpoints.runId, ownerId));
        expect(rows.filter(row => row.part.startsWith("event:")).length).toBe(committedTypes.length);
      }, { timeout: 20_000, interval: 200 });
      const snapshot = await bSession.snapshot();
      process.stdout.write(`NOTICE B committed ${committedTypes.join(",")}; snapshot activeTurnId=${String(snapshot.activeTurnId)} sessionId=${String(snapshot.sessionId)}\n`);
      process.stdout.write(`NOTICE B events at the cut: ${bEvents.map(event => event.eventType).join(",")}\n`);
      if (userEntry === "written") {
        const found = spawnSync("find", [box.runtime, "-name", "session.jsonl", "-path", "*pi-sessions*"], { encoding: "utf8" }).stdout.split("\n").filter(Boolean);
        expect(found, "the box keeps one Pi session file").toHaveLength(1);
        await appendFile(found[0]!, `${JSON.stringify({ type: "message", id: "user-entry-1", parentId: null, message: { role: "user", content: [{ type: "text", text: `Wake prompt: ${aliceMessage}` }] } })}\n`);
      }
      await box.cut();
      // The command was still running when the box was lost: it never finished, and no completion of its item was ever sent.
      if (withNotice) {
        expect(await readFile(commandMarker, "utf8"), "the command was cut mid-run").toBe("started\n");
        expect(commandEvents(), "the Runner saw the command start and never end").toEqual(["tool.execution.started"]);
      }

      // The product's rows over B: failed with no result, its box stopped (stop receipt, lease expired), its persisted recovery. H is the kept-session
      // continuation (retry of B) on a new lease of the same box.
      const { configDigest } = nativeControllerMigrationDescriptor(prior, nativeToolContractFingerprintForTarget("remote", "pi_rpc"));
      const nativeControllerRecovery = createNativeControllerRecovery(snapshot, { configDigest, processConfigDigest: null }, { runId: ownerId, runnerInstanceId, normalizedSessionId });
      const keptId = randomUUID(), keptLeaseId = randomUUID(), leaseOwner = randomUUID(), now = Date.now(), at = (ago: number) => new Date(now - ago * 60_000);
      await db.update(heartbeatRuns).set({ status: "failed", errorCode: "native_provider_terminal_failed", createdAt: at(180), startedAt: at(180), finishedAt: at(120),
        nativeSessionId: normalizedSessionId, runnerInstanceId, responsibleUserId: "alice", contextSnapshot: { issueId, wakeCommentIds: [aliceId] },
        runnerProfileJson: { nativeExecutionInput: prior, sessionCheckpoint: snapshot, nativeControllerRecovery,
          nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } }).where(eq(heartbeatRuns.id, ownerId));
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "turn.started", seq: 1 });
      await db.insert(heartbeatRunEvents).values({ companyId, agentId, runId: ownerId, eventType: "session.failed", seq: 10,
        payload: { error: { code: "notification_transport_failed", message: "Notification transport failed closed" } } });
      await db.update(nativeRunFinalizations).set({ phase: "terminal_failure", attempt: 1, resultId: null, failureCode: "native_provider_terminal_failed",
        failureDetail: { originalFailureCode: "notification_transport_failed", recoveryMode: "exact_checkpoint_resume", recoverable: false }, recoveryState: "blocked",
        leaseOwner: null, leaseExpiresAt: at(120) }).where(eq(nativeRunFinalizations.runId, ownerId));
      const ownerLease = { companyId, id: ownerLeaseId, issueId, heartbeatRunId: ownerId, provider: "boat", providerLeaseId };
      const receipt = { ...remoteTerminationReceipt(ownerLease, { providerLeaseId, state: "stopped" })!, confirmedAt: at(100).toISOString() };
      await db.update(environmentLeases).set({ status: "expired", createdAt: at(180), updatedAt: at(1), releasedAt: at(1), metadata: { remoteCwd: box.remoteCwd, remoteExecutionTermination: receipt } })
        .where(eq(environmentLeases.id, ownerLeaseId));
      // H's execution and checkpoint as runtime selection chooses them for a kept-session continuation of B.
      const [ownerRow] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, ownerId));
      const judged = await withLostBoxEvidence(db, ownerRow!, at(1), { keptSession: true });
      process.stdout.write(`NOTICE B evidence lostBox=${String(judged?.lostBoxEvidence)} providerEnded=${String(judged?.providerEnded)}\n`);
      let resumedSession: boolean | undefined;
      const warn = vi.spyOn(logger, "warn");
      const selected = buildNativeExecutionWithCheckpoint({ previousRun: judged as never, normalizedSessionId, executionTargetKind: "remote",
        keptSession: true, requireSameSession: true,
        buildExecution: options => { resumedSession = options.resumedSession; return build(keptId, "Continue the cut turn", options.resumedSession); } });
      process.stdout.write(`NOTICE selection refusals=${JSON.stringify(warn.mock.calls.map(call => call[1])).slice(0, 800)}\n`);
      warn.mockRestore();
      expect(resumedSession, "the selection resumes B's session").toBe(true);
      expect(selected.normalizedSessionId).toBe(normalizedSessionId);
      expect(selected.checkpoint?.sessionId, "the selection keeps B's provider session").toBe(snapshot.sessionId);
      const execution = selected.execution;
      process.stdout.write(`NOTICE H continuationPrompt=${JSON.stringify((execution as { continuationPrompt?: unknown }).continuationPrompt).slice(0, 300)}\n`);
      await db.insert(heartbeatRuns).values({ id: keptId, companyId, agentId, nativeIssueId: issueId, status: "running", runtimeMode: "native", nativeSessionId: normalizedSessionId,
        runnerInstanceId, driverKind: "pi_rpc", createdAt: at(1), responsibleUserId: null,
        contextSnapshot: { issueId, retryOfRunId: ownerId, keptSessionContinuation: true, wakeCommentIds: [aliceId], ...(withNotice ? { interruptionNotice: noticeOf(ownerId, aliceId) } : {}) },
        completionContractId: contract.id, completionContractSha256: contract.canonicalSha256,
        runnerProfileJson: { nativeExecutionInput: execution, sessionCheckpoint: selected.checkpoint, nativeToolContractFingerprint: nativeToolContractFingerprintForTarget("remote", "pi_rpc") } });
      await db.update(issues).set({ executionRunId: keptId }).where(eq(issues.id, issueId));
      await db.insert(environmentLeases).values({ id: keptLeaseId, companyId, issueId, environmentId, heartbeatRunId: keptId, status: "active", provider: "boat", providerLeaseId,
        leasePolicy: "reuse_by_environment", createdAt: at(1), metadata: { remoteCwd: box.remoteCwd } });
      await db.insert(nativeRunFinalizations).values({ runId: keptId, companyId, issueId, phase: "observed", leaseOwner, leaseExpiresAt: new Date(now + 600_000),
        controllerBootId: controller.bootId, controllerPid: controller.pid, controllerProcessStartedAt: controller.processStartedAt, controllerHostHash: hostHash });

      // H's executor: ONE call on the restored box.
      box.restore();
      await box.phase("H");
      const inputsBeforeH = (await readFile(turnInputs, "utf8")).split("\n").filter(Boolean).length;
      const events: string[] = [];
      let ended: { error?: Error; result?: { exitCode?: number } } | undefined;
      void executePaperclipNativeSession({ db, execution, runnerInstanceId, useRunnerd: true, runnerIngressAuthorized: true, leaseOwner,
        runnerRemoteBinaryPath: box.runnerBinary, runnerRemoteProviderPackPath: box.providerPackPath,
        runnerExecutionTarget: box.target({ environmentId, leaseId: keptLeaseId, providerLeaseId, outcome: "resumed" }),
        runnerEnvironment: { PATH: "/usr/local/bin:/usr/bin:/bin" },
        onEvent: async (event: { eventType?: string }) => { events.push(String(event.eventType)); },
        onLog: async (_stream: string, line: string) => { logs.push(line); } } as never)
        .then(result => { ended = { result: result as { exitCode?: number } }; }, (error: Error) => { ended = { error }; });
      // H's turn reaches the provider (or H ends first).
      for (let i = 0; i < 1_800 && !ended && ((await box.calls("turn/start")).H ?? 0) === 0; i++) await new Promise(done => setTimeout(done, 100));
      for (let i = 0; i < 300 && !ended; i++) await new Promise(done => setTimeout(done, 100));
      process.stdout.write(`NOTICE H ended=${ended ? (ended.error ? `ERROR ${ended.error.message.slice(0, 400)}` : `returned exit ${ended.result?.exitCode}`) : "STILL RUNNING"}\n`);
      process.stdout.write(`NOTICE H events=${events.filter(type => type !== "run.performance.span").join(",").slice(0, 600)}\n`);
      process.stdout.write(`NOTICE per phase: thread/start=${JSON.stringify(await box.calls("thread/start"))} thread/resume=${JSON.stringify(await box.calls("thread/resume"))} turn/start=${JSON.stringify(await box.calls("turn/start"))}\n`);
      const allInputs = (await readFile(turnInputs, "utf8")).split("\n").filter(Boolean);
      const hInputs = allInputs.slice(inputsBeforeH);
      process.stdout.write(`NOTICE B turn input=${(allInputs[0] ?? "").slice(0, 300)}\nNOTICE H turn inputs (${hInputs.length})=${hInputs.join(" || ").slice(0, 1500)}\n`);

      // The provider ran B's turn once and H's once, on the one thread the session ever started.
      const turns = await box.calls("turn/start");
      expect([turns["B-turn"] ?? 0, turns.H ?? 0], "turn starts: B, H").toEqual([1, 1]);
      expect(Object.values(await box.calls("thread/start")).reduce((sum, count) => sum + count, 0), "one thread was ever started").toBe(1);
      expect(allInputs[0], "B's turn received alice's message").toContain(aliceMessage);
      expect(hInputs).toHaveLength(1);
      const received = hInputs[0]!;
      if (withNotice && userEntry === "absent") {
        // The kept session holds no user entry for alice's message (the box was lost before Pi wrote it): the notice would point at nothing, so her message goes in full.
        expect(received, "H's turn received alice's message").toContain(aliceMessage);
        expect(received, "no notice").not.toContain(INTERRUPTION_NOTICE_TEXT);
        expect(logs.join(""), "the drop is logged with its reason").toContain("The interruption notice was not sent, the person's message goes in full: ");
      } else if (withNotice) {
        expect(received.split(INTERRUPTION_NOTICE_TEXT).length - 1, "H's turn received the notice exactly once").toBe(1);
        expect(received, "H's turn did not receive alice's message again").not.toContain(aliceMessage);
      } else {
        // The unchanged path: the continuation sends her message again.
        expect(received).toContain(aliceMessage);
        expect(received).not.toContain(INTERRUPTION_NOTICE_TEXT);
      }
    } catch (error) {
      process.stdout.write(`NOTICE_FAILED ${(error as Error).message.slice(0, 1500)}\nstack=${((error as Error).stack ?? "").split("\n").slice(0, 6).join(" | ")}\nlogs=${logs.join("").slice(-3000)}\n`);
      try {
        const state = JSON.parse(await readFile(join(box.runtime, "sessions", hash(normalizedSessionId), "runner", "runner-state.json"), "utf8")) as { diagnostics?: unknown[] };
        process.stdout.write(`NOTICE_RUNNER_DIAGNOSTICS ${JSON.stringify((state.diagnostics ?? []).slice(-8)).slice(0, 3000)}\n`);
      } catch { /* none */ }
      try { process.stdout.write(`NOTICE_CALLLOG ${(await box.callLog()).join(" | ").slice(-1500)}\n`); } catch { /* box closed */ }
      throw error;
    } finally { await box.close(); }
  };

  it("a continuation with the interruption notice: the resumed turn receives the fixed notice once, and not alice's message", () => scenario(true), 360_000);
  it("a continuation with the notice whose kept session holds no user entry for the message (the box was lost before Pi wrote it): the message goes in full, no notice", () => scenario(true, "absent"), 360_000);
  it("the same continuation without a notice (the unchanged path): the resumed turn receives alice's message again", () => scenario(false), 360_000);
});
