// Fork: what the run's journal says about a steered message, asked through the server's own API: real tables, checkpoint records and
// identity checks. Only the journal's words are written by the test; the runs with a real Runner are in services/native-runtime/steer-acceptance-open.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import express from "express";
import request from "supertest";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { agents, companies, createDb, heartbeatRuns, issueComments, issues, nativeRunFinalizations, nativeRunnerCheckpoints, runIdentityContexts, type Db } from "@paperclipai/db";
import { describeEmbeddedPostgres, nativeRestartFixture } from "./helpers/native-restart.js";
import { startRecoveryPostgres } from "./helpers/recovery-postgres.js";
import { connectSyntheticRunner } from "./helpers/synthetic-prp-runner.js";
import { createLocalAgentJwt } from "../agent-auth-jwt.js";
import { actorMiddleware } from "../middleware/auth.js";
import { errorHandler } from "../middleware/index.js";
import { DurablePrpControlPlane } from "../vendor/paperclip-runner/index.js";
import { encryptNativeRunnerCheckpointParts, registerNativeRunnerCheckpoint } from "../services/native-runtime/native-runner-checkpoint.js";
import { giveUpPlace, settleAcceptanceLeftOpen } from "../services/open-steering-acceptance.fork.js";
import { deliverSteeredMessage } from "../services/queued-comment-steering.js";
import { initializeRunIdentity, reserveSteeredIdentity } from "../services/run-identity.js";

type Answer = { message: string; code?: string };
const codex = (error: unknown) => `Codex turn steer failed: Codex turn/steer failed: ${typeof error === "string" ? error : JSON.stringify(error)}`;
const pi = (message: string) => codex({ code: -32600, message });

describe("a steered message in the run's journal", () => {
  let database: Awaited<ReturnType<typeof startRecoveryPostgres>>, db: Db;
  beforeAll(async () => {
    vi.stubEnv("PAPERCLIP_AGENT_JWT_SECRET", randomUUID());
    vi.stubEnv("PAPERCLIP_SECRETS_MASTER_KEY", "a".repeat(64));
    database = await startRecoveryPostgres("steer-journal-");
    db = createDb(database.connectionString) as unknown as Db;
  }, 120_000);
  afterAll(async () => { vi.unstubAllEnvs(); await database?.cleanup(); });

  /** Anna's run, with Ben's message in its place there. The sender recorded its attempt, and has lost the run since. */
  async function anna(provider: string) {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), runId = randomUUID(), messageId = randomUUID(), sessionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Journal", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Reader", adapterType: "paperclip_runner", status: "active" });
    await db.insert(issues).values({ id: issueId, companyId, title: "Check March", status: "in_progress", assigneeAgentId: agentId, responsibleUserId: "anna" });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native", nativeIssueId: issueId, nativeSessionId: sessionId,
      runnerInstanceId: sessionId, contextSnapshot: { issueId }, runnerProfileJson: { nativeExecutionInput: { provider: { kind: provider } } },
      resultJson: { automaticSteeringSends: [{ attemptId: randomUUID(), queueId: randomUUID(), commentId: messageId, ownerBootId: randomUUID(), ownerGeneration: 1,
        turnId: "turn-1", state: "pending", recordedAt: new Date().toISOString() }] } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await initializeRunIdentity(db, { companyId, runId, issueId, messageIds: [], responsibleUserId: "anna", cause: "instruction" });
    await db.insert(issueComments).values({ id: messageId, companyId, issueId, authorType: "user", authorUserId: "ben", body: "And April, please." });
    const place = { companyId, runId, issueId, messageId };
    const context = (await reserveSteeredIdentity(db, place))!;
    const app = express().use(actorMiddleware(db, { deploymentMode: "authenticated", resolveSession: async () => null }));
    app.get("/actor", (req, res) => { res.json(req.actor); });
    app.use(errorHandler);
    const token = createLocalAgentJwt(agentId, companyId, "paperclip_runner", runId, "anna")!;
    return { runId, context, place,
      /** The journal's commands. `thrownOut`: it has lost earlier ones. */
      async journal(steer: Answer | null, thrownOut = false) {
        const command = (controllerSeq: number, rest: object) => [`command:${controllerSeq}`, JSON.stringify({ controllerSeq, ...rest })] as const;
        const parts = await encryptNativeRunnerCheckpointParts({ companyId, issueId, runId }, new Map([
          ["header", JSON.stringify({ schema: "paperclip.runner.controller-checkpoint.v2", state: thrownOut ? { compactedThroughControllerSeq: 40 } : {} })],
          command(41, { type: "turn.start", status: "completed", payload: {}, result: null }),
          ...(steer ? [command(42, { type: "turn.steer", status: "failed", payload: { correlationId: messageId, providerTurnId: "turn-1" },
            result: { status: "failed", result: { code: "command_execution_failed", ...steer } } })] : []),
        ]));
        await db.insert(nativeRunnerCheckpoints).values(parts.map(({ part, material }) => ({ companyId, issueId, runId, part, material })));
      },
      /** Whose call of the agent the server takes it for. */
      asks: async () => { const { status, body } = await request(app).get("/actor").set("Authorization", `Bearer ${token}`);
        return status === 200 ? body.onBehalfOfUserId as string : body.details?.code as string; },
      placeIs: async () => (await db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.cause, "steering"))))[0]!.status };
  }

  const NOT_TAKEN: [string, Answer][] = [
    ["codex", { message: codex({ code: -32600, message: "expected active turn id" }) }],
    ["codex", { message: codex(`{"code":-32600,"message":"${"x".repeat(5_000)}…[truncated]`) }],
    ["codex", { message: "Codex turn steer failed: Codex has no active provider turn" }],
    ["codex", { message: "Codex provider session is closed" }],
    ["codex", { message: "Codex provider has not been prepared" }],
    ["codex", { message: "Codex provider session requires explicit reconciliation and a fresh session" }],
    ["codex", { message: "Codex does not expose queued follow-up through turn.steer" }],
    ["opencode", { message: codex({ code: -32601, message: "Method not found" }) }],
    ["acpx", { message: "turn.steer named a stale or inactive turn" }],
    ["acpx", { message: "ACPX provider is not prepared" }],
    ["acpx", { message: "ACPX turn control failed: ACPX turn control violates its bounded contract" }],
    ["pi_rpc", { message: pi("pi_steer_not_delivered: Pi is compacting this conversation; the message waits for the next turn") }],
    ["pi_rpc", { message: pi("Pi steering refers to a stale or inactive turn") }],
    ["pi_rpc", { message: pi("Pi steering refused: a person's Stop is ending this turn") }],
    ["pi_rpc", { message: pi("Pi steering raced the turn end; not delivered") }],
    ["pi_rpc", { message: pi("Pi thread is not open") }],
    ["pi_rpc", { message: pi("Pi steering accepts text input only") }],
  ];
  const CAN_BE_TAKEN: [string, Answer][] = [
    ["codex", { message: "Codex turn steer failed: Codex turn/steer response timed out" }],
    ["codex", { message: `Codex turn steer failed: Codex turn/steer response timed out stderrTail="Codex turn/steer failed: {\\"code\\":1}"` }],
    ["codex", { message: "Codex turn steer failed: Provider turn/steer exceeded its bounded response deadline" }],
    ["codex", { message: "Codex turn steer failed: Codex turn/steer process exited before responding (exitCode=Some(1), signal=None)" }],
    ["codex", { message: "Codex turn steer failed: Codex turn/steer returned an invalid error response" }],
    ["codex", { message: "Codex turn steer failed: Broken pipe (os error 32)" }],
    ["codex", { code: "execution_indeterminate", message: "turn.steer was not executed twice" }],
    ["acpx", { message: "turn.steer is duplicate or exceeds the turn control limit" }],
    ["pi_rpc", { message: pi("the connection to the model broke") }],
    ["pi_rpc", { message: pi("Pi steering raced the turn end; delivery uncertain") }],
    ["pi_rpc", { message: pi("Pi failed at 'why do I see pi_steer_not_delivered?'") }],
  ];
  it.each([["serves the run's person when the message was not taken", NOT_TAKEN, "anna", "rejected"],
    ["serves nobody when the model can have the message", CAN_BE_TAKEN, "run_identity_reconciling", "pending"]] as const)("%s", async (_name, answers, person, place) => {
    const served = await Promise.all(answers.map(async ([provider, answer]) => {
      const run = await anna(provider);
      await run.journal(answer);
      return [provider, answer.message, await run.asks(), await run.placeIs()];
    }));
    expect(served).toEqual(answers.map(([provider, { message }]) => [provider, message, person, place]));
  }, 60_000);

  it("counts a message that isn't in the whole journal as never sent", async () => {
    const run = await anna("pi_rpc");
    await run.journal(null);
    expect(await settleAcceptanceLeftOpen(db, run.runId)).toBeNull();
    expect([await run.placeIs(), await run.asks()]).toEqual(["rejected", "anna"]);
  }, 60_000);

  it("sends nothing again that an earlier call can have sent, and leaves that message its place", async () => {
    const run = await anna("pi_rpc");
    await run.journal(null, true);
    // The next call finds the place that the first one made. Nothing but the place is on record.
    await db.update(heartbeatRuns).set({ resultJson: {} }).where(eq(heartbeatRuns.id, run.runId));
    const again = (await reserveSteeredIdentity(db, run.place))!;
    await expect(deliverSteeredMessage(db, { companyId: run.place.companyId, runId: run.runId, messageId: run.place.messageId, message: "And April, please.", identity: again }))
      .rejects.toMatchObject({ code: "steering_timeout", final: true });
    await giveUpPlace(db, again);
    expect(await run.placeIs()).toBe("pending");
    await giveUpPlace(db, run.context);
    expect(await run.placeIs(), "the call that made the place, and has sent nothing").toBe("rejected");
  }, 60_000);
});

describeEmbeddedPostgres("a steered message in a full journal", () => {
  const fixture = nativeRestartFixture();

  // The journal keeps the latest 500 commands; every answer to a tool is one. The control plane, its Runner connection and its saves are real.
  it("counts as open, not as never sent, once the journal has thrown it out", async () => {
    const { db, runId, issueId, native } = await fixture.seedRun("STEER");
    const { companyId, successor, runtimeRoot } = fixture.current;
    const boot = { controllerBootId: successor.bootId, controllerGeneration: 1, leaseOwner: randomUUID(), leaseExpiresAt: new Date(Date.now() + 300_000) };
    await db.update(nativeRunFinalizations).set(boot).where(eq(nativeRunFinalizations.runId, runId));
    const messageId = randomUUID();
    await initializeRunIdentity(db, { companyId, runId, issueId, messageIds: [], responsibleUserId: "anna", cause: "instruction" });
    await db.insert(issueComments).values({ id: messageId, companyId, issueId, authorType: "user", authorUserId: "ben", body: "And April, please." });
    await reserveSteeredIdentity(db, { companyId, runId, issueId, messageId });
    await db.update(heartbeatRuns).set({ resultJson: { automaticSteeringSends: [{ attemptId: randomUUID(), queueId: randomUUID(), commentId: messageId,
      ownerBootId: randomUUID(), ownerGeneration: 1, turnId: native.turnId, state: "pending", recordedAt: new Date().toISOString() }] } }).where(eq(heartbeatRuns.id, runId));
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));

    const identity = { runnerInstanceId: native.runnerInstanceId, environmentLeaseId: native.environmentLeaseId, runId,
      normalizedSessionId: native.normalizedSessionId, turnId: native.turnId, itemId: native.itemId };
    const build = { version: "fixture", digest: `sha256:${"a".repeat(64)}` };
    const controller = new DurablePrpControlPlane({ identity, expectedRunnerVersion: build.version, expectedRunnerDigest: build.digest, stateDirectory: `${runtimeRoot}/${runId}` });
    const place = async () => (await db.select().from(runIdentityContexts).where(and(eq(runIdentityContexts.runId, runId), eq(runIdentityContexts.cause, "steering"))))[0]!.status;
    try {
      await registerNativeRunnerCheckpoint({ db, authority: controller, bootId: successor.bootId, binding: { companyId, issueId, runId }, authorityRunId: runId });
      await controller.start();
      const runner = await connectSyntheticRunner(controller.connectUrl, controller.issueBootstrapTicket(), identity, build);
      const settled = (commandId: string) => expect.poll(() => controller.commandOutcome(commandId)?.status, { timeout: 5_000, interval: 5 }).not.toBe("pending");
      const steer = controller.queueCommand("turn.steer", { text: "And April, please.", turnId: native.turnId, providerTurnId: native.turnId, correlationId: messageId }, undefined, true);
      const { commandId, controllerSeq } = (await runner.nextCommand()).payload as { commandId: string; controllerSeq: number };
      runner.send({ protocol: "paperclip.runner", version: 1, kind: "command_result", payload: { commandId, commandType: "turn.steer", controllerSeq, status: "failed",
        result: { code: "command_execution_failed", message: "Codex turn steer failed: Codex turn/steer response timed out" } } });
      await settled(steer.commandId);
      for (let index = 0; index < 500; index++) {
        const { commandId } = controller.queueCommand("request.resolve", { requestId: `request-${index}`, turnId: native.turnId, resolution: { action: "decline" } }, undefined, true);
        runner.answer(await runner.nextCommand(), { status: "resolved" });
        await settled(commandId);
      }
      await controller.flushCheckpoint();
      expect(controller.store.state.commands.some(command => command.type === "turn.steer"), "thrown out").toBe(false);
      runner.close();
    } finally { await controller.stop(); }
    expect(await settleAcceptanceLeftOpen(db, runId), "the next owner").not.toBeNull();
    expect(await place()).toBe("pending");
  }, 120_000);
});
