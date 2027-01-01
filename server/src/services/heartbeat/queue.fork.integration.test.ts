import { randomUUID } from "node:crypto";
import { mkdir, mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { createNativeSessionBackend, parseNativeExecutionInput } from "../../vendor/paperclip-runner/index.js";
import { prepareNativeHeartbeatRun } from "../native-runtime/prepare-native-run.js";
import { buildNativeCompletionContract } from "../native-runtime/completion-contracts.js";
import { cancelNativeSession, executePaperclipNativeSession, getNativeSessionSteeringState } from "../native-runtime/native-session-executor.js";
import {
  activityLog, authUsers, agents, agentTaskSessions, agentWakeupRequests, companies, completionContracts, createDb,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations,
} from "@paperclipai/db";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { heartbeatService } from "../heartbeat.js";
import { subscribeCompanyLiveEvents } from "../live-events.js";
import { withQueuedCommentIdsInWakePayload } from "../issue-queued-comment-queue.js";
import { prepareConversationTurn } from "../agent-conversations.js";
import { instanceSettingsService } from "../instance-settings.js";
import { currentControllerBootId } from "../controller-process-identity.js";
import { automaticSteeringInput } from "../../modules/wake-queue/adapters/automatic-comment-steering.js";
import { createAutomaticQueuedCommentSteering, createBoardQueuedCommentSteering, readBoardQueuedComments } from "../../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { closeProcessRunAdmission } from "./run-admission.js";

describe("heartbeat queue database wiring", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  let heartbeat: ReturnType<typeof heartbeatService>;
  const previousSplit = process.env.PAPERCLIP_CROSS_PROCESS_WORK;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-heartbeat-queue-module");
    db = createDb(database.connectionString);
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
    // This isolated worker admits wakes but never launches a provider for the resulting queued runs.
    closeProcessRunAdmission();
    heartbeat = heartbeatService(db);
    await instanceSettingsService(db).updateExperimental({ enableAgentChat: true });
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => {
    if (previousSplit === undefined) delete process.env.PAPERCLIP_CROSS_PROCESS_WORK;
    else process.env.PAPERCLIP_CROSS_PROCESS_WORK = previousSplit;
    await db?.$client.end();
    await database?.cleanup();
  });

  async function waitingConversationFixture() {
    const [user] = await db.insert(authUsers).values({ id: "queue-conversation-owner", name: "Owner",
      email: "queue-owner@paperclip.test", createdAt: new Date(), updatedAt: new Date() })
      .onConflictDoUpdate({ target: authUsers.id, set: { name: "Owner" } }).returning();
    const [company] = await db.insert(companies).values({ name: "Waiting conversation", issuePrefix: `W${randomUUID().slice(0, 8)}` }).returning();
    const [agent] = await db.insert(agents).values({ companyId: company.id, name: "Chat agent", status: "idle", adapterType: "process" }).returning();
    const [issue] = await db.insert(issues).values({ companyId: company.id, title: "Waiting for input",
      assigneeAgentId: agent.id, responsibleUserId: user.id, conversationAgentId: agent.id,
      conversationUserId: user.id, conversationState: "waiting", status: "in_review" }).returning();
    return { user, company, agent, issue };
  }

  it.each(["agent", "self", "person", "unavailable", "stopped", "reset", "fresh", "closing", "chat-disabled", "chat-enabled",
    "system", "notice", "presentation", "completion", "stage", "unsupported"] as const)(
    "automatically steers committed comments through the existing ACK path (%s)", async scenario => {
      const f = await waitingConversationFixture();
      const [recipient] = await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "pi_rpc", sessionContinuity: "continuous" } })
        .where(eq(agents.id, f.agent.id)).returning();
      const [sender] = await db.insert(agents).values({ companyId: f.company.id, name: "Agent A", status: "idle", adapterType: "process" }).returning();
      await db.update(issues).set({ conversationAgentId: scenario.startsWith("chat-") ? recipient.id : null,
        conversationUserId: scenario.startsWith("chat-") ? f.user.id : null,
        conversationState: scenario.startsWith("chat-") ? "active" : null, status: "in_progress" }).where(eq(issues.id, f.issue.id));
      const [run] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: recipient.id, nativeIssueId: f.issue.id,
        status: "running", startedAt: new Date(), runnerProfileJson: { nativeExecutionInput: { provider: { kind: "pi_rpc" } } },
        runtimeMode: scenario === "unsupported" ? "legacy" : "native", contextSnapshot: { issueId: f.issue.id },
        resultJson: scenario === "stopped" ? { personStop: { requestedAt: new Date().toISOString() } } : {},
      }).returning();
      const [issue] = await db.update(issues).set({ executionRunId: run.id }).where(eq(issues.id, f.issue.id)).returning();
      const person = scenario === "person";
      const actorId = person ? f.user.id : scenario === "self" ? recipient.id : sender.id;
      const [comment] = await db.insert(issueComments).values({ companyId: f.company.id, issueId: f.issue.id,
        authorType: scenario === "system" ? "system" : person ? "user" : "agent",
        authorAgentId: person ? null : actorId, authorUserId: person ? actorId : null,
        body: scenario === "reset" ? "/new" : "Please use this update in your current run.",
        ...(scenario === "notice" ? { presentation: { kind: "system_notice" as const, tone: "info" as const, detailsDefaultOpen: false } } : {}),
        ...(scenario === "presentation" ? { metadata: { version: 1 as const, authorizationReason: "allow_chat_run_presentation", sections: [] } } : {}),
      }).returning();
      const flag = process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      if (scenario === "chat-enabled") process.env.PAPERCLIP_AGENT_CHAT_STEERING = "true";
      else delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      try {
        const turnId = "automatic-comment-turn";
        const target = { companyId: f.company.id, agentId: recipient.id, runId: run.id };
        if (scenario !== "unsupported") {
          await db.insert(nativeRunFinalizations).values({ companyId: f.company.id, issueId: f.issue.id, runId: run.id,
            phase: "executing", controllerBootId: currentControllerBootId(), controllerGeneration: 0,
            leaseExpiresAt: new Date(Date.now() + 60_000) });
          // A person and an agent in a default-off chat have no unannounced-turn fallback.
          if (!person && scenario !== "chat-disabled" && scenario !== "unavailable" && scenario !== "closing") {
            // Re-drive a recorded provider ACK. Even ineligible messages get the same receipt:
            // only the queue's own policy may decide which messages reach the delivery path.
            await db.insert(heartbeatRunEvents).values([
              { ...target, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId } } },
              { ...target, seq: 2, eventType: "item.completed", sourceEventId: `ack-${comment.id}`,
                payload: { prpEvent: { turnId, itemId: `item:steer:${comment.id}`, payload: { kind: "steering_acknowledgement" } } } },
            ]);
          }
        }
        await heartbeat.wakeup(recipient.id, { source: "on_demand",
          reason: scenario === "completion" ? "issue_children_completed" : scenario === "stage" ? "execution_review_requested" : "issue_commented",
          requestedByActorType: person ? "user" : "agent", requestedByActorId: actorId,
          payload: { issueId: f.issue.id, commentId: comment.id },
          contextSnapshot: { issueId: f.issue.id, wakeCommentId: comment.id, wakeCommentIds: [comment.id],
            ...(scenario === "fresh" ? { forceFreshSession: true } : {}) },
        });
        const expected = scenario === "agent" || scenario === "chat-enabled";
        const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, recipient.id));
        expect(wakes).toHaveLength(1);
        expect(wakes[0].status).toBe(expected ? "cancelled" : "deferred_issue_execution");
        if (scenario === "closing") {
          // A real turn ends after the board offers this queued message but before dispatch takes the lock.
          const actor = { actorType: "agent" as const, actorId, agentId: sender.id, runId: null, agentApiKeyId: null };
          await db.insert(heartbeatRunEvents).values({ ...target, seq: 1, eventType: "turn.started", payload: { prpEvent: { turnId } } });
          const board = await readBoardQueuedComments({ executor: db, issue, activeRun: run, actor });
          expect(board.steeringDisposition).toBe("available");
          await db.insert(heartbeatRunEvents).values({ ...target, seq: 2, eventType: "turn.completed", payload: { prpEvent: { turnId } } });
          await expect(createAutomaticQueuedCommentSteering(db)(automaticSteeringInput({
            issue, actor, queueId: wakes[0].id, revision: board.revision, targetRunId: run.id, commentId: comment.id,
          }))).rejects.toMatchObject({ name: "NativeSessionSteeringError", code: "steering_temporarily_unavailable" });
          const [pending] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, wakes[0].id));
          expect(pending.status).toBe("deferred_issue_execution");
        }
        if (person || scenario === "chat-disabled") {
          // Exercise the single-controller gate too. Even with the legacy fallback offered,
          // these messages must be refused before the provider is asked for a receipt.
          process.env.PAPERCLIP_CROSS_PROCESS_WORK = "false";
          const actor = { actorType: person ? "user" as const : "agent" as const, actorId,
            agentId: person ? null : sender.id, runId: null, agentApiKeyId: null };
          const board = await readBoardQueuedComments({ executor: db, issue, activeRun: run, actor });
          const steer = createBoardQueuedCommentSteering(db, { requireQueueHead: true, includeAnswersInQueueHead: true, allowLegacyAgentTurn: true });
          const request = automaticSteeringInput({ issue, actor, queueId: board.queueId!, revision: board.revision,
            targetRunId: run.id, commentId: comment.id });
          await expect(steer(request)).rejects.toMatchObject({ code: "steering_temporarily_unavailable",
            name: "QueuedCommentMutationError" });
          if (!person) {
            // Enabling chat steering takes this very message past that gate, up to the unattached native session.
            process.env.PAPERCLIP_AGENT_CHAT_STEERING = "true";
            await expect(steer(request)).rejects.toMatchObject({ code: "steering_temporarily_unavailable",
              name: "NativeSessionSteeringError" });
          }
        }
        const [saved] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, run.id));
        const sends = saved.resultJson?.automaticSteeringSends ?? [];
        expect(sends).toEqual(expected ? [expect.objectContaining({ commentId: comment.id, turnId, state: "acknowledged" })] : []);
        if (expected) {
          expect(saved.resultJson?.queuedSteeringAcknowledgements).toMatchObject({ [comment.id]: {
            status: "acknowledged", queueId: wakes[0].id, turnId: "automatic-comment-turn",
          } });
          expect(wakes.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
          expect(await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, recipient.id))).toHaveLength(1);
          const activities = await db.select().from(activityLog).where(and(eq(activityLog.companyId, f.company.id), eq(activityLog.action, "issue.queued_comment_steered")));
          expect(activities).toEqual([expect.objectContaining({ actorType: "agent", actorId })]);
          expect(await db.select().from(issueComments).where(eq(issueComments.issueId, f.issue.id))).toHaveLength(1);
        } else expect(saved.resultJson?.queuedSteeringAcknowledgements).toBeUndefined();
      } finally {
        process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
        if (flag === undefined) delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
        else process.env.PAPERCLIP_AGENT_CHAT_STEERING = flag;
      }
    });

  // Only the external app-server process is a fixture. The native executor, driver,
  // stdio transport and queue must agree on the id before any provider ACK exists.
  it.each(["agent", "chat-enabled"])("sends the comment id on first delivery to the provider (%s)", async scenario => {
    const { company, agent, user, issue } = await waitingConversationFixture();
    const companyId = company.id, agentId = agent.id, issueId = issue.id;
    const [sender] = await db.insert(agents).values({ companyId, name: "Sender", status: "idle", adapterType: "process" }).returning();
    await db.update(agents).set({ adapterType: "paperclip_runner", adapterConfig: { provider: "codex" } }).where(eq(agents.id, agentId));
    const [run] = await db.insert(heartbeatRuns).values({ companyId, agentId, nativeIssueId: issueId,
      status: "running", runtimeMode: "native", startedAt: new Date(), contextSnapshot: { issueId } }).returning();
    const runId = run.id;
    const chat = scenario === "chat-enabled";
    const [task] = await db.update(issues).set({ status: "in_progress", executionRunId: runId,
      conversationUserId: chat ? user.id : null, conversationAgentId: chat ? agentId : null,
      conversationState: chat ? "active" : null }).where(eq(issues.id, issueId)).returning();
    const native = await prepareNativeHeartbeatRun({ db, run, issue: task, environmentLeaseId: randomUUID() });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "observed" });
    const [contract] = await db.select().from(completionContracts).where(eq(completionContracts.issueId, issueId));
    const root = await mkdtemp(join(tmpdir(), "queue-provider-"));
    const flag = process.env.PAPERCLIP_AGENT_CHAT_STEERING;
    process.env.PAPERCLIP_CROSS_PROCESS_WORK = "false";
    if (chat) process.env.PAPERCLIP_AGENT_CHAT_STEERING = "true";
    else delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
    try {
      const cwd = join(root, "workspace");
      const home = join(root, "home");
      await Promise.all([mkdir(cwd), mkdir(home)]);
      await writeFile(join(root, "codex"), `#!${process.execPath}
const { appendFileSync } = require("node:fs");
const send = message => console.log(JSON.stringify(message));
const threadId = "queue-thread", turn = { id: "queue-turn", status: "inProgress", items: [] };
require("node:readline").createInterface({ input: process.stdin }).on("line", line => {
  const { id, method, params } = JSON.parse(line);
  if (id == null) return;
  const reply = result => send({ id, result });
  if (method === "initialize") return reply({ userAgent: "codex-cli/0.132.0", codexHome: process.env.CODEX_HOME, platformFamily: "unix", platformOs: "linux" });
  if (method === "thread/start") return reply({ thread: { id: threadId, sessionId: threadId, modelProvider: "openai",
    cwd: process.cwd(), turns: [], activePermissionProfile: { id: params.permissions } },
    model: "test-model", modelProvider: "openai", cwd: process.cwd(), sandbox: { type: "workspaceWrite" },
    approvalPolicy: params.approvalPolicy, instructionSources: [] });
  if (method === "thread/goal/get") return reply({ goal: null });
  if (method === "turn/start") {
    reply({ turn });
    return send({ method: "turn/started", params: { threadId, turn } });
  }
  if (method === "turn/steer") {
    appendFileSync("steers", params.correlationId + "\\n");
    return reply({ turnId: params.expectedTurnId });
  }
  if (method === "turn/interrupt") {
    reply({});
    return send({ method: "turn/completed", params: { threadId, turn: { ...turn, status: "interrupted" } } });
  }
  send({ id, error: { code: -32601, message: "Unsupported method: " + method } });
});
`, { mode: 0o700 });
      const execution = parseNativeExecutionInput({
        schema: "paperclip.native-execution-input.v1", binding: { companyId, agentId, issueId, runId, executionWorkspaceId: runId },
        provider: { kind: "codex", model: "test-model" },
        task: { identifier: issueId, title: task.title, description: null, prompt: "Start the task.", workMode: "standard" },
        workspace: { cwd, repoUrl: null, repoRef: null, branchName: null },
        session: { normalizedSessionId: native.normalizedSessionId, driverKind: "codex_app_server", protocolVersion: 1,
          lifecyclePolicy: { mode: "per_turn", idleTimeoutMs: null } },
        completionContract: { id: contract.id, sha256: contract.canonicalSha256, schemaVersion: "paperclip.completion-contract.v1",
          contract: buildNativeCompletionContract(task, { revision: contract.revision }) },
        interactionResponses: [], credentialBindings: [],
      });
      const backend = createNativeSessionBackend(execution, { runnerInstanceId: native.runnerInstanceId,
        environment: { PATH: root, HOME: home, CODEX_HOME: home } });
      const running = executePaperclipNativeSession({ db, execution, backend, runnerInstanceId: native.runnerInstanceId,
        turnTimeoutMs: 20_000 }).then(() => new Error("Provider exited before delivery"), (err: unknown) => err);
      try {
        await Promise.race([
          expect.poll(async () => (await getNativeSessionSteeringState(runId)).activeTurnId, { timeout: 10_000 }).toBe("queue-turn"),
          running.then(error => { throw error; }),
        ]);
        const [comment] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent",
          authorAgentId: sender.id, body: "Please use this update in your current run." }).returning();
        await heartbeat.wakeup(agentId, { source: "on_demand", reason: "issue_commented",
          requestedByActorType: "agent", requestedByActorId: sender.id, payload: { issueId, commentId: comment.id },
          contextSnapshot: { issueId, wakeCommentId: comment.id, wakeCommentIds: [comment.id] } });
        expect((await readFile(join(cwd, "steers"), "utf8")).trim().split("\n")).toEqual([comment.id]);
        const savedRuns = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, agentId));
        expect(savedRuns).toHaveLength(1);
        const [saved] = savedRuns;
        const activities = await db.select().from(activityLog).where(and(eq(activityLog.companyId, companyId),
          eq(activityLog.action, "issue.queued_comment_steered")));
        expect(activities).toMatchObject([{ actorType: "agent", actorId: sender.id, details: { commentId: comment.id } }]);
        expect(await db.select().from(issueComments).where(eq(issueComments.issueId, issueId))).toHaveLength(1);
        const wakes = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.agentId, agentId));
        expect(wakes).toMatchObject([{ status: "cancelled" }]);
        expect(saved.resultJson?.queuedSteeringAcknowledgements).toMatchObject({
          [comment.id]: { status: "acknowledged", queueId: wakes[0].id, turnId: "queue-turn" },
        });
      } finally {
        try { await cancelNativeSession(runId, "End provider fixture"); }
        finally { await running; }
      }
    } finally {
      process.env.PAPERCLIP_CROSS_PROCESS_WORK = "true";
      if (flag === undefined) delete process.env.PAPERCLIP_AGENT_CHAT_STEERING;
      else process.env.PAPERCLIP_AGENT_CHAT_STEERING = flag;
      await rm(root, { recursive: true, force: true });
    }
  }, 45_000);

  // FIFO admission: real issue locking, receipt adoption and stock release on disposable PostgreSQL.
  async function fifoFixture(bodies: string[]) {
    const f = await waitingConversationFixture();
    await db.update(issues).set({ conversationState: "active", status: "in_progress" }).where(eq(issues.id, f.issue.id));
    // The old run has just ended; there is no running/queued successor and no
    // release worker left to promote the messages that arrived during it.
    const [previous] = await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.agent.id,
      status: "succeeded", invocationSource: "on_demand", startedAt: new Date(Date.now() - 60_000),
      finishedAt: new Date(Date.now() - 1_000), contextSnapshot: { issueId: f.issue.id } }).returning();
    const startedAt = Date.now() - (bodies.length - 1) * 5_000;
    const comments = await db.insert(issueComments).values(bodies.map((body, index) => ({
      companyId: f.company.id, issueId: f.issue.id, authorType: "user" as const, authorUserId: f.user.id,
      body, createdAt: new Date(startedAt + index * 5_000),
    }))).returning();
    async function defer(index: number) {
      const comment = comments[index]!;
      const [wake] = await db.insert(agentWakeupRequests).values({
        companyId: f.company.id, agentId: f.agent.id, source: "automation", triggerDetail: "system",
        reason: "issue_commented", status: "deferred_issue_execution", requestedAt: comment.createdAt,
        requestedByActorType: "user", requestedByActorId: f.user.id,
        payload: withQueuedCommentIdsInWakePayload({ issueId: f.issue.id,
          executionWait: { reason: "execution_recovery", message: "Old run was ending." },
          _paperclipWakeContext: { issueId: f.issue.id, wakeReason: "issue_commented",
            ...(comment.body === "/new" ? { forceFreshSession: true } : {}) } }, [comment.id]),
      }).returning();
      return wake;
    }
    function enqueue(index: number, receipt?: typeof agentWakeupRequests.$inferSelect) {
      const comment = comments[index]!;
      return heartbeat.wakeup(f.agent.id, {
        executionWaitRequestId: receipt?.id,
        source: "automation", triggerDetail: "system", reason: "issue_commented",
        requestedByActorType: "user", requestedByActorId: f.user.id,
        payload: { issueId: f.issue.id, commentId: comment.id },
        contextSnapshot: receipt?.payload?._paperclipWakeContext as Record<string, unknown> | undefined,
      });
    }
    async function complete(run: typeof heartbeatRuns.$inferSelect) {
      await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date() })
        .where(eq(heartbeatRuns.id, run.id));
      // Recover the completed owner's lock, then let the server drain and
      // publish the next wake. Observe the actual post-commit publication.
      const published: unknown[] = [];
      const unsubscribe = subscribeCompanyLiveEvents(f.company.id, event => {
        if (event.type === "heartbeat.run.queued") published.push(event.payload.runId);
      });
      try {
        await heartbeat.sweepStaleIssueLocks({ companyId: f.company.id, issueId: f.issue.id });
        await heartbeat.resumeDeferredExecutionReceipts({ companyId: f.company.id, onError(error) { throw error; } });
        const queued = (await runs()).filter(row => row.status === "queued");
        expect(published).toEqual(queued.map(row => row.id));
      } finally {
        unsubscribe();
      }
    }
    async function runs() {
      return (await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.agentId, f.agent.id))
        .orderBy(heartbeatRuns.createdAt)).filter(run => run.id !== previous.id);
    }
    return { ...f, comments, defer, enqueue, complete, runs };
  }

  it("FIFO admission: deferred /new precedes a question five seconds later and resets before its new-session answer", async () => {
    const f = await fifoFixture(["/new", "What session is this?"]);
    await db.insert(agentTaskSessions).values({ companyId: f.company.id, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: f.issue.id, sessionDisplayId: "OLD-session" });
    const old = await f.defer(0);
    expect(await f.enqueue(1)).toBeNull();
    let runs = await f.runs();
    expect(runs).toHaveLength(1);
    expect(runs[0].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[0].id], forceFreshSession: true });
    const prepared = await prepareConversationTurn(db, runs[0]);
    expect(prepared).toMatchObject({ reset: true, context: { conversationSessionGeneration: 1 } });
    expect(await db.select().from(agentTaskSessions).where(eq(agentTaskSessions.taskKey, f.issue.id))).toEqual([]);
    await db.insert(agentTaskSessions).values({ companyId: f.company.id, agentId: f.agent.id,
      adapterType: f.agent.adapterType, taskKey: f.issue.id, sessionDisplayId: "NEW-session" });
    await f.complete(runs[0]);
    runs = await f.runs();
    expect(runs).toHaveLength(2);
    expect(runs[1]).toMatchObject({ sessionIdBefore: "NEW-session", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await prepareConversationTurn(db, runs[1])).toMatchObject({ reset: false, context: { conversationSessionGeneration: 1 } });
    expect(await f.enqueue(0, old)).toBeNull();
    expect(await f.runs()).toHaveLength(2);
  });

  it("FIFO admission: two deferred messages and a new third run in arrival order once each", async () => {
    const f = await fifoFixture(["one", "two", "three"]);
    const first = await f.defer(0), second = await f.defer(1);
    expect(await f.enqueue(2)).toBeNull();
    for (let index = 0; index < 3; index++) {
      const runs = await f.runs();
      expect(runs).toHaveLength(index + 1);
      expect(runs[index].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[index].id] });
      await f.complete(runs[index]);
    }
    await f.enqueue(0, first); await f.enqueue(1, second);
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual(f.comments.map(comment => comment.id));
    const saved = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id));
    expect(saved.filter(wake => wake.status === "deferred_issue_execution")).toEqual([]);
  });

  it("FIFO admission: a resumed non-oldest receipt cannot overtake or self-block the oldest", async () => {
    const f = await fifoFixture(["one", "two"]);
    await f.defer(0); const second = await f.defer(1);
    expect(await f.enqueue(1, second)).toBeNull();
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual([f.comments[0].id]);
    const [retained] = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.id, second.id));
    expect(retained).toMatchObject({ status: "deferred_issue_execution", runId: null, requestedAt: second.requestedAt });
    await f.complete((await f.runs())[0]);
    expect((await f.runs()).map(run => run.contextSnapshot?.wakeCommentId)).toEqual(f.comments.map(comment => comment.id));
  });

  it("FIFO admission: no older deferred person input keeps direct admission unchanged", async () => {
    const f = await fifoFixture(["direct"]);
    const run = await f.enqueue(0);
    expect(run).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[0].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: a consumed stale deferred receipt does not hold new input", async () => {
    const f = await fifoFixture(["already read", "direct"]);
    await f.defer(0);
    await db.insert(heartbeatRuns).values({ companyId: f.company.id, agentId: f.agent.id,
      status: "succeeded", startedAt: new Date(), finishedAt: new Date(), invocationSource: "automation",
      contextSnapshot: { issueId: f.issue.id, wakeCommentIds: [f.comments[0].id] } });
    expect(await f.enqueue(1)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await f.runs()).toHaveLength(2);
  });

  it.each(["company", "issue", "agent"] as const)("FIFO admission: older receipt for another %s does not block direct input", async scope => {
    const f = await fifoFixture(["elsewhere", "direct"]);
    const saved = await f.defer(0);
    if (scope === "agent") {
      const [other] = await db.insert(agents).values({ companyId: f.company.id, name: "Other agent", adapterType: "process" }).returning();
      await db.update(agentWakeupRequests).set({ agentId: other.id }).where(eq(agentWakeupRequests.id, saved.id));
    } else if (scope === "issue") {
      const [other] = await db.insert(issues).values({ companyId: f.company.id, title: "Other issue", assigneeAgentId: f.agent.id }).returning();
      await db.update(agentWakeupRequests).set({ payload: { ...saved.payload, issueId: other.id } }).where(eq(agentWakeupRequests.id, saved.id));
    } else {
      const [other] = await db.insert(companies).values({ name: "Other company", issuePrefix: "OC" }).returning();
      await db.update(agentWakeupRequests).set({ companyId: other.id }).where(eq(agentWakeupRequests.id, saved.id));
    }
    expect(await f.enqueue(1)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[1].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: a newer deferred receipt does not block the incoming older receipt", async () => {
    const f = await fifoFixture(["older", "newer"]);
    const first = await f.defer(0); await f.defer(1);
    expect(await f.enqueue(0, first)).toMatchObject({ status: "queued", contextSnapshot: { wakeCommentIds: [f.comments[0].id] } });
    expect(await f.runs()).toHaveLength(1);
  });

  it("FIFO admission: concurrent arrivals promote the oldest only once", async () => {
    const f = await fifoFixture(["oldest", "new one", "new two"]);
    await f.defer(0);
    await Promise.all([f.enqueue(1), f.enqueue(2)]);
    const runs = await f.runs();
    expect(runs).toHaveLength(1);
    expect(runs[0].contextSnapshot).toMatchObject({ wakeCommentIds: [f.comments[0].id] });
    const pending = await db.select().from(agentWakeupRequests).where(eq(agentWakeupRequests.companyId, f.company.id));
    const queued = pending.filter(wake => wake.status === "deferred_issue_execution")
      .flatMap(wake => (wake.payload?._paperclipWakeContext as { wakeCommentIds: string[] }).wakeCommentIds);
    expect(queued.sort()).toEqual([f.comments[1].id, f.comments[2].id].sort());
  });
});
