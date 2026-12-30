// test-budget:allow-standalone-db: fork-only cases for messages that joined a chat turn whose answer is not saved yet; they need two servers' pools on one database.
import { randomUUID } from "node:crypto";
import { and, asc, eq, sql } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it, vi } from "vitest";
import { activityLog, agents, agentWakeupRequests, companies, controllerInstances, createDb, heartbeatRunEvents, heartbeatRuns, issueComments, issues, nativeRunFinalizations } from "@paperclipai/db";
import { createWakeQueue } from "../modules/wake-queue/index.js";
import { registerControllerInstanceDb, resetControllerInstanceLeaseForTests } from "../services/controller-instance-lease.js";
import { recordRunPresentationDecision } from "../services/heartbeat/run-completion.js";
import { recoveryService } from "../services/recovery/service.js";
import { releaseUncoveredSteeredWakes } from "../services/steered-wake-release.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// A person writes on while the agent works: PEAS and LEEKS join the turn that BEANS opened, ROSES waits. Between the turn's end and the saving of his answer
// another server sweeps the chat's lock and passes over the saved messages. "Not saved yet" is not "not answered". Real PostgreSQL, the real sweep, release and
// proof that a server lives; the test plays the turn's own server (it saves the answer, then releases the chat) and lets each turn that was started end well.
const support = await getEmbeddedPostgresTestSupport();
describe.skipIf(!support.supported)("messages that joined a chat turn whose answer is not saved yet", () => {
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>, db: ReturnType<typeof createDb>, other: ReturnType<typeof createDb>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("answer-not-saved-");
    db = createDb(temporary.connectionString); other = createDb(temporary.connectionString);
    vi.stubEnv("PAPERCLIP_CROSS_PROCESS_WORK", "true"); registerControllerInstanceDb(other);
  }, 120_000);
  afterAll(async () => { resetControllerInstanceLeaseForTests(); vi.unstubAllEnvs(); for (const pool of [db, other]) await pool?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  async function turnEnded(status: "succeeded" | "failed" = "succeeded") {
    const companyId = randomUUID(), agentId = randomUUID(), userId = "person", runId = randomUUID(), server = randomUUID(), began = Date.now() - 300_000, names = new Map<string, string>();
    const at = (seconds: number) => new Date(began + seconds * 1_000);
    await db.insert(companies).values({ id: companyId, name: "Garden", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values({ id: agentId, companyId, name: "Gardener", status: "running", adapterType: "process" });
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId, conversationAgentId: agentId, conversationUserId: userId,
      conversationState: "active" }).returning();
    const issueId = issue!.id;
    const say = async (name: string, second: number, wakeStatus?: string) => {
      const [message] = await db.insert(issueComments).values({ companyId, issueId, authorType: "user", authorUserId: userId, body: name, createdAt: at(second), updatedAt: at(second) }).returning();
      names.set(message!.id, name); names.set(name, message!.id);
      if (!wakeStatus) return null;
      const [wake] = await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual", reason: "issue_commented", status: wakeStatus, requestedAt: at(second),
        requestedByActorType: "user", requestedByActorId: userId, idempotencyKey: `conversation-comment:${message!.id}`, payload: { issueId, commentId: message!.id, _paperclipWakeContext: {
          issueId, taskId: issueId, source: "issue.comment", wakeReason: "issue_commented", commentId: message!.id, wakeCommentId: message!.id, wakeCommentIds: [message!.id] } } }).returning();
      return wake!.id;
    };
    /** The messages enter the run's turn and are acknowledged. */
    const joins = async (run: string, wakes: Record<string, string | null>) => {
      const acks: Record<string, unknown> = {};
      for (const [index, [name, queueId]] of Object.entries(wakes).entries()) {
        const id = names.get(name)!;
        acks[id] = { status: "acknowledged", queueId, turnId: "turn-1", acknowledgedAt: at(60 + index).toISOString(), afterEventSeq: 10 };
        await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 11 + index, eventType: "item.started", sourceEventId: `${run}:${11 + index}`,
          payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:input:${id}`, payload: { kind: "userMessage" } } } });
      }
      await db.update(heartbeatRuns).set({ resultJson: sql`coalesce(${heartbeatRuns.resultJson}, '{}'::jsonb) || ${JSON.stringify({ queuedSteeringAcknowledgements: acks })}::jsonb` }).where(eq(heartbeatRuns.id, run));
    };
    /** The turn's own server saves its answers (each names the messages it answers) with the decision about them. */
    const saves = async (run: string, ...answers: string[][]) => {
      const receipts: Record<string, unknown> = {};
      for (const [index, answered] of answers.entries()) {
        const sourceEventId = `${run}:${50 + index}`, answerIds = answered.map(name => names.get(name)!);
        await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 50 + index, eventType: "item.completed", sourceEventId,
          payload: { prpEvent: { turnId: "turn-1", itemId: `turn-1:m${index}`, payload: { kind: "agentMessage", channel: "final", answers: answerIds } } } });
        const [reply] = await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: run, body: `About ${answered.join(" and ")}.` }).returning();
        receipts[index] = { commentId: reply!.id, questionCommentIds: answerIds, sourceEventId };
        if (index < answers.length - 1) continue;
        if (index) await db.update(heartbeatRuns).set({ resultJson: sql`${heartbeatRuns.resultJson} || ${JSON.stringify({ continuousReplies: receipts })}::jsonb` }).where(eq(heartbeatRuns.id, run));
        await recordRunPresentationDecision(db, { companyId, runId: run, issueId, decision: { chosenSource: "final_agent_message", commentAction: "create", commentId: reply!.id, sourceEventId } as never });
      }
      await db.insert(heartbeatRunEvents).values({ companyId, runId: run, agentId, seq: 60, eventType: "run.presentation.resolved", payload: {} });
    };
    const release = (pool: typeof db, run: string, input = {}) => createWakeQueue(pool, { resolveResponsibleUserId: async () => userId, resolveSessionBeforeForWakeup: async () => null,
      getRoutineEnv: async () => ({ routineId: null, env: null, responsibleUserId: null }), wakeAdmissionHelpers: {}, recovery: {} } as never)
      .releaseIssueExecution({ companyId, runId: run, now: new Date(), suppressImmediateRecovery: true, ...input });

    await say("beans", -30);
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status, runtimeMode: "native", nativeIssueId: issueId, createdAt: at(0), startedAt: at(0), finishedAt: at(120), contextSnapshot: {
      issueId, taskId: issueId, wakeCommentId: names.get("beans"), wakeCommentIds: [names.get("beans")], conversationSessionGeneration: issue!.conversationSessionGeneration } });
    await db.insert(controllerInstances).values({ bootId: server, processSpace: "the turn's own server", pid: 1, leaseExpiresAt: new Date(Date.now() + 60_000) });
    await db.insert(nativeRunFinalizations).values({ companyId, issueId, runId, phase: "committed", controllerBootId: server, controllerHostHash: "the turn's own server", controllerPid: 1,
      controllerProcessStartedAt: at(-60) });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issueId));
    await joins(runId, { peas: await say("peas", 30, "cancelled"), leeks: await say("leeks", 40, "cancelled") });
    // The opening has an answer of its own from before; these cases are about the messages that joined.
    await db.insert(issueComments).values({ companyId, issueId, authorType: "agent", authorAgentId: agentId, createdByRunId: runId, body: "Beans go north.", createdAt: at(20) });
    await say("roses", 110, "deferred_issue_execution");
    return { companyId, agentId, issueId, runId, names, joins, savesIn: saves, release, saves: (...answers: string[][]) => saves(runId, ...answers), ownEnd: () => release(db, runId),
      serverDies: () => db.update(controllerInstances).set({ stoppedAt: new Date() }).where(eq(controllerInstances.bootId, server)),
      async otherServerPasses() {
        await recoveryService(other, { enqueueWakeup: vi.fn(), liveRunExecutions: new Set<string>() }).sweepStaleIssueLocks({ companyId, issueId });
        await release(other, runId, { resumeStrandedQueue: true });
      },
      /** Each started turn begins and ends well, until none is left: the messages that were done, in order. */
      async done() {
        const order: string[] = [];
        for (;;) {
          const [run] = await db.select().from(heartbeatRuns).where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.status, "queued"))).orderBy(asc(heartbeatRuns.createdAt)).limit(1);
          if (!run) return order;
          const name = names.get(String(run.contextSnapshot?.wakeCommentId))!;
          order.push(name);
          await db.update(heartbeatRuns).set({ status: "succeeded", startedAt: new Date(), finishedAt: new Date(), nativeIssueId: issueId, runtimeMode: "native", contextSnapshot: {
            ...run.contextSnapshot, conversationSessionGeneration: 0 } }).where(eq(heartbeatRuns.id, run.id));
          await saves(run.id, [name]);
          await release(db, run.id);
        }
      } };
  }

  it.each([["one answer", [["peas", "leeks"]]], ["an answer each", [["peas"], ["leeks"]]]])("are done once, however late it is saved: %s", async (_shape, answers) => {
    const turn = await turnEnded();
    await turn.otherServerPasses();
    expect(await turn.done(), "nothing starts beside the end of the turn").toEqual([]);
    await turn.otherServerPasses(); await turn.saves(...answers); await turn.ownEnd();
    expect(await turn.done()).toEqual(["roses"]);
  }, 60_000);

  it("come back once when he left one out, and not when another turn has answered it since", async () => {
    const turn = await turnEnded();
    await turn.otherServerPasses(); await turn.saves(["peas"]); await turn.ownEnd();
    expect(await turn.done()).toEqual(["leeks", "roses"]);

    const paused = await turnEnded(), { companyId, agentId, issueId } = paused, later = randomUUID();
    await db.update(agents).set({ status: "paused" }).where(eq(agents.id, agentId));
    await paused.saves(["peas"]); await paused.ownEnd();
    await db.insert(heartbeatRuns).values({ id: later, companyId, agentId, status: "succeeded", runtimeMode: "native", nativeIssueId: issueId, startedAt: new Date(), finishedAt: new Date(),
      contextSnapshot: { issueId, conversationSessionGeneration: 0 } });
    await paused.joins(later, { leeks: null }); await paused.savesIn(later, ["leeks"]);
    await db.update(agents).set({ status: "running" }).where(eq(agents.id, agentId));
    await paused.release(db, later);
    expect(await paused.done()).toEqual(["roses"]);
  }, 60_000);

  it.each(["the answer could not be saved", "the server died before it saved the answer", "the turn fell"])("are heard once when %s", async why => {
    const turn = await turnEnded(why === "the turn fell" ? "failed" : "succeeded");
    await turn.otherServerPasses();
    if (why.includes("died")) { await turn.serverDies(); await turn.otherServerPasses(); } else await turn.ownEnd();
    expect(await turn.done()).toEqual(["peas", "leeks", "roses"]);
  }, 60_000);

  it("don't start when they were given back too early and he has answered them since, unless the person changed one", async () => {
    const turn = await turnEnded();
    expect(await releaseUncoveredSteeredWakes(other, turn)).toHaveLength(2);
    await turn.saves(["peas", "leeks"]);
    await db.insert(activityLog).values({ companyId: turn.companyId, actorType: "user", actorId: "person", action: "issue.queued_comment_edited", entityType: "issue", entityId: turn.issueId,
      details: { commentId: turn.names.get("leeks") } });
    await turn.ownEnd();
    expect(await turn.done()).toEqual(["leeks", "roses"]);
  }, 60_000);
});
