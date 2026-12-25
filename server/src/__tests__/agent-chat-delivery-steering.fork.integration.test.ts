import { randomUUID } from "node:crypto";
import { afterAll, afterEach, beforeAll, describe, expect, it, vi } from "vitest";
import { eq, sql } from "drizzle-orm";
import { agents, agentWakeupRequests, companies, createDb, heartbeatRuns, issueComments, issues } from "@paperclipai/db";
import { createBoardQueuedCommentSteering, findAutomaticSteeringHead, readBoardQueuedComments } from "../modules/wake-queue/adapters/queued-comment-board-postgres.js";
import { automaticSteeringInput } from "../modules/wake-queue/adapters/automatic-comment-steering.js";
import { FIRST_TURN_QUEUED_INPUT_KEY, FIRST_TURN_QUEUED_INPUT_SCHEMA } from "../services/native-runtime/first-turn-queued-input.js";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "./helpers/embedded-postgres.js";

// An agent's own chat delivery default (runtimeConfig.heartbeat.chatDelivery) for every message into its chat, not only a
// person's Send: 'steer' and 'queue' apply to people, other agents and GitHub; 'interrupt' ends a reply only for a person's
// message, any other message is steered. With no default, the instance setting PAPERCLIP_AGENT_CHAT_STEERING decides as
// before. Real Postgres through the queue's own reads and the steering request the background worker sends; no live
// provider session exists, so a steer that clears every queue check is refused only by delivery
// ("steering_temporarily_unavailable"). What matters is which check refuses it. The worker steers only what the board
// offers (steerCommittedQueuedComment reads the board's steering disposition first), so "offered" is its gate too.
const support = await getEmbeddedPostgresTestSupport();
(support.supported ? describe : describe.skip)("an agent's chat delivery default for every message into its chat", () => {
  let db: ReturnType<typeof createDb>;
  let temporary: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  beforeAll(async () => {
    temporary = await startEmbeddedPostgresTestDatabase("agent-chat-delivery-steering-");
    db = createDb(temporary.connectionString);
  }, 120_000);
  afterEach(() => { vi.unstubAllEnvs(); });
  afterAll(async () => { await db?.$client.end({ timeout: 0 }); await temporary?.cleanup(); });

  /** A chat whose run a person's message woke and which has replied once; then a new message from `author` waits behind it. */
  async function seed(input: { runtimeConfig?: Record<string, unknown>; author: "person" | "agent"; adapterType?: string }) {
    const companyId = randomUUID(), agentId = randomUUID(), otherAgentId = randomUUID(), userId = "local-board", runId = randomUUID();
    const runCreatedAt = new Date(Date.now() - 300_000);
    const at = (ms: number) => new Date(runCreatedAt.getTime() + ms);
    await db.insert(companies).values({ id: companyId, name: "Delivery", issuePrefix: companyId.slice(0, 8) });
    await db.insert(agents).values([
      // A Runner agent: only a Runner agent carries its own chat delivery default (as for a person's Send).
      { id: agentId, companyId, name: "Coordinator", status: "running", adapterType: input.adapterType ?? "paperclip_runner", runtimeConfig: input.runtimeConfig ?? {} },
      { id: otherAgentId, companyId, name: "Helper", status: "idle", adapterType: "process" },
    ]);
    const [issue] = await db.insert(issues).values({ companyId, title: "Chat", status: "in_progress", assigneeAgentId: agentId,
      conversationAgentId: agentId, conversationUserId: userId, conversationState: "active" }).returning();
    const openingId = randomUUID(), messageId = randomUUID();
    await db.insert(issueComments).values({ id: openingId, companyId, issueId: issue!.id, authorType: "user", authorUserId: userId,
      body: "reply with ALPHA", createdAt: at(-200) });
    await db.insert(heartbeatRuns).values({ id: runId, companyId, agentId, status: "running", runtimeMode: "native",
      invocationSource: "on_demand", createdAt: runCreatedAt, startedAt: runCreatedAt,
      contextSnapshot: { issueId: issue!.id, taskId: issue!.id, wakeCommentId: openingId, wakeCommentIds: [openingId],
        [FIRST_TURN_QUEUED_INPUT_KEY]: { schema: FIRST_TURN_QUEUED_INPUT_SCHEMA, runId, wakeupRequestIds: [],
          commentIds: [], interactionIds: [], claimedAt: at(57_000).toISOString() } } });
    await db.update(issues).set({ executionRunId: runId }).where(eq(issues.id, issue!.id));
    await db.insert(issueComments).values({ companyId, issueId: issue!.id, authorType: "agent", authorAgentId: agentId,
      createdByRunId: runId, body: "ALPHA-answer", createdAt: at(80_000) });
    const person = input.author === "person";
    await db.insert(issueComments).values({ id: messageId, companyId, issueId: issue!.id, createdAt: at(90_000),
      ...(person ? { authorType: "user", authorUserId: userId, body: "reply with KIWI" }
        : { authorType: "agent", authorAgentId: otherAgentId, body: "KIWI from the helper" }) });
    await db.insert(agentWakeupRequests).values({ companyId, agentId, source: "on_demand", triggerDetail: "manual",
      reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: person ? "user" : "agent",
      requestedByActorId: person ? userId : otherAgentId, requestedAt: at(90_000), idempotencyKey: `conversation-comment:${messageId}`,
      payload: { issueId: issue!.id, commentId: messageId, _paperclipWakeContext: { issueId: issue!.id, taskId: issue!.id,
        source: "issue.comment", wakeReason: "issue_commented", commentId: messageId, wakeCommentId: messageId, wakeCommentIds: [messageId] } } });
    const [current] = await db.select().from(issues).where(eq(issues.id, issue!.id));
    const [run] = await db.select().from(heartbeatRuns).where(eq(heartbeatRuns.id, runId));
    const actor = person
      ? { actorType: "user" as const, actorId: userId, agentId: null, runId: null, agentApiKeyId: null }
      : { actorType: "agent" as const, actorId: otherAgentId, agentId: otherAgentId, runId: null, agentApiKeyId: null };
    return { issue: current!, run: run!, messageId, actor, person };
  }

  const code = (error: unknown) => (error as { code?: string; details?: { code?: string } }).code
    ?? (error as { details?: { code?: string } }).details?.code ?? String(error);

  /** What the queue does with the waiting message: whether automatic delivery picks it, what the board offers, and how far
   * the background worker's own steering request gets (an agent's message asks for the agent turn, as the worker sends it). */
  async function observe(f: Awaited<ReturnType<typeof seed>>) {
    const head = await findAutomaticSteeringHead(db, f.issue, f.run, false);
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor: f.actor });
    const worker = board.queueId ? await createBoardQueuedCommentSteering(db, { requireQueueHead: true, includeAnswersInQueueHead: true,
      allowLegacyAgentTurn: !f.person })(automaticSteeringInput({ issue: f.issue, actor: f.actor, queueId: board.queueId,
      revision: board.revision, targetRunId: f.run.id, commentId: f.messageId })).then(() => "steered", code) : "no queue";
    return { picked: head?.commentId === f.messageId, offered: board.steeringDisposition !== "unsupported", worker };
  }

  it("'queue' holds another agent's message into the chat, even where the instance steers agents' messages", async () => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "true");
    const observed = await observe(await seed({ author: "agent", runtimeConfig: { heartbeat: { chatDelivery: "queue" } } }));
    console.log("OBS queue-agent", JSON.stringify(observed));
    expect(observed.picked).toBe(false);
    expect(observed.worker).not.toBe("steering_temporarily_unavailable");
  }, 60_000);

  it("'queue' holds a person's message that came without a choice of its own", async () => {
    const observed = await observe(await seed({ author: "person", runtimeConfig: { heartbeat: { chatDelivery: "queue" } } }));
    console.log("OBS queue-person", JSON.stringify(observed));
    expect(observed.picked).toBe(false);
    expect(observed.worker).not.toBe("steering_temporarily_unavailable");
  }, 60_000);

  it("'interrupt' steers another agent's message, whatever the instance (an automated stream never cancels the reply)", async () => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const observed = await observe(await seed({ author: "agent", runtimeConfig: { heartbeat: { chatDelivery: "interrupt" } } }));
    console.log("OBS interrupt-agent", JSON.stringify(observed));
    expect(observed).toEqual({ picked: true, offered: true, worker: "steering_temporarily_unavailable" });
  }, 60_000);

  it("'steer' turns steering on for that agent where the instance turns it off", async () => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "false");
    const observed = await observe(await seed({ author: "person", runtimeConfig: { heartbeat: { chatDelivery: "steer" } } }));
    console.log("OBS steer-env-false", JSON.stringify(observed));
    expect(observed.offered).toBe(true);
    expect(observed.worker).toBe("steering_temporarily_unavailable");
  }, 60_000);

  it.each(["waiting", "parked", "withdrawn", "new"] as const)("a steer default respects the opening's Interrupt: %s", async kind => {
    const f = await seed({ author: "person", runtimeConfig: { heartbeat: { chatDelivery: "steer" } } });
    const openingId = f.run.contextSnapshot!.wakeCommentId as string;
    await db.update(issueComments).set({ chatDeliveryIntent: { mode: "interrupt", runId: randomUUID(), revision: randomUUID(),
      state: kind === "withdrawn" ? "withdrawn" : "pending" } }).where(eq(issueComments.id, openingId));
    if (kind !== "new") {
      // Saved after the opening, but already waiting when its run began. Parked input has no run of its own.
      const saved = new Date(f.run.createdAt.getTime() - 100);
      await db.update(issueComments).set({ createdAt: saved }).where(eq(issueComments.id, f.messageId));
      await db.update(agentWakeupRequests).set({ requestedAt: saved,
        ...(kind === "parked" ? { payload: sql`${agentWakeupRequests.payload} || '{"preDispatchInputOnly": true}'::jsonb` } : {}) })
        .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${f.messageId}`));
    }
    const head = await findAutomaticSteeringHead(db, f.issue, f.run, false);
    expect(head?.commentId).toBe(kind === "waiting" ? undefined : f.messageId);
  }, 60_000);

  // Parked input (left out of a run's opening, with no other route: the release drain and the stranded recovery skip it)
  // keeps its steer under 'queue', at selection and at the worker's delivery; a later message stays held behind it.
  it("'queue' does not strand parked input: it is still steered, and a new message stays held", async () => {
    const f = await seed({ author: "person", runtimeConfig: { heartbeat: { chatDelivery: "queue" } } });
    await db.update(agentWakeupRequests).set({ payload: sql`${agentWakeupRequests.payload} || '{"preDispatchInputOnly": true}'::jsonb` })
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${f.messageId}`));
    const parked = await observe(f);
    const laterId = randomUUID();
    await db.insert(issueComments).values({ id: laterId, companyId: f.issue.companyId, issueId: f.issue.id, authorType: "user",
      authorUserId: "local-board", body: "and a new one", createdAt: new Date() });
    await db.insert(agentWakeupRequests).values({ companyId: f.issue.companyId, agentId: f.issue.assigneeAgentId!, source: "on_demand",
      triggerDetail: "manual", reason: "issue_commented", status: "deferred_issue_execution", requestedByActorType: "user",
      requestedByActorId: "local-board", idempotencyKey: `conversation-comment:${laterId}`, payload: { issueId: f.issue.id, commentId: laterId,
        _paperclipWakeContext: { issueId: f.issue.id, taskId: f.issue.id, source: "issue.comment", wakeReason: "issue_commented",
          commentId: laterId, wakeCommentId: laterId, wakeCommentIds: [laterId] } } });
    await db.update(agentWakeupRequests).set({ status: "cancelled" })
      .where(eq(agentWakeupRequests.idempotencyKey, `conversation-comment:${f.messageId}`));
    const later = await findAutomaticSteeringHead(db, f.issue, f.run, false);
    process.stdout.write(`PARKED_QUEUE ${JSON.stringify({ parked, laterPicked: later?.commentId === laterId })}\n`);
    expect(parked).toEqual({ picked: true, offered: true, worker: "steering_temporarily_unavailable" });
    expect(later).toBeNull();
  }, 60_000);

  // A person's own Steer from the queue tray beats a Queue choice made earlier for that message: the agent's default
  // saved it as {mode: 'queue'} at Send. The request is the tray's (requireQueueHead, not automatic).
  it("a person's tray Steer of a default-queued message is taken past the Queue choice", async () => {
    const f = await seed({ author: "person", runtimeConfig: { heartbeat: { chatDelivery: "queue" } } });
    await db.update(issueComments).set({ chatDeliveryIntent: { mode: "queue", runId: f.run.id, revision: randomUUID(), state: "pending" } })
      .where(eq(issueComments.id, f.messageId));
    const board = await readBoardQueuedComments({ executor: db, issue: f.issue, activeRun: f.run, actor: f.actor });
    const tray = await createBoardQueuedCommentSteering(db, { requireQueueHead: true })({ issue: f.issue, actor: f.actor,
      queueId: board.queueId!, revision: board.revision, targetRunId: f.run.id, commentId: f.messageId }).then(() => "steered", code);
    const automatic = await findAutomaticSteeringHead(db, f.issue, f.run, false);
    process.stdout.write(`TRAY_STEER ${JSON.stringify({ tray, automaticPicked: automatic?.commentId === f.messageId })}\n`);
    expect(tray).toBe("steering_temporarily_unavailable");
    expect(automatic).toBeNull();
  }, 60_000);

  // A default saved on an agent that is not a Runner is not read anywhere (a person's Send ignores it too).
  it("a default on an agent that is not a Runner changes nothing", async () => {
    vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", "true");
    const observed = await observe(await seed({ author: "agent", adapterType: "process", runtimeConfig: { heartbeat: { chatDelivery: "queue" } } }));
    process.stdout.write(`NON_RUNNER ${JSON.stringify(observed)}\n`);
    expect(observed).toEqual(NO_DEFAULT_TODAY["true:agent"]);
  }, 60_000);

  // With no default, every message keeps today's handling under each instance setting (read on the base commit, 5ef0b144).
  const steered = "steering_temporarily_unavailable";
  const NO_DEFAULT_TODAY: Record<string, unknown> = {
    "unset:person": { picked: true, offered: true, worker: steered },
    "false:person": { picked: true, offered: false, worker: steered },
    "true:person": { picked: true, offered: true, worker: steered },
    "unset:agent": { picked: true, offered: true, worker: steered },
    "false:agent": { picked: true, offered: false, worker: steered },
    "true:agent": { picked: true, offered: true, worker: steered },
  };
  it.each([
    { env: undefined, author: "person" as const },
    { env: "false", author: "person" as const },
    { env: "true", author: "person" as const },
    { env: undefined, author: "agent" as const },
    { env: "false", author: "agent" as const },
    { env: "true", author: "agent" as const },
  ])("no default: the instance setting $env decides for a $author's message, as before", async ({ env, author }) => {
    if (env !== undefined) vi.stubEnv("PAPERCLIP_AGENT_CHAT_STEERING", env);
    const observed = await observe(await seed({ author }));
    process.stdout.write(`NO_DEFAULT ${JSON.stringify({ env: env ?? null, author, ...observed })}\n`);
    expect(observed).toEqual(NO_DEFAULT_TODAY[`${env ?? "unset"}:${author}`]);
  }, 60_000);
});
