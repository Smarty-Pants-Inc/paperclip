import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import {
  agents,
  agentWakeupRequests,
  chatActions,
  chatConversations,
  chatEndpointResources,
  chatEndpointLeases,
  chatEndpoints,
  chatExternalPrincipals,
  chatIdentityLinks,
  chatPublications,
  heartbeatRuns,
  issueComments,
  issues,
} from "@paperclipai/db";
import { resolveSlackTaskAuthority } from "../../services/connectors/slack-authority.js";
import { heartbeatService } from "../../services/heartbeat.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { postgresErrorCode } from "../../services/transient-lock-contention.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres, FakeChatSdkRuntime, fakeSlackFetch, makeMessage, makeThread } from "./providers.js";

/**
 * A run's setup checks the agent's Slack access while Slack accepts the run's
 * "is working" message. Both write in the database. Slack is the only stand-in:
 * the publication worker, the access check, and PostgreSQL are the real ones.
 */
describeEmbeddedPostgres("chat channels: recording a sent Slack message while a run starts", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });

  /**
   * Resolves once a backend of this database waits for a lock in a matching
   * statement. PostgreSQL shows only the first 1024 bytes of a statement.
   */
  async function waitForLockWaiter(statement: RegExp, count = 1) {
    const deadline = Date.now() + 15_000;
    for (;;) {
      const waiting = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
        where datname = current_database() and pid <> pg_backend_pid() and wait_event_type = 'Lock'`);
      if (waiting.filter(row => statement.test(row.query)).length >= count) return;
      if (Date.now() > deadline)
        throw new Error(`No lock waiter matched ${statement}; saw ${JSON.stringify(waiting.map(row => row.query.slice(0, 160)))}`);
    }
  }

  /** Keeps a transaction open until `release`, then reports how it ended. */
  function heldTransaction(open: (tx: Parameters<Parameters<TestDb["transaction"]>[0]>[0]) => Promise<unknown>,
    finish?: (tx: Parameters<Parameters<TestDb["transaction"]>[0]>[0]) => Promise<unknown>) {
    let release!: () => void;
    let opened!: () => void;
    const released = new Promise<void>(resolve => { release = resolve; });
    const isOpen = new Promise<void>(resolve => { opened = resolve; });
    const ended = db.transaction(async tx => {
      await open(tx);
      opened();
      await released;
      await finish?.(tx);
    }).then(() => "committed" as const, error => postgresErrorCode(error) ?? String(error));
    return { ended, isOpen, release };
  }

  async function seedStartingSlackRun(channelId: string) {
    await instanceSettingsService(db).updateExperimental({ enableChatConnectors: true });
    const fixture = await h.seedCompany();
    const { callbacks, endpoint, runtime, service } = await h.configuredSlackEndpoint(fixture, { allowUnlinkedPeople: false });
    await db.update(chatEndpoints).set({ status: "active" }).where(eq(chatEndpoints.id, endpoint.id));
    const [principal] = await db.insert(chatExternalPrincipals).values({ companyId: fixture.companyId, provider: "slack",
      providerAccountId: "T-PAPERCLIP", externalId: "UASKER" }).returning();
    await db.insert(chatIdentityLinks).values({ companyId: fixture.companyId, endpointId: endpoint.id, principalId: principal!.id,
      paperclipUserId: "owner-user", status: "linked", confirmedAt: new Date() });
    const { thread } = makeThread({ channelId: `slack:${channelId}`, id: `slack:${channelId}:7300.1`, name: "lock order" });
    await h.deliverMessage({ callbacks, endpointId: endpoint.id, thread,
      message: makeMessage({ id: "7300.1", text: "@maya what is the plan?", mentioned: true, userId: "UASKER" }), trigger: "mention" });
    const [conversation] = await service.listConversations(endpoint.id);
    const [wakeup] = await db.select().from(chatActions)
      .where(and(eq(chatActions.endpointId, endpoint.id), eq(chatActions.kind, "inbound_wakeup")));
    await service.processPendingPublications();

    const issueId = conversation!.issueId;
    const runId = randomUUID();
    await db.insert(heartbeatRuns).values({ id: runId, companyId: fixture.companyId, agentId: fixture.assignedAgentId,
      status: "running", invocationSource: "assignment", responsibleUserId: "owner-user",
      contextSnapshot: await h.chatWakeContext({ endpointId: endpoint.id, issueId, provider: "slack", providerMessageId: "7300.1" }) });
    await initializeRunIdentity(db, { companyId: fixture.companyId, runId, issueId, responsibleUserId: "owner-user",
      messageIds: [String(wakeup!.payload.commentId)], cause: "instruction" });
    const slack = runtime.endpoints.get(endpoint.id)!;
    slack.posts.length = 0;
    const [working] = await db.insert(chatPublications).values({ companyId: fixture.companyId, endpointId: endpoint.id,
      conversationId: conversation!.id, issueId, idempotencyKey: `run:${runId}:working:${endpoint.id}`,
      payload: { text: "Maya is working…", progressState: "working" }, state: "pending" }).returning();
    const readWorking = async () => (await db.select().from(chatPublications).where(eq(chatPublications.id, working!.id)))[0]!;
    const answerAndPublish = async () => {
      await h.addSelectedChatFinal({ companyId: fixture.companyId, agentId: fixture.assignedAgentId, issueId, runId, body: "Here is the plan." });
      await service.processPendingPublications();
    };
    const checkSlackAccess = () => resolveSlackTaskAuthority(db, { companyId: fixture.companyId, agentId: fixture.assignedAgentId,
      runId, issueId, endpointId: endpoint.id }).then(authority => authority.slackUserId, error => postgresErrorCode(error) ?? String(error));
    const [receipt] = await h.readAgentWakeupRequestsById(wakeup!.id);
    return { answerAndPublish, checkSlackAccess, wakeup: receipt!, commentId: String(wakeup!.payload.commentId), companyId: fixture.companyId, conversation: conversation!, endpoint,
      issueId, readWorking, runId, service, slack, working: working! };
  }

  type Fixture = Awaited<ReturnType<typeof seedStartingSlackRun>>;
  type Tx = Parameters<Parameters<TestDb["transaction"]>[0]>[0];

  function holdTask(s: Fixture) {
    return heldTransaction(tx => tx.select({ id: issues.id }).from(issues)
      .where(and(eq(issues.companyId, s.companyId), eq(issues.id, s.issueId))).for("key share"));
  }

  function boardSend(s: Fixture) {
    return s.service.publishBoardMessage(s.endpoint.id, s.conversation.id, "From the board", "browser-key", "owner-user")
      .then(row => row.id, error => postgresErrorCode(error) ?? String(error));
  }

  async function expectOneBoardMessage(s: Fixture, results: string[]) {
    const comments = await db.select({ id: issueComments.id }).from(issueComments).where(and(
      eq(issueComments.companyId, s.companyId), eq(issueComments.issueId, s.issueId), eq(issueComments.body, "From the board")));
    const rows = await db.select().from(chatPublications).where(and(
      eq(chatPublications.companyId, s.companyId), eq(chatPublications.conversationId, s.conversation.id),
      eq(chatPublications.idempotencyKey, `explicit-board:${s.endpoint.id}:${s.conversation.id}:browser-key`)));
    expect({ results, comments, rows }).toMatchObject({
      results: results.map(() => rows[0]?.id),
      comments: [{ id: expect.any(String) }],
      rows: [{ commentId: comments[0]?.id, state: "published" }],
    });
    expect(s.slack.posts.filter(post => post.text.includes("From the board"))).toHaveLength(1);
  }

  it.each(["run", "board"])("delivers the board message once and the run's progress and answer (%s waits first)", async first => {
    const s = await seedStartingSlackRun("CBOARD");
    const gate = holdTask(s);
    await gate.isOpen;
    const taskLock = /from "issues"|"conversation_session_generation"/;
    const earlier = first === "run" ? s.checkSlackAccess() : boardSend(s);
    try {
      await waitForLockWaiter(taskLock);
      const later = first === "run" ? boardSend(s) : s.checkSlackAccess();
      await waitForLockWaiter(taskLock, 2);
      const publishing = s.service.processPendingPublications();
      await waitForLockWaiter(taskLock, 3);
      const duplicate = boardSend(s);
      await waitForLockWaiter(/from "(issues|chat_conversations)"|"conversation_session_generation"|"external_conversation_id"/, 4);
      gate.release();
      const [access, board] = first === "run" ? [await earlier, await later] : [await later, await earlier];
      const repeated = await duplicate;
      await publishing;
      await s.answerAndPublish();
      const working = await s.readWorking();
      expect({ access, board, repeated, progress: working.state, posts: s.slack.posts.map(p => p.text) }).toEqual({
        access: "UASKER", board: repeated, repeated, progress: "published",
        posts: ["Maya is working…", expect.stringContaining("From the board"), "Here is the plan."],
      });
      await expectOneBoardMessage(s, [board, repeated]);
    } finally {
      gate.release();
      expect(await gate.ended).toBe("committed");
    }
  });

  // Make PostgreSQL choose the worker (not our rival) as victim. No provider
  // failure or database error is substituted for the actual lock cycle.
  function rival(lock: (tx: Tx) => Promise<unknown>, finish: (tx: Tx) => Promise<unknown>) {
    return heldTransaction(async tx => {
      await tx.execute(sql`set local deadlock_timeout = '60s'`);
      await lock(tx);
    }, finish);
  }
  const lockTask = (s: Fixture) => (tx: Tx) => tx.select({ id: issues.id }).from(issues)
    .where(and(eq(issues.companyId, s.companyId), eq(issues.id, s.issueId))).for("update");
  const lockProgress = (s: Fixture) => (tx: Tx) => tx.select({ id: chatPublications.id }).from(chatPublications)
    .where(and(eq(chatPublications.companyId, s.companyId), eq(chatPublications.id, s.working.id))).for("update");

  it("restarts the entire board transaction after losing a deadlock while staging the comment", async () => {
    const s = await seedStartingSlackRun("CREPLAY");
    const writer = rival(tx => tx.execute(sql`lock table chat_publications in share mode`), lockTask(s));
    await writer.isOpen;
    const send = boardSend(s);
    try {
      await waitForLockWaiter(/^insert into "chat_publications"/);
    } finally {
      writer.release();
    }
    expect(await writer.ended).toBe("committed");
    await expectOneBoardMessage(s, [await send, await boardSend(s)]);
  });

  const makeDue = (s: Fixture) => db.update(chatPublications).set({ nextAttemptAt: new Date(0) })
    .where(and(eq(chatPublications.companyId, s.companyId), eq(chatPublications.id, s.working.id), eq(chatPublications.state, "retry")));

  it.each([false, true])("retries an unsent progress message even if the failure write also deadlocks (%s)", async twice => {
    const s = await seedStartingSlackRun("CEARLY");
    const run = rival(tx => tx.select({ id: heartbeatRuns.id }).from(heartbeatRuns)
      .where(and(eq(heartbeatRuns.companyId, s.companyId), eq(heartbeatRuns.id, s.runId))).for("update"), lockTask(s));
    await run.isOpen;
    const publishing = s.service.processPendingPublications();
    let settlement: ReturnType<typeof rival> | undefined;
    try {
      // Progress validation owns the task and needs the run. Settlement
      // owns the attempt lease and needs the publication.
      await waitForLockWaiter(/from "heartbeat_runs".*for update/s);
      if (twice) {
        settlement = rival(lockProgress(s), tx => tx.select({ id: chatEndpointLeases.id }).from(chatEndpointLeases)
          .where(and(eq(chatEndpointLeases.companyId, s.companyId), eq(chatEndpointLeases.endpointId, s.endpoint.id),
            eq(chatEndpointLeases.leaseKey, `publication:${s.working.id}:1`))).for("update"));
        await settlement.isOpen;
      }
      run.release();
      expect(await run.ended).toBe("committed");
      if (settlement) await waitForLockWaiter(/^update "chat_publications"/);
    } finally {
      run.release();
      settlement?.release();
    }
    if (settlement) expect(await settlement.ended).toBe("committed");
    await publishing;
    expect(s.slack.posts).toHaveLength(0);
    expect(await s.readWorking()).toMatchObject({ state: "retry", attempts: 1, nextAttemptAt: expect.any(Date) });
    await makeDue(s);
    await s.service.processPendingPublications();
    expect(await s.readWorking()).toMatchObject({ state: "published", attempts: 2 });
    await s.answerAndPublish();
    expect(s.slack.posts.map(p => p.text)).toEqual(["Maya is working…", "Here is the plan."]);
  });

  it("lets the answer through after five unsent attempts at transport authorization", async () => {
    const s = await seedStartingSlackRun("CBUDGET");
    for (let attempt = 1; attempt <= 5; attempt++) {
      const writer = rival(tx => tx.select({ id: chatEndpoints.id }).from(chatEndpoints)
        .where(and(eq(chatEndpoints.companyId, s.companyId), eq(chatEndpoints.id, s.endpoint.id))).for("no key update"),
        lockProgress(s));
      await writer.isOpen;
      const publishing = s.service.processPendingPublications();
      try {
        await waitForLockWaiter(/chat_endpoints/);
      } finally {
        writer.release();
      }
      expect(await writer.ended).toBe("committed");
      await publishing;
      expect(await s.readWorking()).toMatchObject({ attempts: attempt, state: attempt === 5 ? "failed" : "retry" });
      if (attempt < 5) await makeDue(s);
    }
    expect(s.slack.posts).toHaveLength(0);
    await s.answerAndPublish();
    expect(s.slack.posts.map(p => p.text)).toEqual(["Here is the plan."]);
  });

  it("never retries an ambiguous network failure once the Slack call has started", async () => {
    const s = await seedStartingSlackRun("CNETWORK");
    let calls = 0;
    s.slack.postHook = async () => { calls++; };
    s.slack.postError = new Error("socket closed during post");
    await s.service.processPendingPublications();
    s.slack.postError = null;
    await s.service.processPendingPublications();
    await s.answerAndPublish();
    expect(await s.readWorking()).toMatchObject({ state: "delivery_unknown", attempts: 1 });
    expect(calls).toBe(1);
  });

  it("drops the old locks and follows a conversation moved during a board send", async () => {
    const s = await seedStartingSlackRun("CMOVED");
    const issueId = randomUUID();
    await db.insert(issues).values({ companyId: s.companyId, id: issueId, title: "New task",
      assigneeAgentId: s.endpoint.assignedAgentId, status: "todo", responsibleUserId: "owner-user" });
    const binding = and(eq(chatConversations.companyId, s.companyId), eq(chatConversations.id, s.conversation.id));
    const moving = heldTransaction(tx => tx.update(chatConversations).set({ issueId }).where(binding));
    const next = { ...s, issueId };
    const busy = holdTask(next);
    await Promise.all([moving.isOpen, busy.isOpen]);
    const send = boardSend(s);
    let free: string;
    try {
      await waitForLockWaiter(/chat_conversations|external_conversation_id/);
      moving.release();
      expect(await moving.ended).toBe("committed");
      await waitForLockWaiter(/from "issues"/);
      free = await db.transaction(tx => tx.select({ id: chatConversations.id }).from(chatConversations)
        .where(binding).for("update", { noWait: true })).then(() => "free", e => postgresErrorCode(e) ?? String(e));
    } finally {
      moving.release();
      busy.release();
    }
    expect(await busy.ended).toBe("committed");
    const result = await send;
    expect(free).toBe("free");
    await expectOneBoardMessage(next, [result]);
  });

  it("does not resend when both writes of an accepted message lose a deadlock", async () => {
    const s = await seedStartingSlackRun("CLOST");
    const rivals: ReturnType<typeof rival>[] = [];
    s.slack.postHook = async () => {
      s.slack.postHook = undefined;
      for (let i = 0; i < 2; i++) {
        const writer = rival(tx => tx.select({ id: chatEndpoints.id }).from(chatEndpoints)
          .where(and(eq(chatEndpoints.companyId, s.companyId), eq(chatEndpoints.id, s.endpoint.id))).for("share"),
          lockProgress(s));
        rivals.push(writer);
        await writer.isOpen;
      }
    };
    const publishing = s.service.processPendingPublications();
    try {
      for (let i = 0; i < 2; i++) {
        await waitForLockWaiter(/chat_endpoints/);
        rivals[i]!.release();
        expect(await rivals[i]!.ended).toBe("committed");
      }
    } finally {
      for (const writer of rivals) writer.release();
    }
    await publishing;
    await s.answerAndPublish();
    expect(await s.readWorking()).toMatchObject({ state: "delivery_unknown", attempts: 1 });
    expect(s.slack.posts.map(p => p.text)).toEqual(["Maya is working…"]);
  });

  it.each(["leave", "resolve"])("keeps a Slack %s event behind the run without holding its conversation", async kind => {
    const s = await seedStartingSlackRun("CEVENT");
    const endpoint = await s.service.get(s.endpoint.id);
    const [action] = kind === "resolve" ? await db.insert(chatActions).values({
      companyId: s.companyId, endpointId: s.endpoint.id, conversationId: s.conversation.id,
      kind: "provider_effect", status: "delivery_unknown", providerActionId: "unconfirmed-notice",
      payload: { version: 1, effect: "thread_message", threadId: "slack:CEVENT:7300.1", text: "Done",
        settleDelivery: false, runtimeGeneration: 1, credentialFingerprint: "", completeConversationId: s.conversation.id },
    }).returning() : [];
    const gate = holdTask(s);
    await gate.isOpen;
    const access = s.checkSlackAccess();
    try {
      await waitForLockWaiter(/"conversation_session_generation"/);
      const result = (action
        ? s.service.resolveAction(s.endpoint.id, action.id, "mark_delivered", "owner-user")
        : s.service.handleWebhook(s.endpoint.publicId, "slack", new Request("https://paperclip.example/slack", {
            method: "POST", headers: { "content-type": "application/json" },
            body: JSON.stringify({ event_id: "Ev-leave", event: { type: "member_left_channel", event_ts: "9000",
              user: endpoint.botExternalId, channel: "CEVENT", channel_type: "C" } }),
          }))).then(() => "ok", error => postgresErrorCode(error) ?? String(error));
      await waitForLockWaiter(/chat_endpoints/);
      gate.release();
      expect({ access: await access, result: await result }).toEqual({ access: "UASKER", result: "ok" });
      const [conversation] = await s.service.listConversations(s.endpoint.id);
      expect(conversation.state).toBe(action ? "completed" : "unavailable");
      if (action) {
        expect(await h.readChatActionsById(action.id)).toMatchObject([{ status: "processed" }]);
      } else {
        expect(await h.readChatDeliveriesByEndpointId(s.endpoint.id)).toContainEqual(
          expect.objectContaining({ eventKind: "uninstallation", attempts: 1, state: "processed" }));
      }
    } finally {
      gate.release();
      expect(await gate.ended).toBe("committed");
    }
  });

  it("serializes channel inventory with a run checking the missing channel", async () => {
    const s = await seedStartingSlackRun("CINVENTORY");
    const channel = heldTransaction(tx => tx.select({ id: chatEndpointResources.id }).from(chatEndpointResources)
      .where(and(eq(chatEndpointResources.companyId, s.companyId), eq(chatEndpointResources.endpointId, s.endpoint.id),
        eq(chatEndpointResources.providerResourceId, "CINVENTORY"))).for("no key update"));
    await channel.isOpen;
    // The Slack inventory is empty. Reconnect must mark the old channel and
    // conversation unavailable without the run locking them in reverse.
    const refresh = s.service.configure(s.endpoint.id, { action: "reconnect" }, "owner-user")
      .then(() => "ok", error => postgresErrorCode(error) ?? String(error));
    try {
      await waitForLockWaiter(/^update "chat_endpoint_resources"/);
      const access = s.checkSlackAccess();
      await waitForLockWaiter(/^select .*from "chat_endpoint(s|_resources)"/s);
      channel.release();
      // Once inventory wins, the newly unavailable destination must be denied.
      expect({ refresh: await refresh, access: await access }).toEqual({ refresh: "ok", access: expect.stringMatching(/forbidden|authoriz/i) });
      expect(await s.service.listConversations(s.endpoint.id)).toMatchObject([{ state: "unavailable" }]);
    } finally {
      channel.release();
      expect(await channel.ended).toBe("committed");
    }
  });

  it("starts the same deferred Slack request after a busy endpoint refused the scheduler's NOWAIT check", async () => {
    const s = await seedStartingSlackRun("CSCHEDULE");
    const heartbeat = heartbeatService(db);
    await s.service.shutdown();
    h.createService(new FakeChatSdkRuntime(), fakeSlackFetch(), { wakeup: heartbeat.wakeup });
    const { companyId, agentId, id: requestId, payload } = s.wakeup;
    const receipt = and(eq(agentWakeupRequests.companyId, companyId), eq(agentWakeupRequests.id, requestId));
    await db.update(agents).set({ adapterType: "process", adapterConfig: { command: "true" },
      runtimeConfig: { heartbeat: { enabled: false, wakeOnDemand: true } } })
      .where(and(eq(agents.companyId, companyId), eq(agents.id, agentId)));
    await db.update(heartbeatRuns).set({ status: "succeeded", finishedAt: new Date() })
      .where(and(eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.id, s.runId)));
    await db.update(agentWakeupRequests).set({ status: "deferred_issue_execution",
      payload: { ...payload, _paperclipWakeContext: { wakeCommentIds: [s.commentId] } } }).where(receipt);
    const busy = heldTransaction(tx => tx.select({ id: chatEndpoints.id }).from(chatEndpoints)
      .where(and(eq(chatEndpoints.companyId, companyId), eq(chatEndpoints.id, s.endpoint.id))).for("no key update"));
    await busy.isOpen;
    try {
      await heartbeat.resumeQueuedRuns();
      expect(await db.select().from(agentWakeupRequests).where(receipt)).toMatchObject([{
        status: "deferred_issue_execution", runId: null, payload: { chatResume: { reason: "resume_failed", attempts: 1 } },
      }]);
    } finally {
      busy.release();
      expect(await busy.ended).toBe("committed");
    }
    await db.update(agentWakeupRequests).set({
      payload: sql`jsonb_set(${agentWakeupRequests.payload}, '{chatResume,nextAttemptAt}', '"1970-01-01T00:00:00Z"')`,
    }).where(receipt);
    await heartbeat.resumeQueuedRuns();
    const deadline = Date.now() + 10_000;
    for (;;) {
      const runs = await db.select().from(heartbeatRuns).where(and(
        eq(heartbeatRuns.companyId, companyId), eq(heartbeatRuns.wakeupRequestId, requestId)));
      if (runs[0]?.finishedAt || Date.now() > deadline) {
        expect(runs.map(run => ({ status: run.status, comment: run.contextSnapshot?.wakeCommentId, error: run.error })))
          .toEqual([{ status: "succeeded", comment: s.commentId, error: null }]);
        break;
      }
    }
  });

  it("records the message, sets up the run, and delivers the answer when both meet", async () => {
    const seeded = await seedStartingSlackRun("CORDER");
    // A comment being added to the task (its foreign key locks the task this way)
    // holds the run's access check between the connection and the conversation,
    // so the meeting happens every time.
    const startCommenter = () => heldTransaction(tx => tx.select({ id: issues.id }).from(issues).where(eq(issues.id, seeded.issueId)).for("key share"));
    let commenter!: ReturnType<typeof startCommenter>;
    let access!: Promise<string>;
    seeded.slack.postHook = async () => {
      seeded.slack.postHook = undefined;
      commenter = startCommenter();
      await commenter.isOpen;
      access = seeded.checkSlackAccess();
      // Only the whole task row, read after the connection is locked, names this column.
      await waitForLockWaiter(/^select .*"conversation_session_generation"/s);
    };
    const publishing = seeded.service.processPendingPublications();
    let conversationWhileWaiting: string | null = null;
    try {
      // The worker now records the accepted message and needs the connection.
      await waitForLockWaiter(/chat_endpoints/);
      // While it waits, the run's access check must be able to go on.
      conversationWhileWaiting = await db.transaction(tx => tx.select({ id: chatConversations.id }).from(chatConversations)
        .where(eq(chatConversations.id, seeded.working.conversationId)).for("update", { noWait: true }))
        .then(() => "free", error => postgresErrorCode(error) ?? String(error));
    } finally {
      commenter?.release();
    }

    expect({ access: await access, commenter: await commenter.ended }).toEqual({ access: "UASKER", commenter: "committed" });
    await publishing;
    expect(await seeded.readWorking()).toMatchObject({ state: "published", redactedError: null, attempts: 1 });
    expect(conversationWhileWaiting).toBe("free");
    await seeded.answerAndPublish();
    expect(seeded.slack.posts.map(post => post.text)).toEqual(["Maya is working…", "Here is the plan."]);
  });

  it("writes an accepted message down again, without sending it again, when PostgreSQL ends that write as a deadlock victim", async () => {
    const seeded = await seedStartingSlackRun("CVICTIM");
    // Any other writer that takes the connection first and this message second.
    // It waits patiently, so PostgreSQL always ends the worker's transaction.
    const startRival = () => heldTransaction(async tx => {
      await tx.execute(sql`set local deadlock_timeout = '60s'`);
      await tx.select({ id: chatEndpoints.id }).from(chatEndpoints).where(eq(chatEndpoints.id, seeded.endpoint.id)).for("no key update");
    }, tx => tx.select({ id: chatPublications.id }).from(chatPublications).where(eq(chatPublications.id, seeded.working.id)).for("update"));
    let rival!: ReturnType<typeof startRival>;
    seeded.slack.postHook = async () => {
      seeded.slack.postHook = undefined;
      rival = startRival();
      await rival.isOpen;
    };
    const publishing = seeded.service.processPendingPublications();
    try {
      await waitForLockWaiter(/chat_endpoints/);
    } finally {
      rival?.release();
    }

    expect(await rival.ended).toBe("committed");
    await publishing;
    expect(await seeded.readWorking()).toMatchObject({ state: "published", redactedError: null, attempts: 1 });
    await seeded.answerAndPublish();
    expect(seeded.slack.posts.map(post => post.text)).toEqual(["Maya is working…", "Here is the plan."]);
  });
});
