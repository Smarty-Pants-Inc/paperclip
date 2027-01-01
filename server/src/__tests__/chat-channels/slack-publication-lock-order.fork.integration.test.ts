import { randomUUID } from "node:crypto";
import { and, eq, sql } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import {
  chatActions,
  chatConversations,
  chatEndpoints,
  chatExternalPrincipals,
  chatIdentityLinks,
  chatPublications,
  heartbeatRuns,
  issues,
} from "@paperclipai/db";
import { resolveSlackTaskAuthority } from "../../services/connectors/slack-authority.js";
import { instanceSettingsService } from "../../services/instance-settings.js";
import { initializeRunIdentity } from "../../services/run-identity.js";
import { postgresErrorCode } from "../../services/transient-lock-contention.js";
import { createChatChannelHarness } from "./harness.js";
import { type TestDb, describeEmbeddedPostgres, makeMessage, makeThread } from "./providers.js";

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
  async function waitForLockWaiter(statement: RegExp) {
    const deadline = Date.now() + 15_000;
    for (;;) {
      const waiting = await db.execute<{ query: string }>(sql`select query from pg_stat_activity
        where datname = current_database() and pid <> pg_backend_pid() and wait_event_type = 'Lock'`);
      if (waiting.some(row => statement.test(row.query))) return;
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
    return { answerAndPublish, checkSlackAccess, endpoint, issueId, readWorking, service, slack, working: working! };
  }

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
