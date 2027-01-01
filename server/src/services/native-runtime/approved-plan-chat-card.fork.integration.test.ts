// test-budget:allow-standalone-db: the chat card service has no upstream suite with a database that a fork case may extend.
import { randomUUID } from "node:crypto";
import { and, eq } from "drizzle-orm";
import { afterAll, beforeAll, describe, expect, it } from "vitest";
import { agents, chatActions, chatConversations, chatEndpoints, chatPublications, companies, createDb, documentRevisions, documents,
  EMBEDDED_POSTGRES_TEST_TIMEOUT_MS, issueDocuments, issues, toolApplications, toolConnections } from "@paperclipai/db";
import { getEmbeddedPostgresTestSupport, startEmbeddedPostgresTestDatabase } from "../../__tests__/helpers/embedded-postgres.js";
import { uniqueIssuePrefix } from "../../__tests__/helpers/issue-prefix.js";
import { issueThreadInteractionService } from "../issue-thread-interactions.js";

const support = await getEmbeddedPostgresTestSupport();

// Fork: a plan approved on a chat's card goes the same way as one approved on the page (pi-plan-conversation.fork.integration.test.ts).
describe.skipIf(!support.supported)("a plan approved on a chat's card (fork)", () => {
  let database: Awaited<ReturnType<typeof startEmbeddedPostgresTestDatabase>>;
  let db: ReturnType<typeof createDb>;
  beforeAll(async () => {
    database = await startEmbeddedPostgresTestDatabase("paperclip-chat-plan-");
    db = createDb(database.connectionString);
  }, EMBEDDED_POSTGRES_TEST_TIMEOUT_MS);
  afterAll(async () => { await db?.$client.end(); await database?.cleanup(); });

  it.each([["pi_rpc", false], ["codex", true]] as const)("with a native %s agent, forces a new conversation: %s", async (provider, forced) => {
    const companyId = randomUUID(), agentId = randomUUID(), issueId = randomUUID(), endpointId = randomUUID(), applicationId = randomUUID(), connectionId = randomUUID();
    await db.insert(companies).values({ id: companyId, name: "Chat plan", issuePrefix: uniqueIssuePrefix("C") });
    await db.insert(agents).values({ id: agentId, companyId, name: "Worker", adapterType: "paperclip_runner", adapterConfig: { provider, model: "example/model" } });
    await db.insert(issues).values({ id: issueId, companyId, title: "Plan May", status: "in_progress", workMode: "planning", assigneeAgentId: agentId });
    await db.insert(toolApplications).values({ id: applicationId, companyId, applicationKey: `chat:telegram:${endpointId}`, name: "Chat", type: "chat", status: "active" });
    await db.insert(toolConnections).values({ id: connectionId, companyId, applicationId, name: "Channel", uid: `chat-${endpointId}`, connectionPurpose: "channel",
      transport: "chat_sdk", status: "active", enabled: true });
    await db.insert(chatEndpoints).values({ id: endpointId, companyId, connectionId, provider: "telegram", publicId: randomUUID(), assignedAgentId: agentId, status: "active",
      capabilities: { threads: true, directMessages: true, nativeStreaming: false, messageEdits: true, messageDeletes: false, reactions: true, files: true, cards: true,
        actions: true, modals: false, slashCommands: true, ephemeralMessages: false, proactiveDirectMessages: true } });
    await db.insert(chatConversations).values({ companyId, endpointId, issueId, externalConversationId: "conversation", externalThreadId: `thread:${issueId}`,
      externalLabel: "Thread", state: "active" });
    const documentId = randomUUID(), revisionId = randomUUID(), plan = { companyId, title: "Plan", format: "markdown" };
    await db.insert(documents).values({ ...plan, id: documentId, latestBody: "1. Read it.", latestRevisionId: revisionId, latestRevisionNumber: 1 });
    await db.insert(issueDocuments).values({ companyId, issueId, documentId, key: "plan" });
    await db.insert(documentRevisions).values({ ...plan, id: revisionId, documentId, revisionNumber: 1, body: "1. Read it." });
    const cards = issueThreadInteractionService(db), task = { id: issueId, companyId, projectId: null, goalId: null };
    const card = await cards.create(task, { kind: "request_confirmation", continuationPolicy: "wake_assignee", payload: { version: 1, prompt: "Approve this plan?",
      target: { type: "issue_document", issueId, documentId, key: "plan", revisionId, revisionNumber: 1 } } }, { agentId });
    await db.update(chatPublications).set({ state: "published", providerMessageId: "message-1" }).where(eq(chatPublications.companyId, companyId));

    await cards.acceptInteraction(task, card.id, {}, { userId: "board-user" });

    const wakes = await db.select().from(chatActions).where(and(eq(chatActions.companyId, companyId), eq(chatActions.kind, "interaction_wakeup")));
    expect(wakes.map(wake => wake.payload)).toEqual([expect.objectContaining({ interactionId: card.id, interactionStatus: "accepted", agentId,
      workspaceRefreshReason: "accepted_plan_confirmation", forceFreshSession: forced })]);
  }, 60_000);
});
