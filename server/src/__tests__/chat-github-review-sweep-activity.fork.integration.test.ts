import { randomUUID } from "node:crypto";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { chatActions, chatConversations, chatDeliveries, issues } from "@paperclipai/db";
import { createConnectionManagementHarness, type ConnectionManagementServer } from "./helpers/connection-management-harness.js";

vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

vi.mock("../services/chat-channels/github/webhook-recovery-work.js", async importOriginal => {
  const original = await importOriginal<typeof import("../services/chat-channels/github/webhook-recovery-work.js")>();
  return { ...original, registerGitHubWebhookRecoveryWork: (...args: Parameters<typeof original.registerGitHubWebhookRecoveryWork>) =>
    original.registerGitHubWebhookRecoveryWork(args[0], args[1], () => false) };
});

// A review sweep line names a repository, a pull request and its head. Through the
// assembled server and an agent's own bearer token, the endpoint's activity shows
// the line only to a viewer that may see the task of the review request it made.
describe("chat endpoint activity: review sweep lines", () => {
  let server!: ConnectionManagementServer;
  const harness = createConnectionManagementHarness(() => null);
  beforeAll(() => { server = harness.server; });

  it("shows an agent a sweep line only when it may see the pull request's task", async () => {
    const f = await harness.fixture();
    const endpoint = await f.request("POST", `/companies/${f.companyId}/chat-endpoints`, { provider: "github", assignedAgentId: f.agentId });
    expect(endpoint, JSON.stringify(endpoint)).toMatchObject({ status: 201 });
    const [hidden] = await server.db.insert(issues).values({ companyId: f.companyId, title: "Private review", visibility: "private",
      status: "in_progress", responsibleUserId: randomUUID() }).returning();
    const [shown, unseen] = await server.db.insert(chatConversations).values([f.issueId, hidden!.id].map(issueId => ({
      companyId: f.companyId, endpointId: endpoint.body.id, issueId, externalConversationId: randomUUID(), externalLabel: "Pull request",
    }))).returning();
    const lines = [
      { repository: "acme/open-repo", number: 11, head: "a".repeat(40), conversationId: shown!.id },
      { repository: "acme/secret-repo", number: 12, head: "b".repeat(40), conversationId: unseen!.id },
      // Its request made no delivery yet, so no task to check it against.
      { repository: "acme/unlinked-repo", number: 13, head: "c".repeat(40), conversationId: null },
    ];
    for (const line of lines) {
      const deliveryId = `review-sweep:13579:${line.number}:${line.head}:1`;
      if (line.conversationId) await server.db.insert(chatDeliveries).values({ companyId: f.companyId, endpointId: endpoint.body.id,
        conversationId: line.conversationId, providerEventId: randomUUID(), deduplicationKey: randomUUID(), eventKind: "mention",
        state: "processed", normalizedEvent: { githubAutomatic: { context: { deliveryId } } } });
      await server.db.insert(chatActions).values({ companyId: f.companyId, endpointId: endpoint.body.id, kind: "github_review_sweep",
        providerActionId: deliveryId, status: "processed", result: { started: true },
        payload: { repositoryId: "13579", repository: line.repository, pullNumber: line.number, headSha: line.head, attempt: 1,
          reason: "no_review_started", sweptAt: Date.now() } });
    }

    const result = await f.request("GET", `/chat-endpoints/${endpoint.body.id}/activity?limit=100`, undefined, f.jwt);
    expect(result, JSON.stringify(result)).toMatchObject({ status: 200 });
    const text = JSON.stringify(result.body);
    expect(result.body.items).toContainEqual(expect.objectContaining({ kind: "repair",
      detail: expect.stringContaining(`acme/open-repo#11 at ${"a".repeat(12)}`) }));
    for (const hiddenText of ["secret-repo", "b".repeat(12), "unlinked-repo", "c".repeat(12)]) expect(text).not.toContain(hiddenText);
  });
});
