import { and, eq } from "drizzle-orm";
import { beforeAll, expect, it } from "vitest";
import { chatGitHubConfigurations } from "@paperclipai/db";
import { githubChatManagementService } from "../../services/chat-github-management.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";

// The review endpoint admits a GitHub sender only through its saved
// configuration: a linked member, or a listed guest with an active sponsor.
// Code from a pull request whose head is in another repository must never
// reach the assigned agent's box, whoever asks.
describeEmbeddedPostgres("chat channels: github outside senders and fork heads", () => {
  const h = createChatChannelHarness();
  let db!: TestDb;
  beforeAll(() => { db = h.db; });
  const gh = createGitHubHarness(h);
  const { seedCompany, readChatDeliveriesByEndpointId, deliverMessage } = h;
  const { signedGitHubWebhookRequest, configuredGitHubEndpoint } = gh;
  const guestBotId = "5555";

  async function reviewEndpoint() {
    const fixture = await seedCompany();
    const configured = await configuredGitHubEndpoint(fixture);
    const { endpoint, service } = configured;
    await service.update(endpoint.id, { allowUnlinkedPeople: true }, "owner-user");
    const config = await githubChatManagementService(db).configuration(endpoint.id, "owner-user");
    await db.insert(chatGitHubConfigurations).values({
      companyId: fixture.companyId,
      endpointId: endpoint.id,
      configuration: {
        ...config.configuration,
        toolsEnabled: true,
        memberAccess: "all_linked",
        people: [{
          githubUserId: guestBotId, login: "fleet-write[bot]", kind: "guest",
          sponsorUserId: "owner-user", permissionProfile: "restricted",
        }],
      },
      updatedByUserId: "owner-user",
    });
    return { ...configured, fixture };
  }

  it("filters an outside person's mention and admits the listed guest's", async () => {
    const { callbacks, endpoint, service } = await reviewEndpoint();
    const thread = makeThread({
      channelId: "paperclipai/paperclip",
      id: "github:paperclipai/paperclip:77",
      name: "paperclipai/paperclip",
    });
    const send = (id: string, userId: string) => deliverMessage({
      callbacks, endpointId: endpoint.id, provider: "github", thread: thread.thread,
      message: makeMessage({ id, text: "@maya review this", mentioned: true, userId, userName: `user-${userId}` }),
      trigger: "mention",
    });

    await send("77001", "9999");
    expect(await service.listConversations(endpoint.id)).toEqual([]);
    expect(await readChatDeliveriesByEndpointId(endpoint.id)).toEqual([
      expect.objectContaining({ state: "filtered" }),
    ]);

    await send("77002", guestBotId);
    expect(await service.listConversations(endpoint.id)).toHaveLength(1);
    await service.shutdown();
  });

  it("starts no work from a mention on a pull request whose head is in another repository", async () => {
    const { endpoint, service, webhookSecret } = await reviewEndpoint();
    const current = await service.get(endpoint.id);
    const mention = (delivery: string, headRepository: string | null) => service.handleWebhook(
      endpoint.publicId,
      "github",
      signedGitHubWebhookRequest({
        delivery,
        event: "pull_request_review_comment",
        webhookSecret,
        payload: {
          action: "created",
          installation: { id: 2468 },
          repository: { id: 97531, full_name: "paperclipai/paperclip" },
          sender: { id: Number(guestBotId), login: "fleet-write", type: "User" },
          pull_request: {
            number: 78, body: null,
            head: { sha: "b".repeat(40), repo: headRepository === null ? null : { full_name: headRepository } },
          },
          comment: { id: 7801, body: `@${current.botUsername} please run the tests` },
        },
      }),
    );

    for (const [delivery, head] of [["fork-78", "outsider/paperclip"], ["deleted-fork-78", null]] as const) {
      const response = await mention(delivery, head);
      expect(await response.text()).toBe("ignored");
    }
    expect(await service.listConversations(endpoint.id)).toEqual([]);
    const filtered = (await readChatDeliveriesByEndpointId(endpoint.id))
      .filter((delivery) => delivery.state === "filtered");
    expect(filtered).toHaveLength(2);
    for (const delivery of filtered)
      expect(delivery.redactedError).toContain("head is in another repository");
    await service.shutdown();
  });
});
