import { beforeAll, expect, it } from "vitest";
import { chatGitHubConfigurations } from "@paperclipai/db";
import { githubChatManagementService } from "../../services/chat-github-management.js";
import { type TestDb, describeEmbeddedPostgres, makeThread, makeMessage } from "./providers.js";
import { createChatChannelHarness } from "./harness.js";
import { createGitHubHarness } from "./github-harness.js";

// Code from a pull request whose head is in another repository must never
// reach the assigned agent's box, which holds the company's credentials,
// whoever asks and whichever way the request arrives.
describeEmbeddedPostgres("chat channels: github fork heads", () => {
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
    return configured;
  }

  it("starts no work from a mention whose event names a head in another repository", async () => {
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

  it("wakes the agent for a pull request message only after GitHub confirms the head is in the same repository", async () => {
    const { callbacks, endpoint, service, wakeup, setSupplementalProviderFetch } = await reviewEndpoint();
    // The issue_comment that carries a mention does not say where the head is.
    const heads = new Map<string, { full_name: string } | null | "unavailable">([
      ["81", { full_name: "outsider/paperclip" }],
      ["82", null],
      ["83", "unavailable"],
      ["84", { full_name: "PaperclipAI/Paperclip" }],
    ]);
    setSupplementalProviderFetch(async (input) => {
      const read = /\/repos\/paperclipai\/paperclip\/pulls\/([1-9][0-9]*)$/.exec(new URL(String(input)).pathname);
      const head = read ? heads.get(read[1]) : undefined;
      if (head === undefined) return undefined;
      if (head === "unavailable") return Response.json({ message: "unavailable" }, { status: 502 });
      return Response.json({ head: { repo: head }, base: { repo: { full_name: "paperclipai/paperclip" } } });
    });
    const send = (pull: string) => deliverMessage({
      callbacks, endpointId: endpoint.id, provider: "github",
      thread: makeThread({ channelId: "paperclipai/paperclip", id: `github:paperclipai/paperclip:${pull}`, name: "paperclipai/paperclip" }).thread,
      message: makeMessage({ id: `${pull}001`, text: "@maya run the tests", mentioned: true, userId: guestBotId, userName: "fleet-write" }),
      trigger: "mention",
    });

    for (const pull of ["81", "82", "83"]) await send(pull);
    expect(await service.listConversations(endpoint.id)).toHaveLength(3);
    expect(wakeup).not.toHaveBeenCalled();

    await send("84");
    await expect.poll(() => wakeup.mock.calls.length).toBe(1);
    await service.shutdown();
  });
});
