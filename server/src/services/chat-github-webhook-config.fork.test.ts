import { describe, expect, it, vi } from "vitest";
import { listGitHubAppWebhookDeliveries, readGitHubAppWebhookConfig } from "./chat-github-webhook-config.js";

const appToken = "test-app-jwt-private";
const deliveredAt = "2026-09-08T18:32:39.082Z";
const delivery = {
  id: "3841617089160847360",
  guid: "ab0f5340-abb3-11f1-9eed-2b258532ab82",
  delivered_at: deliveredAt,
  redelivery: false,
  status_code: 502,
  event: "issue_comment",
  action: "created",
  installation_id: "9007199254740997",
  repository_id: "9007199254740999",
  throttled_at: null,
};
// Numeric ids as genuine JSON number tokens, without rounding them.
function losslessJson(value: unknown, headers?: HeadersInit) {
  return new Response(JSON.stringify(value).replace(/"(id|installation_id|repository_id)":"([0-9]+)"/g, '"$1":$2'), { headers });
}

describe("GitHub App webhook recovery beside the app's other events", () => {
  it("an entry of a kind that recovery never uses cannot stop the list, whatever it holds", async () => {
    // Shapes GitHub sends beside comments: an event with a digit, an action the sender named, a missing id.
    const others = [
      { ...delivery, event: "projects_v2_item", action: "edited", repository_id: null },
      { ...delivery, event: "repository_dispatch", action: "Deploy-42.production" },
      { ...delivery, event: "check_run", guid: "not-a-guid", status_code: "OK", installation_id: "none" },
      { ...delivery, id: 0, event: "check_run", installation_id: 0, repository_id: 1.5 },
    ];
    const fetch = vi.fn(async () => losslessJson([others[0], delivery, ...others.slice(1)]));
    const result = await listGitHubAppWebhookDeliveries({ fetch, appToken });
    expect(result.deliveries.map((item) => [item.event, item.statusCode])).toEqual([["other", null], ["issue_comment", 502], ["other", null], ["other", null], ["other", null]]);
    // Their times still move the scan on.
    expect(result.deliveries.map((item) => item.deliveredAt)).toEqual(Array(5).fill(deliveredAt));
  });

  it("says which call and which field of an answer it could not read, and nothing of its content", async () => {
    const failure = async (work: Promise<unknown>) => await work.then(() => null, (error: Error) => error);
    const list = await failure(listGitHubAppWebhookDeliveries({ fetch: vi.fn(async () => losslessJson([{ ...delivery, installation_id: "private-value" }])), appToken }));
    expect(list?.message).toBe("GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call deliveries; field installation_id).");
    // A number that is no id is refused on a row that counts.
    const zero = await failure(listGitHubAppWebhookDeliveries({ fetch: vi.fn(async () => losslessJson([{ ...delivery, installation_id: 0 }])), appToken }));
    expect(zero?.message).toBe("GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call deliveries; field installation_id).");
    const page = await failure(listGitHubAppWebhookDeliveries({ fetch: vi.fn(async () => losslessJson([], { link: "<https://private.example/x>; rel=\"next\"" })), appToken }));
    expect(page?.message).toBe("GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call deliveries; field link).");
    const config = await failure(readGitHubAppWebhookConfig({ fetch: vi.fn(async () => losslessJson({ url: "http://private.example", content_type: "json", insecure_ssl: "0" })), appToken }));
    expect(config?.message).toBe("GitHub webhook recovery could not be confirmed (github_webhook_recovery_invalid_response; call config; field url).");
  });
});
