import { and, eq } from "drizzle-orm";
import { describe, expect, it, vi } from "vitest";
import { toolInvocations, toolPolicies, toolRateLimitCounters } from "@paperclipai/db";
import { toolAccessService } from "../services/tool-access.js";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { MADE_UP_ITEM_ID, MADE_UP_ONEPASSWORD_TOKEN, MADE_UP_VAULT_ID } from "./helpers/onepassword-made-up-worker.js";

vi.mock("node:worker_threads", async (importOriginal) =>
  (await import("./helpers/onepassword-made-up-worker.js")).withMadeUpOnePasswordWorker(await importOriginal()));
// The harness needs an agent that is ready. The lifecycle driver starts programs on a host, which a test has not.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

// A call that the provider's own check refuses gets no approval card. It must not use up the allowance either.
describe("a call refused for bad arguments and the rate limit", () => {
  const harness = createConnectionManagementHarness(() => null);
  const good = { vaultId: MADE_UP_VAULT_ID, itemId: MADE_UP_ITEM_ID };
  const bad = { vaultId: MADE_UP_VAULT_ID, itemId: "not an id" };

  async function setup(options: { askFirst: boolean }) {
    const f = await harness.fixture();
    const { db, apiUrl } = harness.server;
    const service = toolAccessService(db, { deploymentMode: "authenticated" });
    const actor = { actorType: "user" as const, actorId: f.userId };
    const connected = await service.connectGalleryApp(f.companyId, { galleryKey: "1password",
      connectionMethodKey: "service-account", credentialValues: { "credentials.authorization": MADE_UP_ONEPASSWORD_TOKEN } }, actor);
    const deleteItem = connected.catalog.find((entry) => entry.toolName === "onepassword_delete_item")!;
    await service.finishGalleryAppConnection(f.companyId, connected.connectionId, {
      enabledCatalogEntryIds: connected.catalog.map((entry) => entry.id),
      askFirstCatalogEntryIds: options.askFirst ? [deleteItem.id] : [], access: { agentIds: [f.agentId] },
    }, actor);
    await db.insert(toolPolicies).values({ companyId: f.companyId, name: "Three an hour", policyType: "rate_limit",
      priority: 1, selectors: { catalogEntryId: deleteItem.id },
      config: { rateLimit: { limit: 3, windowSeconds: 3600, keyBy: ["agent"] } } });

    const post = async (path: string, headers: Record<string, string>, body: unknown) => {
      const response = await fetch(`${apiUrl}/api${path}`, { method: "POST",
        headers: { ...headers, "Content-Type": "application/json" }, body: JSON.stringify(body) });
      return { status: response.status, body: await response.json().catch(() => null) as any };
    };
    const opened = await post("/tool-gateway/sessions", { Authorization: `Bearer ${f.jwt}` }, { issueId: f.issueId });
    expect(opened.status, JSON.stringify(opened.body)).toBe(201);
    const session = { "x-paperclip-tool-gateway-token": opened.body.token as string };
    const listed = await fetch(`${apiUrl}/api/tool-gateway/tools`, { headers: session });
    const tool = (await listed.json() as Array<{ name: string; upstreamToolName?: string }>)
      .find((entry) => entry.upstreamToolName === "onepassword_delete_item")!;
    const call = (parameters: unknown) => post("/tool-gateway/tools/call", session, { tool: tool.name, parameters });
    const cookie = await harness.server.humanSession(f.userId);
    const testCall = (parameters: unknown) => post(`/tool-connections/${connected.connectionId}/test-calls`,
      { cookie, origin: apiUrl }, { agentId: f.agentId, toolName: "onepassword_delete_item", parameters });
    const used = async () => (await db.select().from(toolRateLimitCounters).where(eq(toolRateLimitCounters.companyId, f.companyId)))
      .reduce((sum, counter) => sum + counter.limit - counter.remaining, 0);
    const rateLimitedRows = () => db.select().from(toolInvocations)
      .where(and(eq(toolInvocations.companyId, f.companyId), eq(toolInvocations.status, "rate_limited")));
    return { call, testCall, used, rateLimitedRows };
  }

  it("uses no allowance for refused calls of an ask-first action", async () => {
    const f = await setup({ askFirst: true });

    for (let i = 0; i < 5; i++) {
      expect(await f.call(bad)).toMatchObject({ status: 400, body: { reasonCode: "approval_target_invalid" } });
    }

    expect(await f.used()).toBe(0);
    expect(await f.rateLimitedRows()).toEqual([]);
    expect(await f.call(good)).toMatchObject({ status: 409, body: { reasonCode: "approval_required" } });
    expect(await f.used()).toBe(1);
  });

  it("uses no allowance for refused test calls of an ask-first action", async () => {
    const f = await setup({ askFirst: true });

    for (let i = 0; i < 5; i++) {
      expect(await f.testCall(bad)).toMatchObject({ status: 400, body: { reasonCode: "approval_target_invalid" } });
    }

    expect(await f.used()).toBe(0);
    expect(await f.rateLimitedRows()).toEqual([]);
    const asked = await f.testCall(good);
    expect(asked.status, JSON.stringify(asked.body)).toBe(200);
    expect(await f.used()).toBe(1);
  });

  it("still counts each call that is decided without an approval", async () => {
    const f = await setup({ askFirst: false });

    // Different arguments each time: the same call again in a run is answered from its first record.
    for (let i = 0; i < 3; i++) expect((await f.call({ ...bad, itemId: `not an id ${i}` })).status).toBe(400);

    expect(await f.used()).toBe(3);
    expect(await f.call(good)).toMatchObject({ status: 429, body: { reasonCode: "rate_limited" } });
  });
});
