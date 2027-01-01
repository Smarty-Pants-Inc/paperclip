import { and, eq } from "drizzle-orm";
import { afterEach, describe, expect, it, vi } from "vitest";
import { toolProfiles } from "@paperclipai/db";
import { toolAccessService } from "../services/tool-access.js";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { MADE_UP_ITEM_ID, MADE_UP_ONEPASSWORD_TOKEN, MADE_UP_VAULT_ID, madeUpOnePassword } from "./helpers/onepassword-made-up-worker.js";

vi.mock("node:worker_threads", async (importOriginal) =>
  (await import("./helpers/onepassword-made-up-worker.js")).withMadeUpOnePasswordWorker(await importOriginal()));
// The harness needs an agent that is ready. The lifecycle driver starts programs on a host, which a test has not.
vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

// An outside client of a named gateway speaks MCP. A refused call has to answer in that protocol.
describe("a refused tool call over a named gateway", () => {
  const harness = createConnectionManagementHarness(() => null);
  afterEach(() => { madeUpOnePassword.refusal = null; });

  async function setup() {
    const f = await harness.fixture();
    const { db, apiUrl } = harness.server;
    const service = toolAccessService(db, { deploymentMode: "authenticated" });
    const actor = { actorType: "user" as const, actorId: f.userId };
    const connected = await service.connectGalleryApp(f.companyId, { galleryKey: "1password",
      connectionMethodKey: "service-account", credentialValues: { "credentials.authorization": MADE_UP_ONEPASSWORD_TOKEN } }, actor);
    await service.finishGalleryAppConnection(f.companyId, connected.connectionId, {
      enabledCatalogEntryIds: connected.catalog.map((entry) => entry.id), askFirstCatalogEntryIds: [], access: { agentIds: [f.agentId] },
    }, actor);
    const [profile] = await db.select().from(toolProfiles)
      .where(and(eq(toolProfiles.companyId, f.companyId), eq(toolProfiles.profileKey, `app:${connected.connectionId}`)));
    const cookie = await harness.server.humanSession(f.userId);
    const person = async (path: string, body: unknown) => {
      const response = await fetch(`${apiUrl}/api${path}`, { method: "POST",
        headers: { cookie, origin: apiUrl, "Content-Type": "application/json" }, body: JSON.stringify(body) });
      return response.json() as Promise<any>;
    };
    const gateway = await person(`/companies/${f.companyId}/tools/gateways`, { name: "Client", slug: "client", profileId: profile!.id, agentId: f.agentId });
    const token = await person(`/tool-gateway/gateways/${gateway.id}/tokens`, { companyId: f.companyId, name: "Client", clientLabel: "client" });
    const rpc = async (method: string, params?: unknown) => {
      const response = await fetch(`${apiUrl}/mcp/gateways/${gateway.gatewayPublicId}`, { method: "POST",
        headers: { Authorization: `Bearer ${token.token}`, "Content-Type": "application/json" },
        body: JSON.stringify({ jsonrpc: "2.0", id: 7, method, params }) });
      return { status: response.status, body: await response.json() as any };
    };
    const listed = await rpc("tools/list");
    const deleteItem = (listed.body.result.tools as Array<{ name: string }>).find((tool) => tool.name.endsWith("delete-item"))!;
    const call = (itemId: string) => rpc("tools/call",
      { name: deleteItem.name, arguments: { vaultId: MADE_UP_VAULT_ID, itemId } });
    return { call };
  }

  it("answers bad arguments as a failed tool result, with the message only", async () => {
    const f = await setup();

    expect(await f.call("not an id")).toEqual({ status: 200, body: { jsonrpc: "2.0", id: 7,
      result: { content: [{ type: "text", text: "Invalid 1Password action arguments" }], isError: true } } });
  });

  it("answers another refusal as a protocol error with the request's id and the same status", async () => {
    const f = await setup();
    madeUpOnePassword.refusal = "onepassword_access_denied";

    const answer = await f.call(MADE_UP_ITEM_ID);

    expect(answer).toEqual({ status: 403, body: { jsonrpc: "2.0", id: 7,
      error: { code: -32000, message: expect.stringContaining("1Password denied this action.") } } });
  });
});
