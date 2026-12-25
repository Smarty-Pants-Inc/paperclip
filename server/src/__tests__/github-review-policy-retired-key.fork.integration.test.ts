import { describe, expect, it, vi } from "vitest";
import { createConnectionManagementHarness } from "./helpers/connection-management-harness.js";

vi.mock("../services/agent-lifecycle-driver.js", () => ({
  createLifecycleDriver: () => ({ requiredPluginIds: async () => [], runPlugin: async () => "complete", runHost: async () => "complete" }),
}));

// Through the assembled server and its bearer middleware, as the settings page saves a policy.
describe("saving a GitHub review policy that still carries retired settings", () => {
  const harness = createConnectionManagementHarness(() => null);

  it("accepts the retired keys, drops them, and stores neither", async () => {
    const f = await harness.fixture();
    const created = await f.request("POST", `/companies/${f.companyId}/chat-endpoints`, { provider: "github", assignedAgentId: f.agentId, name: "github fixture" });
    expect(created, JSON.stringify(created)).toMatchObject({ status: 201 });
    const path = `/chat-endpoints/${created.body.id}/github/configuration`;
    const current = await f.request("GET", path);
    expect(current, JSON.stringify(current)).toMatchObject({ status: 200 });

    // A policy saved before the settings were retired carries them.
    const retired = structuredClone(current.body.configuration);
    retired.defaults.returnFailuresToRegisteredTask = false;
    retired.defaults.release = { mode: "off", policyFile: ".github/release-policy.json", paths: [] };
    const resaved = await f.request("PUT", path, { expectedRevision: current.body.revision, configuration: retired });
    expect(resaved, JSON.stringify(resaved)).toMatchObject({ status: 200, body: { revision: current.body.revision + 1 } });
    expect(resaved.body.configuration.defaults).not.toHaveProperty("returnFailuresToRegisteredTask");
    const stored = await f.request("GET", path);
    expect(stored.body.configuration.defaults).not.toHaveProperty("returnFailuresToRegisteredTask");
    expect(stored.body.configuration.defaults).not.toHaveProperty("release");

    // Only a boolean is accepted for the return setting; the policy stays strict about every other key.
    const wrongType = structuredClone(stored.body.configuration);
    wrongType.defaults.returnFailuresToRegisteredTask = "yes";
    expect(await f.request("PUT", path, { expectedRevision: stored.body.revision, configuration: wrongType })).toMatchObject({ status: 400 });
    const unknown = structuredClone(stored.body.configuration);
    unknown.defaults.someOtherKey = false;
    expect(await f.request("PUT", path, { expectedRevision: stored.body.revision, configuration: unknown })).toMatchObject({ status: 400 });
  });
});
