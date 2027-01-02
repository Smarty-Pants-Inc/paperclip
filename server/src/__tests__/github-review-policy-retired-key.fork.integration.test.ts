import { chatEndpointResources } from "@paperclipai/db";
import { beforeAll, describe, expect, it, vi } from "vitest";
import { writeProbeCommand, createConnectionManagementHarness } from "./helpers/connection-management-harness.js";
import { fakeCodexAppServer } from "./helpers/native-restart-fixture.js";

let providerCommand: string;
vi.mock("../../../packages/paperclip-runner/src/drivers/codex/codex-command.js", async (importOriginal) => {
  const original = await importOriginal<typeof import("../../../packages/paperclip-runner/src/drivers/codex/codex-command.js")>();
  return { ...original, resolveCodexCommand: () => providerCommand };
});

// Through the assembled server and its bearer middleware, as the settings page saves a policy.
describe("GitHub review policy compatibility", () => {
  const harness = createConnectionManagementHarness(() => null);
  beforeAll(async () => { providerCommand = await writeProbeCommand(harness.server, fakeCodexAppServer); });

  it.each([
    { scope: "defaults", release: { mode: "off", policyFile: ".github/release-policy.json", paths: [] } },
    { scope: "repository override", release: "obsolete" },
  ])("discards retired settings when saving $scope", async ({ scope, release }) => {
    const f = await harness.fixture();
    const created = await f.request("POST", `/companies/${f.companyId}/chat-endpoints`, { provider: "github", assignedAgentId: f.agentId, name: "github fixture" });
    expect(created, JSON.stringify(created)).toMatchObject({ status: 201 });
    const path = `/chat-endpoints/${created.body.id}/github/configuration`;
    const current = await f.request("GET", path);
    expect(current, JSON.stringify(current)).toMatchObject({ status: 200 });

    const expected = structuredClone(current.body.configuration);
    const repositoryId = "42";
    if (scope === "repository override") {
      // Overrides must belong to a repository on this installation.
      await harness.server.db.insert(chatEndpointResources).values({
        companyId: f.companyId,
        endpointId: created.body.id,
        type: "repository",
        providerResourceId: "org/project",
        label: "org/project",
        metadata: { providerRepositoryId: repositoryId },
      });
      expected.repositories[repositoryId] = { reviewDrafts: true };
    } else {
      expected.defaults.reviewDrafts = true;
    }

    const save = (extra: Record<string, unknown>) => {
      const configuration = structuredClone(expected);
      const policy = scope === "defaults" ? configuration.defaults : configuration.repositories[repositoryId];
      Object.assign(policy, extra);
      return f.request("PUT", path, { expectedRevision: current.body.revision, configuration });
    };
    expect((await save({ returnFailuresToRegisteredTask: "yes" })).status).toBe(400);
    expect((await save({ someOtherKey: false })).status).toBe(400);

    const saved = await save({ release, returnFailuresToRegisteredTask: false });
    expect(saved, JSON.stringify(saved)).toMatchObject({ status: 200, body: { revision: current.body.revision + 1 } });
    expect(saved.body.configuration).toEqual(expected);
    const stored = await f.request("GET", path);
    expect(stored.status).toBe(200);
    expect(stored.body.configuration).toEqual(expected);
  });
});
