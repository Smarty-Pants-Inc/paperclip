import { randomUUID } from "node:crypto";
import { afterAll, beforeAll, expect, it } from "vitest";
import { agents } from "@paperclipai/db";
import type { AdapterEnvironmentCheck } from "@paperclipai/adapter-utils";
import { registerServerAdapter, unregisterServerAdapter } from "../adapters/registry.js";
import { agentHarnessVerificationService } from "../services/agent-harness-verification.js";
import { createPluginWorkerManager } from "../services/plugin-worker-manager.js";
import { describeEmbeddedPostgres, seedCompanyWithBoardAccess, useEmbeddedPostgres } from "./helpers/route-test-harness.js";

// test-budget:allow-standalone-db: the external adapter registration is local to this suite.
describeEmbeddedPostgres("harness verification keeps the environment check", () => {
  const ctx = useEmbeddedPostgres("harness-checks-");
  const adapterType = `probe-${randomUUID()}`;

  // An external adapter can report several failed checks in one probe. Register a
  // separate provider through the extension API; never replace a built-in adapter.
  beforeAll(() => {
    registerServerAdapter({
      type: adapterType,
      async execute() { throw new Error("Verification must not execute the agent"); },
      async testEnvironment({ config }) {
        return { adapterType, status: "fail", testedAt: new Date().toISOString(),
          checks: config.checks as AdapterEnvironmentCheck[] };
      },
    });
  });
  afterAll(() => unregisterServerAdapter(adapterType));

  async function verify(checks: AdapterEnvironmentCheck[]) {
    const { companyId } = await seedCompanyWithBoardAccess(ctx.db, "Harness verification");
    const [agent] = await ctx.db.insert(agents).values({
      companyId, name: "Probe", adapterType, adapterConfig: { checks }, lifecycleState: "verifying",
    }).returning();
    const verifier = agentHarnessVerificationService(ctx.db, createPluginWorkerManager());
    return verifier.verify(agent!);
  }

  it("keeps the code of the first retryable error check, never its message", async () => {
    const probe = verify([
      { code: "probe_warning", level: "warn", message: "private provider warning", retryable: true },
      { code: "opencode_cwd_invalid", level: "error", message: "private provider output", retryable: true },
      { code: "opencode_command_unresolvable", level: "error", message: "second check", retryable: true },
    ]);
    await expect(probe).rejects.toMatchObject({ code: "test_environment_unavailable", environmentCheck: "opencode_cwd_invalid" });
    await expect(probe).rejects.not.toThrow(/private provider/);
    expect(JSON.stringify(await probe.catch(error => error))).not.toContain("private provider");
  });

  it("keeps no environment check for a configuration failure", async () => {
    const probe = verify([{ code: "opencode_command_unresolvable", level: "error", message: "Command not found" }]);
    await expect(probe).rejects.toMatchObject({ code: "harness_command_unavailable" });
    await expect(probe).rejects.not.toHaveProperty("environmentCheck");
  });
});
