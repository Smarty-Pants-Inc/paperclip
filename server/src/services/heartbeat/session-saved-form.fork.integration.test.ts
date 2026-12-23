// Fork: the switch "only managed sandboxes" does not end a conversation (session-preparation.ts). The form in which a conversation
// is saved did not change for that, so a server from before and this one read each other's rows.
// managed-sandbox-switch-keeps-conversation.fork.integration.test.ts shows it with the real queue and the saved row.
import { describe, expect, it } from "vitest";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";

describe("the fingerprint that a conversation is saved with", () => {
  // Taken from the code before this change. A conversation that it saved, and one that a server from before goes on with later, still fits.
  it.each([[false, "v1:sha256:4a5100d83153eb8336c06b085fbb9d4b26127644c017f10a4741794481f0ca47"], [true, "v1:sha256:db8a45ba93f1704835de869dea5f0d85291664b7897e418977c85a8961b721b4"]])("is the one of before, with the switch as it stood (%s)", async (managedSandboxOnly, saved) => {
    const { fingerprint } = await buildEffectiveRunSessionConfigMetadata({
      adapterType: "paperclip_runner", effectiveAdapterConfig: { provider: "pi_rpc", model: "example/first", lifecycleMode: "warm", idleTimeoutMs: 600_000 },
      agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: { requestedMode: "shared_workspace", effectiveMode: "shared_workspace" },
      environment: { selectionSource: "default", selectedEnvironmentId: "box", selectedEnvironment: { id: "box", driver: "sandbox", config: { provider: "boat", reuseLease: true }, configRevisionAt: null },
        executionPolicy: { executionMode: undefined, managedSandboxOnly } },
      environmentEnv: null, projectEnv: null, routineEnv: null, runtimeSkills: [],
    });
    expect(fingerprint).toBe(saved);
  });
});
