import { describe, expect, it } from "vitest";
import { buildEffectiveRunSessionConfigMetadata, resolveTaskSessionConfigFreshness } from "./workspaces.js";

// Ours, beside the upstream suite (session-fingerprint-inputs.test.ts): an agent's own chat delivery default
// (runtimeConfig.heartbeat.chatDelivery) lives in heartbeat, which the session fingerprint leaves out, so changing it
// never starts a new session. The input below is the upstream suite's base input.
type MetadataInput = Parameters<typeof buildEffectiveRunSessionConfigMetadata>[0];

const baseInput: MetadataInput = {
  adapterType: "paperclip_runner",
  effectiveAdapterConfig: {
    provider: "codex", model: "model-a", codexPermissionMode: "never", lifecycleMode: "warm",
    idleTimeoutMs: 60_000, timeoutSec: 0, graceSec: 15, opencodePermissionMode: "allow", acpxPermissionMode: "approve-all",
  },
  agentRuntimeConfig: { aiConnection: { mode: "shared", grantId: "grant-1" }, heartbeat: { enabled: false, maxConcurrentRuns: 20 } },
  issueOverrides: null,
  workspaceConfig: { requestedMode: "agent_default", effectiveMode: "agent_default" },
  environment: {
    selectionSource: "agent_default",
    selectedEnvironmentId: "environment-1",
    selectedEnvironment: {
      id: "environment-1", driver: "plugin", configRevisionAt: "2099-01-01T00:00:00.000Z",
      config: { pluginKey: "plugin-a", driverKey: "tasks", driverConfig: { image: "image-a" }, runnerIdleTimeoutMs: 60_000 },
    },
  },
  environmentEnv: null,
  projectEnv: null,
  routineEnv: null,
  runtimeSkills: [],
  agentConfigRevision: { id: "revision-1", changedKeys: ["adapterConfig"], configRevisionAt: "2099-01-01T00:00:00.000Z" },
};

async function freshness(next: Partial<MetadataInput>) {
  const saved = await buildEffectiveRunSessionConfigMetadata(baseInput);
  const configMetadata = await buildEffectiveRunSessionConfigMetadata({ ...baseInput, ...next });
  return resolveTaskSessionConfigFreshness({
    hasTaskSession: true, configuredModel: "model-a", configMetadata, compatibleConfigMetadata: [],
    taskSessionParams: {
      __paperclipConfiguredModel: "model-a", __paperclipConfigFingerprint: saved.fingerprint,
      __paperclipConfigFingerprintVersion: saved.version, __paperclipConfigCategoryFingerprints: saved.categoryFingerprints,
    },
  });
}

describe("an agent's chat delivery default keeps the session", () => {
  it.each<[string, Partial<MetadataInput>]>([
    ["the agent's default chat delivery (steer, queue or interrupt)",
      { agentRuntimeConfig: { ...baseInput.agentRuntimeConfig as object, heartbeat: { enabled: false, maxConcurrentRuns: 20, chatDelivery: "interrupt" } } }],
    ["the agent's default chat delivery changed to queue",
      { agentRuntimeConfig: { ...baseInput.agentRuntimeConfig as object, heartbeat: { enabled: false, maxConcurrentRuns: 20, chatDelivery: "queue" } } }],
  ])("does not reset for %s", async (_label, next) => {
    expect(await freshness(next)).toMatchObject({ reset: false, changedCategories: [] });
  });
});
