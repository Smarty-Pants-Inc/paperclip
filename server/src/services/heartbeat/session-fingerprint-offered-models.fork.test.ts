import { describe, expect, it } from "vitest";
import {
  buildEffectiveRunSessionConfigMetadata,
  resolveTaskSessionConfigFreshness,
} from "./workspaces.js";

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

describe("session fingerprint and the managed AI connection's offer-only routing fields", () => {
  const route = {
    kind: "gateway",
    protocol: "responses",
    auth: "bearer",
    baseUrl: "https://gateway.example.test/v1",
    harnesses: ["codex_local"],
    models: [{ id: "model-a", label: "Model A" }],
  };
  const routedInput = (patch: { routing?: Record<string, unknown>; adapterConfig?: Record<string, unknown> } = {}): MetadataInput => ({
    ...baseInput,
    effectiveAdapterConfig: {
      ...baseInput.effectiveAdapterConfig,
      ...(patch.adapterConfig ?? {}),
      managedAiRouting: { ...route, ...(patch.routing ?? {}) },
    },
  });
  const freshnessBetween = async (savedInput: MetadataInput, nextInput: MetadataInput) => {
    const saved = await buildEffectiveRunSessionConfigMetadata(savedInput);
    const configMetadata = await buildEffectiveRunSessionConfigMetadata(nextInput);
    return resolveTaskSessionConfigFreshness({
      hasTaskSession: true, configuredModel: "model-a", configMetadata,
      taskSessionParams: {
        __paperclipConfiguredModel: "model-a", __paperclipConfigFingerprint: saved.fingerprint,
        __paperclipConfigFingerprintVersion: saved.version, __paperclipConfigCategoryFingerprints: saved.categoryFingerprints,
      },
    });
  };

  it("continues when the connection only appends offered models or harnesses, or relabels a model", async () => {
    const saved = routedInput();
    for (const [label, routing] of [
      ["appended offered model", { models: [...route.models, { id: "model-b", label: "Model B" }] }],
      ["relabelled offered model", { models: [{ id: "model-a", label: "Renamed A" }] }],
      ["appended offered harness", { harnesses: ["codex_local", "pi_rpc"] }],
    ] as const) {
      expect(await freshnessBetween(saved, routedInput({ routing })), label).toMatchObject({ reset: false, changedCategories: [] });
    }
  });

  it.each<[string, MetadataInput]>([
    ["the routing base URL", routedInput({ routing: { baseUrl: "https://other-gateway.example.test/v1" } })],
    ["the routing protocol", routedInput({ routing: { protocol: "messages" } })],
    ["the routing plugin key", routedInput({ routing: { kind: "plugin", pluginKey: "other-plugin" } })],
    ["the agent's own model", routedInput({ adapterConfig: { model: "model-b" } })],
  ])("still starts over for %s", async (_label, next) => {
    expect(await freshnessBetween(routedInput(), next)).toMatchObject({ reset: true, changedCategories: ["adapterConfig"] });
  });
});
