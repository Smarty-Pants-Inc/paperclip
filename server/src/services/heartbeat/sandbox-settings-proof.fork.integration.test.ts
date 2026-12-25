// Fork: compare with the environment sums the session writers actually produce. No database or sandbox needed.
import { describe, expect, it } from "vitest";
import { ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION } from "./session-fingerprint-inputs.js";
import { sandboxSettingsChange } from "./sandbox-settings.fork.js";
import { buildEffectiveRunSessionConfigMetadata } from "./workspaces.js";

const config = { provider: "boat", type: "small", from: "original", runnerIdleTimeoutMs: 5_000, ttlSeconds: 900, reuseLease: true };
const selection = (changes: Record<string, unknown> = {}) => ({ selectedEnvironmentId: "original", selectionSource: "agent",
  selectedEnvironment: { id: "original", driver: "sandbox", config: { ...config, ...changes } }, executionPolicy: null });
const pool = { retainEnvironmentConfigKeys: ENVIRONMENT_CONFIG_KEYS_HASHED_BEFORE_POOL_EXCLUSION };
const writers = [{}, { retainPiEnvironmentLifecycle: true }, pool, { ...pool, retainPiEnvironmentLifecycle: true }, { legacyComposition: true }];
async function savedBy(writer: typeof writers[number]) {
  const saved = await buildEffectiveRunSessionConfigMetadata({ adapterType: "paperclip_runner", effectiveAdapterConfig: { provider: "pi_rpc" },
    agentRuntimeConfig: {}, issueOverrides: null, workspaceConfig: {}, environment: selection(), environmentEnv: null, projectEnv: null,
    routineEnv: null, runtimeSkills: [], ...writer });
  return saved.categoryFingerprints.environment;
}

describe("a change of sandbox creation settings", () => {
  it.each(writers)("recognizes only the exact previous environment for writer %j", async writer => {
    const saved = await savedBy(writer);
    const now = selection({ type: "large", setupScript: "echo ready" });
    expect(sandboxSettingsChange(now, config, saved)).toBe("settings");
    expect(sandboxSettingsChange(now, { ...config, type: "default" }, saved)).toBeNull();
    expect(sandboxSettingsChange(now, config, `${saved}0`)).toBeNull();
    expect(sandboxSettingsChange({ ...now, selectedEnvironmentId: "other", selectedEnvironment: { ...now.selectedEnvironment, id: "other" } }, config, saved)).toBeNull();
  });

  it("keeps the list closed and distinguishes the image from other settings", async () => {
    const saved = await savedBy({});
    const changed = (values: Record<string, unknown>) => sandboxSettingsChange(selection(values), config, saved);
    expect(changed({ snapshot: "second" })).toBe("image");
    expect(changed({ hydrationWaitMs: 30_000 })).toBe("settings");
    expect(changed({ preparedInstructions: `${"a".repeat(64)}:${"b".repeat(64)}` })).toBe("settings");
    for (const change of [{ network: "elsewhere" }, { piHistoryConfig: "another-store" }, { provider: "other" }, { notYetKnown: true }]) {
      expect(changed({ type: "large", ...change })).toBeNull();
    }
    expect(sandboxSettingsChange(selection({ type: "large" }), { ...config, provider: "other" }, saved)).toBeNull();
  });
});
