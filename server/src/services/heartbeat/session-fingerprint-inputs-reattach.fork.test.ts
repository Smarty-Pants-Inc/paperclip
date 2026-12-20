import { describe, expect, it } from "vitest";
import { PI_REATTACH_ENVIRONMENT_CONFIG_KEYS, sessionEnvironment } from "./session-fingerprint-inputs.js";

/**
 * Fork: environment changes that only re-attach a Pi session (its pack 'from' included) must not start its kept
 * conversation over, while a non-Pi turn and a move to another environment still start fresh.
 */
describe("session environment fingerprint for a Pi turn", () => {
  const environmentInput = (
    configPatch: Record<string, unknown> = {},
    selectedPatch: Record<string, unknown> = {},
    selectionPatch: Record<string, unknown> = {},
  ) => ({
    selectionSource: "agent_default",
    selectedEnvironmentId: "environment-1",
    ...selectionPatch,
    selectedEnvironment: {
      id: "environment-1",
      driver: "plugin",
      configRevisionAt: "2099-01-01T00:00:00.000Z",
      ...selectedPatch,
      config: {
        pluginKey: "plugin-a",
        driverKey: "tasks",
        driverConfig: { image: "image-a" },
        runnerLifecycleMode: "warm",
        runnerIdleTimeoutMs: 60_000,
        reuseLease: false,
        from: "pack-a",
        ...configPatch,
      },
    },
    executionPolicy: { mode: "default" },
  });

  const reattachConfigChanges: Array<[string, unknown]> = [
    ["from", "pack-b"],
    ["runnerLifecycleMode", "per_turn"],
    ["runnerIdleTimeoutMs", 300_000],
    ["reuseLease", true],
  ];

  it("ignores a change to each re-attach config key for a Pi turn", () => {
    expect(reattachConfigChanges.map(([key]) => key).sort()).toEqual([...PI_REATTACH_ENVIRONMENT_CONFIG_KEYS].sort());
    const saved = sessionEnvironment(environmentInput(), { piReattach: true });
    for (const [key, value] of reattachConfigChanges) {
      expect(
        sessionEnvironment(environmentInput({ [key]: value }), { piReattach: true }),
        `${key} should not reach a re-attached Pi session's environment fingerprint`,
      ).toEqual(saved);
    }
  });

  it("hashes a 'from' change for a non-Pi turn", () => {
    const saved = sessionEnvironment(environmentInput(), { piReattach: false });
    expect(sessionEnvironment(environmentInput({ from: "pack-b" }), { piReattach: false })).not.toEqual(saved);
  });

  it("hashes a change of the selected environment's id for both Pi and non-Pi turns", () => {
    for (const piReattach of [true, false]) {
      const saved = sessionEnvironment(environmentInput(), { piReattach });
      expect(
        sessionEnvironment(environmentInput({}, { id: "environment-2" }), { piReattach }),
        `selected environment id, piReattach=${piReattach}`,
      ).not.toEqual(saved);
      expect(
        sessionEnvironment(environmentInput({}, {}, { selectedEnvironmentId: "environment-2" }), { piReattach }),
        `selectedEnvironmentId, piReattach=${piReattach}`,
      ).not.toEqual(saved);
    }
  });

  it("hashes 'from' again when an older saved session retains it", () => {
    const options = { piReattach: true, retainConfigKeys: ["from"] };
    const saved = sessionEnvironment(environmentInput(), options);
    expect(sessionEnvironment(environmentInput({ from: "pack-b" }), options)).not.toEqual(saved);
  });
});
