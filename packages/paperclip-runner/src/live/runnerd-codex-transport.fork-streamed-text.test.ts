import { expect, it } from "vitest";
import { createCapabilityRunnerdProviderEnvironment } from "./runnerd-codex-transport.js";

// Test the environment that reaches the process, not transport options before filtering.
const knob = "PAPERCLIP_RUN_EVENT_COALESCE_MS";
it.each(["pi_rpc", "opencode", "codex"] as const)("only the controller chooses the %s stream interval", provider => {
  const previous = process.env[knob];
  const launch = (environment: NodeJS.ProcessEnv) => createCapabilityRunnerdProviderEnvironment({
    provider, options: { provider, environment }, codexHome: "/isolated/home",
    runtimeContextPath: "/isolated/runtime-context.json", hasRuntimeContext: false,
    identity: { runnerInstanceId: "runner-1", environmentLeaseId: "lease-1", runId: "run-1",
      normalizedSessionId: "session-1", turnId: "turn-1", itemId: "item-1" },
  });
  try {
    const override = { [knob]: "900", PAPERCLIP_CONFIGURED_ENV_KEYS: JSON.stringify([knob]) };
    delete process.env[knob];
    expect.soft(launch(override)[knob]).toBeUndefined();
    process.env[knob] = "200";
    expect.soft(launch({ [knob]: "200" })[knob]).toBe("200");
    expect.soft(launch(override)[knob]).toBe("200");
    process.env[knob] = "0";
    expect(launch(override)[knob]).toBe("0");
  } finally {
    if (previous === undefined) delete process.env[knob];
    else process.env[knob] = previous;
  }
});
