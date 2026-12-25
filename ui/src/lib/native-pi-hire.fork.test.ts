// Fork guards for native Pi hiring in upstream's hire flow (fork 57a812b9, df2fec67, 9594d8bf, 49bba2bc).
import { describe, expect, it } from "vitest";
import { aiProviderForAdapter } from "@/components/ai-connections/AiConnectionField";
import { isNewAgentAdapterAllowed } from "./new-agent-adapters";
import { isNativePiAgentConfig, nativePiHireError, savedNativePiThinkingLevel } from "./native-pi-hire";

describe("native Pi hire rules (fork)", () => {
  it("applies only to paperclip_runner with provider pi_rpc", () => {
    expect(isNativePiAgentConfig("paperclip_runner", { provider: "pi_rpc" })).toBe(true);
    expect(isNativePiAgentConfig("pi_local", { provider: "pi_rpc" })).toBe(false);
    expect(isNativePiAgentConfig("paperclip_runner", { provider: "acpx", acpxAgent: "pi" })).toBe(false);
    expect(nativePiHireError("paperclip_runner", { provider: "codex" })).toBeNull();
    expect(nativePiHireError("pi_local", {})).toBeNull();
  });

  it("requires a model, then a level, before a native Pi draft can be hired", () => {
    expect(nativePiHireError("paperclip_runner", { provider: "pi_rpc" })).toBe("Select a model.");
    expect(nativePiHireError("paperclip_runner", { provider: "pi_rpc", model: "  ", piRpcThinkingLevel: "low" })).toBe("Select a model.");
    expect(nativePiHireError("paperclip_runner", { provider: "pi_rpc", model: "openrouter/x" })).toBe("Select a level.");
    expect(nativePiHireError("paperclip_runner", { provider: "pi_rpc", model: "openrouter/x", piRpcThinkingLevel: "auto" })).toBe("Select a level.");
    expect(nativePiHireError("paperclip_runner", { provider: "pi_rpc", model: "openrouter/x", piRpcThinkingLevel: "medium" })).toBeNull();
  });

  it("reads saved levels the way the server does", () => {
    expect(savedNativePiThinkingLevel({ piRpcThinkingLevel: " high " })).toBe("high");
    expect(savedNativePiThinkingLevel({ piRpcThinkingLevel: "auto", modelReasoningEffort: "low" })).toBe("low");
    expect(savedNativePiThinkingLevel({ effort: "none" })).toBe("off");
    expect(savedNativePiThinkingLevel({ piRpcThinkingLevel: "turbo" })).toBe("");
    expect(savedNativePiThinkingLevel({})).toBe("");
  });

  it("keeps native Pi creatable and its gateway connections mapped", () => {
    expect(isNewAgentAdapterAllowed("paperclip_runner", { cloud: false, nativeRunnerEnabled: false, runnerProvider: "pi_rpc" })).toBe(true);
    expect(aiProviderForAdapter("pi_rpc")).toBe("openrouter");
  });
});
