import { describe, expect, it } from "vitest";
import { resolveExecutionRunAdapterConfig } from "./run-preparation.js";

const home = async (agentEnv: Record<string, string>) => (await resolveExecutionRunAdapterConfig({
  companyId: "company-1", agentId: "agent-1", projectId: "project-1", adapterType: "paperclip_runner",
  executionRunConfig: { env: agentEnv }, projectEnv: { AGENT_HOME: "/projects/shared", REGION: "eu" },
  routineId: "routine-1", routineEnv: { AGENT_HOME: "/routines/shared", HOUR: "9" },
  secretsSvc: {
    resolveAdapterConfigForRuntime: async (_companyId: string, config: Record<string, unknown>) => ({ config, secretKeys: new Set<string>(), manifest: [] }),
    resolveEnvBindings: async (_companyId: string, env: Record<string, string>) => ({ env, secretKeys: new Set<string>(), manifest: [] }),
  } as never,
})).resolvedConfig.env;

describe("an agent's own directory and the variables of a project and a routine", () => {
  it("never takes their AGENT_HOME, and keeps their other variables", async () => {
    expect(await home({})).toEqual({ REGION: "eu", HOUR: "9" });
  });

  it("keeps the agent's own setting", async () => {
    expect(await home({ AGENT_HOME: "/agents/one" })).toEqual({ AGENT_HOME: "/agents/one", REGION: "eu", HOUR: "9" });
  });
});
