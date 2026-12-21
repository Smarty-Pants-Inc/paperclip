import path from "node:path";

export function managedAiHomeEnvironment(home: string): Record<string, string> {
  const providerHome = path.join(home, "provider");
  return {
    HOME: home,
    XDG_CONFIG_HOME: path.join(home, "config"),
    XDG_DATA_HOME: path.join(home, "data"),
    CODEX_HOME: providerHome,
    GROK_HOME: providerHome,
    CLAUDE_CONFIG_DIR: providerHome,
    HERMES_HOME: providerHome,
  };
}

/**
 * Only the server-created credential home is volatile; retain all other config.
 * The routing's catalog-only `models` list is left out; `retainRoutingModels` hashes it
 * as sessions saved before that exclusion did.
 */
export function managedAiSessionFingerprintConfig(
  config: Record<string, unknown>,
  managedHome: string | undefined,
  options: { retainRoutingModels?: boolean } = {},
): Record<string, unknown> {
  const routing = config.managedAiRouting;
  let fingerprintRouting: Record<string, unknown> | undefined;
  if (!options.retainRoutingModels && routing && typeof routing === "object" && !Array.isArray(routing)) {
    const { models: _models, ...withoutModels } = routing as Record<string, unknown>;
    fingerprintRouting = withoutModels;
  }
  if (!managedHome) return fingerprintRouting ? { ...config, managedAiRouting: fingerprintRouting } : config;
  const env = { ...(config.env as Record<string, unknown> | undefined) };
  const stable = managedAiHomeEnvironment("<managed-ai-home>");
  for (const [key, value] of Object.entries(managedAiHomeEnvironment(managedHome))) {
    if (env[key] === value) env[key] = stable[key];
  }
  if (env.GEMINI_HOME === path.join(managedHome, "provider")) {
    env.GEMINI_HOME = path.join("<managed-ai-home>", "provider");
  }
  const managed = config.managedAiConnection as Record<string, unknown> | undefined;
  if (managed?.sessionIdentity) {
    for (const key of [
      "ANTHROPIC_API_KEY", "ANTHROPIC_AUTH_TOKEN", "CLAUDE_CODE_OAUTH_TOKEN",
      "OPENAI_API_KEY", "CODEX_API_KEY", "OPENROUTER_API_KEY", "XAI_API_KEY",
      "GROK_API_KEY", "GEMINI_API_KEY", "GOOGLE_API_KEY",
      "OPENCODE_AUTH_JSON", "OPENCODE_CONFIG_CONTENT",
    ]) {
      if (env[key]) env[key] = "<managed-ai-credential>";
    }
  }
  return {
    ...config,
    env,
    ...(fingerprintRouting ? { managedAiRouting: fingerprintRouting } : {}),
    ...(managed?.sessionIdentity
      ? { managedAiConnection: { ...managed, identity: managed.sessionIdentity } }
      : {}),
  };
}
