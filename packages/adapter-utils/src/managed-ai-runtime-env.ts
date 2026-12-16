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
 * Other names of the account a managed AI connection signs in as: an organization grant's shared identity
 * (`<grant>:shared:<rest>`) was saved before as `<grant>:<person>:<rest>` for the person now responsible. Only that
 * person's own earlier name: never another person's.
 */
export function managedAiAccountIdentityAliases(account: unknown): string[] {
  const managed = account && typeof account === "object" ? account as Record<string, unknown> : {};
  const { grantId, sessionIdentity, responsibleUserId } = managed;
  if (typeof grantId !== "string" || typeof sessionIdentity !== "string" || typeof responsibleUserId !== "string"
    || !responsibleUserId || responsibleUserId.includes(":")) return [];
  const prefix = `${grantId}:shared:`;
  return sessionIdentity.startsWith(prefix) ? [`${grantId}:${responsibleUserId}:${sessionIdentity.slice(prefix.length)}`] : [];
}

/** Only the server-created credential home is volatile; retain all other config. */
export function managedAiSessionFingerprintConfig(
  config: Record<string, unknown>,
  managedHome: string | undefined,
): Record<string, unknown> {
  if (!managedHome) return config;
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
    ...(managed?.sessionIdentity
      ? { managedAiConnection: { ...managed, identity: managed.sessionIdentity } }
      : {}),
  };
}
