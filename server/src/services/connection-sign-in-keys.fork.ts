import { envBindingSchema } from "@paperclipai/shared";
import { forbidden } from "../errors.js";

/**
 * What a person gave to a connection, by the definition key the server makes for it: an OAuth sign-in, a pasted app
 * key, an Arcade account-sync key, a Slack workspace authorization or an AI account. Each key holds the id of that
 * connection or credential. The id counts, because a person may name a secret of their own `slack_manager.notes`.
 */
const CONNECTION_SIGN_IN_KEYS = [
  /^(?:tool_oauth|tool_app|arcade_discovery|slack_manager)\.[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}(?:\.|$)/,
  /^ai_[0-9a-f]{8}(?:_[0-9a-f]{4}){3}_[0-9a-f]{12}$/,
];

export function isConnectionSignInKey(key: string): boolean {
  return CONNECTION_SIGN_IN_KEYS.some((form) => form.test(key));
}

export function connectionSignInRefusal() {
  return forbidden("A person's sign-in to a connection is used only by that connection", { code: "secret_connection_oauth" });
}

const isRecord = (value: unknown): value is Record<string, unknown> => typeof value === "object" && value !== null && !Array.isArray(value);

function assertNoSignInRef(values: Record<string, unknown>) {
  for (const value of Object.values(values)) {
    if (!isRecord(value) || value.type !== "user_secret_ref") continue;
    const parsed = envBindingSchema.safeParse(value);
    if (parsed.success && typeof parsed.data === "object" && parsed.data.type === "user_secret_ref"
      && isConnectionSignInKey(parsed.data.key)) throw connectionSignInRefusal();
  }
}

/** The references an adapter config holds beside `env`, such as an `access.` alias; `env` has its own check. */
export function assertNoConnectionSignInRefs(adapterConfig: Record<string, unknown>) {
  assertNoSignInRef(adapterConfig);
}

/** The settings that one task gives its agent. They are saved as they come, so both places are looked at here. */
export function assertNoConnectionSignInInTaskSettings(overrides: unknown) {
  const config = isRecord(overrides) ? overrides.adapterConfig : undefined;
  if (!isRecord(config)) return;
  assertNoSignInRef(config);
  if (isRecord(config.env)) assertNoSignInRef(config.env);
}
