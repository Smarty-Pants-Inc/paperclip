import { createHash, timingSafeEqual } from "node:crypto";

/**
 * The server setting that holds the 1Password service account token of the `onepassword` secrets provider.
 * It lives in the deployment's environment, never in company secrets.
 */
export const ONEPASSWORD_PROVIDER_TOKEN_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN";

function providerToken(env: NodeJS.ProcessEnv): string | null {
  const token = env[ONEPASSWORD_PROVIDER_TOKEN_ENV]?.trim();
  return token ? token : null;
}

function sha256(text: string): Buffer {
  return createHash("sha256").update(text, "utf8").digest();
}

/**
 * The SHA-256 (lowercase hex) of the provider's token, or null when the setting is absent or blank.
 * Surrounding whitespace is not part of a token. Never returns, logs or stores the token itself.
 */
export function onePasswordProviderTokenSha256(env: NodeJS.ProcessEnv = process.env): string | null {
  const token = providerToken(env);
  return token === null ? null : sha256(token).toString("hex");
}

/**
 * Whether a candidate credential is the provider's token. Both sides are hashed with SHA-256 and the digests are
 * compared in constant time. False when the setting is absent or the candidate is blank. Never returns, logs or
 * stores either value.
 */
export function isOnePasswordProviderToken(candidate: string, env: NodeJS.ProcessEnv = process.env): boolean {
  const token = providerToken(env);
  if (token === null || typeof candidate !== "string") return false;
  const trimmed = candidate.trim();
  if (!trimmed) return false;
  return timingSafeEqual(sha256(trimmed), sha256(token));
}
