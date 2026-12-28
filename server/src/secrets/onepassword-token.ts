import { createHash, timingSafeEqual } from "node:crypto";

/**
 * The server setting that holds the 1Password service account token of the `onepassword` secrets provider.
 * It lives in the deployment's environment, never in company secrets. The server moves it out of its own environment
 * in its first import (`onepassword-token-startup.ts`), so no process the server starts inherits it.
 */
export const ONEPASSWORD_PROVIDER_TOKEN_ENV = "PAPERCLIP_SECRETS_ONEPASSWORD_TOKEN";

// The server's token, once it has left the server's environment. Held only here.
let serverToken: string | null = null;
// Whether the setting was in the environment at least once, also when it was blank.
let settingTaken = false;

function trimmedToken(value: string | undefined): string | null {
  const token = value?.trim();
  return token ? token : null;
}

/**
 * Moves the provider's token out of the server's environment into this module, and deletes the setting from the
 * environment, so that no child process the server starts (a workspace's provision script, an agent's command, a chat
 * session) inherits it. It runs in the server's first import, before any other module can start a process, and again
 * when the server starts. Every read of the server's token calls it again, so a setting put back into the environment
 * later is moved too. Never logs the token.
 */
export function takeOnePasswordProviderToken(): void {
  const raw = process.env[ONEPASSWORD_PROVIDER_TOKEN_ENV];
  if (raw === undefined) return;
  settingTaken = true;
  serverToken = trimmedToken(raw);
  delete process.env[ONEPASSWORD_PROVIDER_TOKEN_ENV];
}

/**
 * The same, right after an `.env` file was loaded into the environment. A setting the server was started with, or one
 * from an earlier file, wins over this file's, as it does for every other setting: the file's copy is then dropped.
 */
export function takeOnePasswordProviderTokenFromEnvFile(): void {
  if (settingTaken) delete process.env[ONEPASSWORD_PROVIDER_TOKEN_ENV];
  else takeOnePasswordProviderToken();
}

/**
 * The server's token, for the provider's worker only, or null when the server has none. Never log, return, store or
 * pass it anywhere else.
 */
export function readOnePasswordProviderToken(): string | null {
  takeOnePasswordProviderToken();
  return serverToken;
}

function providerToken(env: NodeJS.ProcessEnv | undefined): string | null {
  // The server's own token is the copy this module holds; any other environment is read as given.
  if (env === undefined || env === process.env) return readOnePasswordProviderToken();
  return trimmedToken(env[ONEPASSWORD_PROVIDER_TOKEN_ENV]);
}

function sha256(text: string): Buffer {
  return createHash("sha256").update(text, "utf8").digest();
}

/**
 * The SHA-256 (lowercase hex) of the provider's token, or null when the setting is absent or blank.
 * Surrounding whitespace is not part of a token. Never returns, logs or stores the token itself.
 * Without `env`, it is the server's token.
 */
export function onePasswordProviderTokenSha256(env?: NodeJS.ProcessEnv): string | null {
  const token = providerToken(env);
  return token === null ? null : sha256(token).toString("hex");
}

/**
 * Whether a candidate credential is the provider's token. Both sides are hashed with SHA-256 and the digests are
 * compared in constant time. False when the setting is absent or the candidate is blank. Never returns, logs or
 * stores either value. Without `env`, it compares with the server's token.
 */
export function isOnePasswordProviderToken(candidate: string, env?: NodeJS.ProcessEnv): boolean {
  const token = providerToken(env);
  if (token === null || typeof candidate !== "string") return false;
  const trimmed = candidate.trim();
  if (!trimmed) return false;
  return timingSafeEqual(sha256(trimmed), sha256(token));
}
