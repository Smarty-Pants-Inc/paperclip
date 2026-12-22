// Fork: every run token is signed with one secret. While an operator replaces
// it, tokens of the runs that are still going verify with the one before it,
// until a set time. Without that time the earlier secret verifies nothing.
type Env = Record<string, string | undefined>;

export function runTokenSecret(env: Env = process.env): string | null {
  return env.PAPERCLIP_AGENT_JWT_SECRET?.trim() || env.BETTER_AUTH_SECRET?.trim() || null;
}

/** The secrets a run token may be verified with, the signing one first. Nothing is ever signed with the second. */
export function runTokenVerificationSecrets(env: Env = process.env, now = Date.now()): string[] {
  const current = runTokenSecret(env);
  if (!current) return [];
  const previous = env.PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET?.trim();
  const until = Date.parse(env.PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL?.trim() ?? "");
  return previous && previous !== current && now < until ? [current, previous] : [current];
}
