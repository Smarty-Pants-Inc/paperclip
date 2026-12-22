// Fork: every run token is signed with one secret. While an operator replaces
// it, tokens of the runs that are still going verify with the one before it,
// until a set time. Without that time the earlier secret verifies nothing.
type Env = Record<string, string | undefined>;

// Whoever holds the earlier secret can make tokens until that time. So it lies at most a day after this process started,
// longer than any run goes on: a later one, a slip in the year say, counts as none.
const LONGEST_REPLACEMENT_MS = 24 * 60 * 60 * 1000;
const processStartedAt = Date.now();

export function runTokenSecret(env: Env = process.env): string | null {
  return env.PAPERCLIP_AGENT_JWT_SECRET?.trim() || env.BETTER_AUTH_SECRET?.trim() || null;
}

/** The secrets a run token may be verified with, the signing one first. Nothing is ever signed with the second. */
export function runTokenVerificationSecrets(env: Env = process.env, now = Date.now(), startedAt = processStartedAt): string[] {
  const current = runTokenSecret(env);
  if (!current) return [];
  const previous = env.PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET?.trim();
  const until = Date.parse(env.PAPERCLIP_AGENT_JWT_PREVIOUS_SECRET_UNTIL?.trim() ?? "");
  const readable = now < until && until - startedAt <= LONGEST_REPLACEMENT_MS;
  return previous && previous !== current && readable ? [current, previous] : [current];
}
