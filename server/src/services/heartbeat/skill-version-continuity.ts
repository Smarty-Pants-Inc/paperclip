/**
 * smarty-dev#25608: a run claims it kept the saved session across a skill edit only
 * after its provider actually continued that session. Selection nominates; completion
 * confirms against the provider session the run really ended on.
 */
/** Null means the skill was absent, not that an unversioned skill changed. */
export type SkillVersionChange = { key: string; from: string | null; to: string };

const nominations = new WeakMap<object, { changes: readonly SkillVersionChange[]; providerSessionId: string }>();

/** Called when the saved session's own checkpoint was selected for resume. Writes nothing. */
export function nominateKeptSkillVersions(
  configFreshness: Record<string, unknown> | undefined,
  changes: readonly SkillVersionChange[],
  providerSessionId: string | null | undefined,
) {
  if (!configFreshness || changes.length === 0 || typeof providerSessionId !== "string" || !providerSessionId) return;
  nominations.set(configFreshness, { changes, providerSessionId });
}

/**
 * Records configFreshness.session.skillVersionsUpdated only when the run ended on the
 * saved provider session. A replacement after a failed resume, a refused warm attach
 * or any unproven outcome records nothing (fails closed: never a false keep).
 */
export function confirmKeptSkillVersions(
  configFreshness: Record<string, unknown> | undefined,
  finalProviderSessionId: unknown,
): readonly SkillVersionChange[] {
  if (!configFreshness) return [];
  const nomination = nominations.get(configFreshness);
  nominations.delete(configFreshness);
  const session = configFreshness.session;
  if (!nomination || !session || typeof session !== "object" || Array.isArray(session)) return [];
  if (finalProviderSessionId !== nomination.providerSessionId) return [];
  (session as Record<string, unknown>).skillVersionsUpdated = nomination.changes;
  return nomination.changes;
}
