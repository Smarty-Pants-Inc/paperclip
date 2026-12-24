/** Fork: a crash that is kept is the business of the one start that was made for it. A run that goes on from that start must not
 * ask for the crash again: a good run lies between them. */
export function withoutKeptCrash(context: Record<string, unknown>): Record<string, unknown> {
  if (context.requireSameSession !== true) return context;
  const { requireSameSession: _same, recoveryActionId: _action, crashStatusVersion: _version, crashStatusDecisionId: _decision, ...rest } = context;
  return rest;
}
