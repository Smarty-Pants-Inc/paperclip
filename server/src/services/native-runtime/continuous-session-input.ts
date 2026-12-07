  const [issue] = await tx.select().from(issues).where(and(eq(issues.id, scope.issueId), eq(issues.companyId, scope.companyId))).for("no key update");
/** Continuous Pi retains its session unless opted in to fresh-session
 * recovery. Do not repeat that strategy after its current retained-binding
 * refusal. This only gates automatic recovery; a person's Retry/comment uses
 * normal admission. No provider I/O or historical-error inference. */
  if ((await instanceSettingsService(db).getExperimentalReadOnly()).autoFreshSessionOnRecovery === true) return false;
