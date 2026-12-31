/**
 * What the server's log is told of an error: its kind, and where it came from.
 * Never its words: a database quotes the row it refused, with what somebody typed
 * and who they are, and a parser quotes what it was given.
 */
export function kindOf(err: unknown): string {
  if (!(err instanceof Error)) return typeof err;
  // The server's own database layer wraps what the database said, and calls the constraint by another name.
  const said = (err.cause instanceof Error ? err.cause : err) as Error & { code?: unknown; constraint?: unknown; constraint_name?: unknown };
  const at = /^\s+at .*\/smarts\/(service\/[\w.-]+:\d+)/m.exec(err.stack ?? "")?.[1];
  return [err.name, said.code, said.constraint ?? said.constraint_name, at && `at ${at}`].filter(Boolean).join(" ");
}
