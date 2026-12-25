/** The mark that a connection's writes may be sent twice (`config.repeatableWrites`, see recovery-effect-receipts.ts) goes when the
 * connection gets a new key or a new account: whoever set it vouched for the connection as it was. A person can set it again. */
export function withoutRepeatableWrites(config: Record<string, unknown>): Record<string, unknown> {
  const { repeatableWrites: _mark, ...rest } = config;
  return rest;
}
