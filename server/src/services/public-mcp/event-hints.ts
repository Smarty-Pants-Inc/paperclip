const UUID = /^[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}$/i;

/**
 * Whether an MCP event hint can be read. The ids behind `task:`, `binding:` and `company:` are compared with uuid
 * columns, and one that is not a uuid (a task's number, say) makes PostgreSQL refuse the whole read, with every other id
 * in it. No subscription can name such an id, so nothing is lost by leaving it out.
 */
export function isReadableEventHint(hint: string): boolean {
  const scoped = /^(?:task|binding|company):/.exec(hint);
  return !scoped || UUID.test(hint.slice(scoped[0].length));
}
