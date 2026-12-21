import { AsyncLocalStorage } from "node:async_hooks";

/**
 * The public-MCP OAuth client (connecting assistant/agent) behind the current
 * request. Activity written while this context is active names the client, so
 * a row written by a dispatched route reads like the executor's mcp.tool_called
 * row. A non-MCP request has no client and its activity is unchanged.
 */
export const MAX_ACTIVITY_CLIENT_NAME = 80;

export function normalizeMcpClientName(value: unknown): string | null {
  if (typeof value !== "string") return null;
  const trimmed = value.trim();
  if (!trimmed) return null;
  return trimmed.slice(0, MAX_ACTIVITY_CLIENT_NAME);
}

const store = new AsyncLocalStorage<string | null>();

export function currentMcpClientName(): string | null {
  return normalizeMcpClientName(store.getStore());
}

export function runWithMcpClientName<T>(name: string | null | undefined, work: () => T): T {
  return store.run(normalizeMcpClientName(name), work);
}
