/**
 * Fork-only contract between the server and the activity page: the one key of an
 * activity row's details that names the public-MCP OAuth client behind the row.
 * Only the server writes it, from the client's OAuth registration. The server
 * drops the key from any details a caller supplies, so a reader may trust it. A
 * plain `clientName` in details is caller or gateway metadata and proves nothing.
 */
export const MCP_CLIENT_NAME_DETAIL = "mcpClientName";
export const MAX_ACTIVITY_CLIENT_NAME = 80;

/** Bound a registered name for storage and display, counting whole code points so an emoji is never split. */
export function boundMcpClientName(value: unknown): string | null {
  if (typeof value !== "string") return null;
  return Array.from(value.trim()).slice(0, MAX_ACTIVITY_CLIENT_NAME).join("") || null;
}
