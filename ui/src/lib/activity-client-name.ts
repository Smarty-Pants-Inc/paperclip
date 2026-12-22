import { boundMcpClientName, MCP_CLIENT_NAME_DETAIL } from "@paperclipai/shared";

/**
 * The connecting public-MCP client's registered name from an activity row's
 * details, bounded for display. It reads only the key the server sets from the
 * OAuth registration, never a generic `clientName` that a caller or a gateway
 * header supplied. React renders it as ordinary text, never HTML.
 */
export function activityClientName(details: Record<string, unknown> | null | undefined): string | null {
  return boundMcpClientName(details?.[MCP_CLIENT_NAME_DETAIL]);
}
