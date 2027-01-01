import type { LogActivityInput } from "../activity-log.js";
import type { McpPrincipal } from "./oauth.js";

export function toolCallActivity(principal: McpPrincipal, operation: string, requestId?: string): LogActivityInput {
  const { grant, clientName } = principal;
  return {
    companyId: grant.companyId, actorType: "user", actorId: grant.userId,
    action: "mcp.tool_called", entityType: "mcp_connection", entityId: grant.id,
    details: { clientId: grant.clientId, operation, ...(requestId === undefined ? {} : { requestId }), connectionName: grant.name, clientName },
  };
}
