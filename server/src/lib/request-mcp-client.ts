import { AsyncLocalStorage } from "node:async_hooks";
import { boundMcpClientName, MCP_CLIENT_NAME_DETAIL } from "@paperclipai/shared";
import type { McpPrincipal } from "../services/public-mcp/oauth.js";

/**
 * The public-MCP call the current code is answering: who is connected, in which
 * company, through which registered OAuth client. An activity row names the
 * client only when it records that same actor's act in that company before the
 * call answers. Agent runs and other work the call merely starts are not the
 * client's acts, so they leave this scope (`outsideMcpRequest`), and `answered`
 * ends it for anything that still holds the async context afterwards.
 */
type McpRequest = { companyId: string; actorType: string; actorId: string | undefined; clientName: string; answered: boolean };

const store = new AsyncLocalStorage<McpRequest>();

export async function runWithMcpClient<T>(principal: McpPrincipal, work: () => Promise<T>): Promise<T> {
  const clientName = boundMcpClientName(principal.clientName);
  if (!clientName) return outsideMcpRequest(work);
  const { actor, grant } = principal;
  const request: McpRequest = {
    companyId: grant.companyId,
    ...(actor.type === "agent" ? { actorType: "agent", actorId: actor.agentId } : { actorType: "user", actorId: grant.userId }),
    clientName,
    answered: false,
  };
  try {
    // Await inside the scope: an injected request is a lazy thenable that dispatches only when awaited.
    return await store.run(request, async () => await work());
  } finally {
    request.answered = true;
  }
}

/** Start background work that must not be attributed to the MCP client whose call started it. */
export function outsideMcpRequest<T>(work: () => T): T {
  return store.exit(work);
}

/** Drop a caller's value for the key that only the server may set. */
export function withoutMcpClient<T extends Record<string, unknown> | null | undefined>(details: T): T {
  if (!details || !Object.hasOwn(details, MCP_CLIENT_NAME_DETAIL)) return details;
  const { [MCP_CLIENT_NAME_DETAIL]: _callerValue, ...rest } = details;
  return rest as T;
}

/** An activity row's details, naming the MCP client when this row is the connected actor's own act. */
export function withMcpClient(row: {
  companyId: string; actorType: string; actorId: string; details?: Record<string, unknown> | null;
}): Record<string, unknown> | null {
  const details = withoutMcpClient(row.details) ?? null;
  const request = store.getStore();
  if (!request || request.answered || request.companyId !== row.companyId
    || request.actorType !== row.actorType || request.actorId !== row.actorId) return details;
  return { ...details, [MCP_CLIENT_NAME_DETAIL]: request.clientName };
}
