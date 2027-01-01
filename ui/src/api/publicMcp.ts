import type { McpConnection, McpConnectionSetup } from "@paperclipai/shared";
import { api } from "./client";

export const publicMcpApi = {
  setup: () => api.get<McpConnectionSetup>("/mcp/setup"),
  connections: () => api.get<McpConnection[]>("/mcp/connections"),
  rename: (id: string, name: string | null) =>
    api.patch<{ id: string; name: string | null }>(`/mcp/connections/${encodeURIComponent(id)}`, { name }),
  revoke: (id: string) => api.delete(`/mcp/connections/${encodeURIComponent(id)}`),
};
