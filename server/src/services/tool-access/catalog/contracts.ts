import type { toolConnections } from "@paperclipai/db";
import type { ActorInfo } from "../types.js";
import type { FinishToolApp, FinishToolAppResult, ToolCatalogRefreshResult, ToolConnectionHealthCheckResult } from "@paperclipai/shared";

/** A connection and the company it was found in. A health check or a catalog refresh reads no connection by its id alone. */
export type ConnectionRef = Pick<typeof toolConnections.$inferSelect, "id" | "companyId">;

/** Capabilities used by setup and authorization before catalog ownership is constructed. */
export type RefreshConnectionCatalog = (connection: ConnectionRef, actor?: ActorInfo, options?: {
  enableAllByDefault?: boolean;
  restoreDraftDefaults?: boolean;
  quarantineManagedOAuthDraft?: boolean;
  skipDefaultProfileSync?: boolean;
  credentialHeaders?: Record<string, string>;
  credentialHeadersFor?: Pick<typeof toolConnections.$inferSelect, "config">;
}) => Promise<ToolCatalogRefreshResult>;
export type CheckConnectionHealth = (connection: ConnectionRef, actor?: ActorInfo) => Promise<ToolConnectionHealthCheckResult>;
export type FinishConnectionSetup = (companyId: string, connectionId: string, input: FinishToolApp, actor?: ActorInfo) => Promise<FinishToolAppResult>;
