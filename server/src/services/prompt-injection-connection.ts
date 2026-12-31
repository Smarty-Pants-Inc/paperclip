import { decisionProviderForConnection, type AiConnectionMetadata } from "@paperclipai/shared";

type Connection = Pick<AiConnectionMetadata, "provider" | "method" | "routing">;

/** Prompt injection checks accept OpenRouter, or a shared model gateway with its own address and key. */
export function supportsPromptInjectionChecks(connection: Connection) {
  return decisionProviderForConnection(connection) === "openrouter"
    || (connection.method === "api_key" && connection.routing?.kind === "gateway" && connection.routing.auth !== "none");
}
