import { PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES, type PrimaryAgentLinkActProjection } from "@paperclipai/shared";
import { redactAgentAdapterConfig } from "../redaction.js";

/**
 * A model name as the agent routes answer it: through the same redaction the configuration read applies to an agent's
 * adapter configuration (`redactAgentAdapterConfig`, which `routes/agents.ts` calls), never a copy of it.
 */
export function shownModel(config: Record<string, unknown>) {
  const { model } = redactAgentAdapterConfig(config);
  return typeof model === "string" ? model : null;
}

/** Include the envelope, not just the model. The first answer (replayed: false) is the longer one. */
export function projectionFits(actId: string, operation: string, status: number | null, projection: PrimaryAgentLinkActProjection) {
  return Buffer.byteLength(JSON.stringify({ result: "settled", actId, operation, status, projection, replayed: false }))
    <= PRIMARY_AGENT_LINK_EXCHANGE_MAX_ANSWER_BYTES;
}
