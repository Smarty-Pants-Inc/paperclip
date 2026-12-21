import { z } from "zod";
import type { PrimaryAgentLinkActOperation } from "../types/primary-agent-link-act.js";

/** An act's arguments: a flat object of short values. Each operation then takes only its own keys. */
export const primaryAgentLinkActArgumentsSchema = z.record(
  z.string().min(1).max(64),
  z.union([z.string().max(512), z.number(), z.boolean(), z.null()]),
).refine((value) => Object.keys(value).length <= 16, { message: "At most 16 arguments." });
export type PrimaryAgentLinkActArguments = z.infer<typeof primaryAgentLinkActArgumentsSchema>;

/** What a primary agent sends to its act route: one operation, its arguments and the key that makes it once only. */
export const sendPrimaryAgentLinkActSchema = z.object({
  operation: z.string().trim().min(1).max(64),
  arguments: primaryAgentLinkActArgumentsSchema.default({}),
  idempotencyKey: z.string().trim().min(1).max(200),
}).strict();
export type SendPrimaryAgentLinkAct = z.infer<typeof sendPrimaryAgentLinkActSchema>;

const agentIdArgument = z.string().uuid().optional();

/**
 * The arguments each listed operation takes, and nothing else. A model change names the model and the configuration
 * revision it was decided on; it never names a harness, a provider, an AI connection or any other setting.
 */
export const primaryAgentLinkActOperationArgumentSchemas = {
  "agent.read": z.object({ agentId: agentIdArgument }).strict(),
  "agent.model.update": z.object({
    agentId: agentIdArgument,
    model: z.string().trim().min(1).max(200),
    expectedConfigurationRevision: z.string().regex(/^[0-9a-f]{64}$/),
  }).strict(),
  "agent.last_run.read": z.object({ agentId: agentIdArgument }).strict(),
} as const satisfies Record<PrimaryAgentLinkActOperation, z.ZodType>;
