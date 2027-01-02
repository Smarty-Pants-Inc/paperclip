import { z } from "zod";

export const AGENT_INTERACTION_PERMISSION_KEYS = [
  "canAssignTasksToAgents",
  "canReceiveAssignmentsFromAgents",
  "canAssignTasksToHumans",
  "canMentionAgents",
  "canReceiveMentionsFromAgents",
  "canCommentOnOtherTasks",
  "canReceiveCommentsFromAgents",
  "canEditOtherTasks",
  "canReceiveTaskEditsFromAgents",
  "canConfigureOtherAgents",
  "canReceiveConfigurationChangesFromAgents",
] as const;

export type AgentInteractionPermissionKey = (typeof AGENT_INTERACTION_PERMISSION_KEYS)[number];
/** The one document of a low-trust agent that `quarantinedResultReaderAgentIds` opens. */
export const QUARANTINED_RESULT_DOCUMENT_KEY = "result";
export type AgentInteractionPermissions = Partial<Record<AgentInteractionPermissionKey, boolean>> & {
  /** Fork: the agents that may read this low-trust agent's quarantined `result` documents. Absent means none. */
  quarantinedResultReaderAgentIds?: string[];
};
export type AgentInteractionPermissionsPatch = Partial<Record<AgentInteractionPermissionKey, boolean | null>> & {
  quarantinedResultReaderAgentIds?: string[] | null;
};

const shape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [key, z.boolean().optional()])) as
  Record<AgentInteractionPermissionKey, z.ZodOptional<z.ZodBoolean>>;
const patchShape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [key, z.boolean().nullable().optional()])) as
  Record<AgentInteractionPermissionKey, z.ZodOptional<z.ZodNullable<z.ZodBoolean>>>;

const resultReaders = z.array(z.string().guid()).max(20);

export const agentInteractionRestrictionsSchema = z.object(shape).strict();
export const agentInteractionPermissionsSchema = z.object({ ...shape, quarantinedResultReaderAgentIds: resultReaders.optional() }).strict();
export const updateAgentInteractionPermissionsSchema = z.object({ ...patchShape, quarantinedResultReaderAgentIds: resultReaders.nullable().optional() }).strict()
  .refine(value => Object.keys(value).length > 0, "Provide at least one interaction permission");

export function resolveAgentInteractionPermissions(value: unknown): Record<AgentInteractionPermissionKey, boolean> {
  const record = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  return Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [key, record[key] !== false])) as
    Record<AgentInteractionPermissionKey, boolean>;
}

export interface AgentInteractionPermissionsState {
  agentId: string;
  companyId: string;
  overrides: AgentInteractionPermissions;
  effective: Record<AgentInteractionPermissionKey, boolean>;
}
