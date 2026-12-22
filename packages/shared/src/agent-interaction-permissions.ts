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

// Fork: an incoming setting can name the agents it accepts from.
export const AGENT_INTERACTION_INCOMING_PERMISSION_KEYS = [
  "canReceiveAssignmentsFromAgents",
  "canReceiveMentionsFromAgents",
  "canReceiveCommentsFromAgents",
  "canReceiveTaskEditsFromAgents",
  "canReceiveConfigurationChangesFromAgents",
] as const;

export type AgentInteractionPermissionKey = (typeof AGENT_INTERACTION_PERMISSION_KEYS)[number];
export type AgentInteractionIncomingPermissionKey = (typeof AGENT_INTERACTION_INCOMING_PERMISSION_KEYS)[number];

export interface AgentInteractionPermissionAllowlist {
  only: string[];
}

export type AgentInteractionPermissionValue = boolean | AgentInteractionPermissionAllowlist;

export type AgentInteractionPermissions = {
  [K in AgentInteractionPermissionKey]?: K extends AgentInteractionIncomingPermissionKey
    ? AgentInteractionPermissionValue
    : boolean;
};
export type AgentInteractionPermissionsPatch = {
  [K in AgentInteractionPermissionKey]?: (K extends AgentInteractionIncomingPermissionKey
    ? AgentInteractionPermissionValue
    : boolean) | null;
};

const incomingKeys = new Set<string>(AGENT_INTERACTION_INCOMING_PERMISSION_KEYS);
// An id has no case: it is saved, and compared, in small letters.
const allowlistSchema = z.object({ only: z.array(z.string().uuid().toLowerCase()).min(1) }).strict();
const incomingValueSchema = z.union([z.boolean(), allowlistSchema]);

const shape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [
  key, incomingKeys.has(key) ? incomingValueSchema.optional() : z.boolean().optional(),
])) as unknown as {
  [K in AgentInteractionPermissionKey]: z.ZodOptional<K extends AgentInteractionIncomingPermissionKey
    ? typeof incomingValueSchema : z.ZodBoolean>;
};
const patchShape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [
  key, incomingKeys.has(key) ? incomingValueSchema.nullable().optional() : z.boolean().nullable().optional(),
])) as unknown as {
  [K in AgentInteractionPermissionKey]: z.ZodOptional<z.ZodNullable<K extends AgentInteractionIncomingPermissionKey
    ? typeof incomingValueSchema : z.ZodBoolean>>;
};

export const agentInteractionPermissionsSchema = z.object(shape).strict();
export const updateAgentInteractionPermissionsSchema = z.object(patchShape).strict()
  .refine(value => Object.keys(value).length > 0, "Provide at least one interaction permission");

function allowlistIds(value: unknown): string[] | null {
  if (!value || typeof value !== "object" || Array.isArray(value)) return null;
  const record = value as Record<string, unknown>;
  if (Object.keys(record).length !== 1 || !Array.isArray(record.only)) return null;
  if (!record.only.every(id => typeof id === "string")) return null;
  return [...new Set(record.only.map((id: string) => id.toLowerCase()))];
}

/**
 * Whether a stored interaction permission refuses an action from the given sender.
 * Absent/true allows all, false refuses all, and { only } refuses unless the sender is listed.
 * An unknown sender never matches an allowlist. Any other stored value (a malformed allowlist, an empty one, a string)
 * refuses: it is a receiver's restriction, so a value that cannot be read fails closed.
 */
export function interactionPermissionRefuses(value: unknown, senderAgentId: string | null | undefined): boolean {
  if (value === undefined || value === null || value === true) return false;
  const only = allowlistIds(value);
  if (only === null || only.length === 0) return true;
  return !senderAgentId || !only.includes(senderAgentId.toLowerCase());
}

export type AgentInteractionEffectivePermissions = {
  [K in AgentInteractionPermissionKey]: K extends AgentInteractionIncomingPermissionKey
    ? AgentInteractionPermissionValue
    : boolean;
};

export function resolveAgentInteractionPermissions(value: unknown): AgentInteractionEffectivePermissions {
  const record = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  return Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => {
    const value = record[key], only = allowlistIds(value);
    // An outgoing setting is a boolean: only false is off.
    if (!incomingKeys.has(key)) return [key, value !== false];
    // As interactionPermissionRefuses: an unreadable restriction reads as off, never as on.
    return [key, only !== null && only.length > 0 ? { only } : value === undefined || value === null || value === true];
  })) as AgentInteractionEffectivePermissions;
}

export interface AgentInteractionPermissionsState {
  agentId: string;
  companyId: string;
  overrides: AgentInteractionPermissions;
  effective: AgentInteractionEffectivePermissions;
}
