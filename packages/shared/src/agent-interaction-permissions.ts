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
// Fork: canCoordinateAcrossTasks is a person-granted coordination permission with default false. It keeps its own
// key so the eleven existing operation-denial keys and their unrestricted default stay unchanged for every caller.
export const AGENT_COORDINATION_PERMISSION_KEY = "canCoordinateAcrossTasks" as const;
export type AgentCoordinationPermissionKey = typeof AGENT_COORDINATION_PERMISSION_KEY;
export const AGENT_INTERACTION_PERMISSION_SCHEMA_KEYS = [
  ...AGENT_INTERACTION_PERMISSION_KEYS,
  AGENT_COORDINATION_PERMISSION_KEY,
] as const;
type AgentInteractionPermissionSchemaKey = (typeof AGENT_INTERACTION_PERMISSION_SCHEMA_KEYS)[number];
export type AgentCoordinationPermissions = Partial<Record<AgentCoordinationPermissionKey, boolean>>;
export type AgentInteractionPermissions = Partial<Record<AgentInteractionPermissionKey, boolean>> & AgentCoordinationPermissions;
export type AgentInteractionPermissionsPatch =
  Partial<Record<AgentInteractionPermissionKey, boolean | null>> & Partial<Record<AgentCoordinationPermissionKey, boolean | null>>;

// Fork: the schema accepts the coordinator permission beside the eleven existing interaction permission keys.
const shape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_SCHEMA_KEYS.map(key => [key, z.boolean().optional()])) as
  Record<AgentInteractionPermissionSchemaKey, z.ZodOptional<z.ZodBoolean>>;
const patchShape = Object.fromEntries(AGENT_INTERACTION_PERMISSION_SCHEMA_KEYS.map(key => [key, z.boolean().nullable().optional()])) as
  Record<AgentInteractionPermissionSchemaKey, z.ZodOptional<z.ZodNullable<z.ZodBoolean>>>;

export const agentInteractionPermissionsSchema = z.object(shape).strict();
export const updateAgentInteractionPermissionsSchema = z.object(patchShape).strict()
  .refine(value => Object.keys(value).length > 0, "Provide at least one interaction permission");

export function resolveAgentInteractionPermissions(value: unknown): Record<AgentInteractionPermissionKey, boolean> & AgentCoordinationPermissions {
  const record = value && typeof value === "object" && !Array.isArray(value) ? value as Record<string, unknown> : {};
  const resolved = Object.fromEntries(AGENT_INTERACTION_PERMISSION_KEYS.map(key => [key, record[key] !== false])) as
    Record<AgentInteractionPermissionKey, boolean>;
  // Fork: canCoordinateAcrossTasks defaults to false, so it is included in the resolved map only when explicitly stored.
  if (typeof record[AGENT_COORDINATION_PERMISSION_KEY] === "boolean") {
    (resolved as Record<string, unknown>)[AGENT_COORDINATION_PERMISSION_KEY] = record[AGENT_COORDINATION_PERMISSION_KEY];
  }
  return resolved as Record<AgentInteractionPermissionKey, boolean> & AgentCoordinationPermissions;
}

// Fork: the cross-issue cap treats the coordinator permission as granted only on an explicit stored true.
export function hasCanCoordinateAcrossTasksPermission(permissions: unknown): boolean {
  if (!permissions || typeof permissions !== "object" || Array.isArray(permissions)) return false;
  const interactions = (permissions as Record<string, unknown>).interactions;
  if (!interactions || typeof interactions !== "object" || Array.isArray(interactions)) return false;
  return (interactions as Record<string, unknown>)[AGENT_COORDINATION_PERMISSION_KEY] === true;
}

export interface AgentInteractionPermissionsState {
  agentId: string;
  companyId: string;
  overrides: AgentInteractionPermissions;
  effective: Record<AgentInteractionPermissionKey, boolean> & AgentCoordinationPermissions;
}
