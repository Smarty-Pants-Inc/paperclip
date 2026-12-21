import { PERMISSION_KEYS } from "@paperclipai/shared";
import { INBOX_READ_PERMISSION } from "./inbox-read-grant-scope.js";
import { APPROVALS_DECIDE_PERMISSION } from "./approvals-decide-grant.js";
// Fork: invitation defaults never carry the personal approvals:decide grant.
import { unprocessable } from "../errors.js";
import type { HumanCompanyMembershipRole } from "@paperclipai/shared";
import { NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS, newStandardAgentGrantScope } from "../lib/agent-permissions.js";
import { grantsForHumanRole } from "./company-member-roles.js";

export function grantsFromDefaults(
  defaultsPayload: Record<string, unknown> | null | undefined,
  key: "human" | "agent"
): Array<{
  permissionKey: (typeof PERMISSION_KEYS)[number];
  scope: Record<string, unknown> | null;
}> {
  if (!defaultsPayload || typeof defaultsPayload !== "object") return [];
  const scoped = defaultsPayload[key];
  if (!scoped || typeof scoped !== "object") return [];
  const grants = (scoped as Record<string, unknown>).grants;
  if (!Array.isArray(grants)) return [];
  const validPermissionKeys = new Set<string>(PERMISSION_KEYS);
  const result: Array<{
    permissionKey: (typeof PERMISSION_KEYS)[number];
    scope: Record<string, unknown> | null;
  }> = [];
  for (const item of grants) {
    if (!item || typeof item !== "object") continue;
    const record = item as Record<string, unknown>;
    if (typeof record.permissionKey !== "string") continue;
    if (!validPermissionKeys.has(record.permissionKey)) continue;
    // A scope this loop cannot read would be stored as no scope, i.e. every member: drop the grant instead.
    // Invitation defaults never carry inbox:read (see stripInboxReadFromDefaults): a person with permission
    // management grants it one agent at a time.
    if (record.permissionKey === INBOX_READ_PERMISSION) continue;
    // Fork: approvals:decide is a person's own delegation to their current main agent, never an invitation default.
    if (record.permissionKey === APPROVALS_DECIDE_PERMISSION) continue;
    result.push({
      permissionKey: record.permissionKey as (typeof PERMISSION_KEYS)[number],
      scope:
        record.scope &&
        typeof record.scope === "object" &&
        !Array.isArray(record.scope)
          ? (record.scope as Record<string, unknown>)
          : null,
    });
  }
  return result;
}

export function agentJoinGrantsFromDefaults(
  defaultsPayload: Record<string, unknown> | null | undefined,
  agentId: string,
): Array<{
  permissionKey: (typeof PERMISSION_KEYS)[number];
  scope: Record<string, unknown> | null;
}> {
  const grants = grantsFromDefaults(defaultsPayload, "agent");
  // Invitation approval replaces the whole grant set after agent creation.
  // Retain new-agent defaults, but never widen an explicitly scoped grant.
  for (const permissionKey of NEW_STANDARD_AGENT_DEFAULT_GRANT_KEYS) {
    if (!grants.some((grant) => grant.permissionKey === permissionKey)) {
      grants.push({ permissionKey, scope: newStandardAgentGrantScope(permissionKey, agentId) });
    }
  }
  return grants;
}

export function humanJoinGrantsFromDefaults(
  defaultsPayload: Record<string, unknown> | null | undefined,
  membershipRole: HumanCompanyMembershipRole
): Array<{
  permissionKey: (typeof PERMISSION_KEYS)[number];
  scope: Record<string, unknown> | null;
}> {
  // inbox:read is an agent permission; an invited person never receives it from defaults.
  const grants = grantsFromDefaults(defaultsPayload, "human").filter((grant) => grant.permissionKey !== INBOX_READ_PERMISSION);
  if (grants.length === 0) return grantsForHumanRole(membershipRole);
  if (!grants.some((grant) => grant.permissionKey === "commentary:view")) {
    grants.push({ permissionKey: "commentary:view", scope: null });
  }
  return grants;
}

/**
 * Two entries for one permission key would meet the unique grant key only after the hire and the
 * membership are written. Refuse them first, for any key.
 */
export function assertNoDuplicateInviteGrantKeys(defaultsPayload: Record<string, unknown> | null | undefined) {
  for (const principal of ["agent", "human"] as const) {
    const seen = new Set<string>();
    const scoped = defaultsPayload && typeof defaultsPayload === "object" ? defaultsPayload[principal] : null;
    const grants = scoped && typeof scoped === "object" ? (scoped as Record<string, unknown>).grants : null;
    if (!Array.isArray(grants)) continue;
    for (const item of grants) {
      const key = item && typeof item === "object" ? (item as Record<string, unknown>).permissionKey : null;
      if (typeof key !== "string" || key === INBOX_READ_PERMISSION || key === APPROVALS_DECIDE_PERMISSION) continue;
      if (seen.has(key)) throw unprocessable(`The invite defaults list the ${key} permission more than once`);
      seen.add(key);
    }
  }
}
